// Copyright 2026 LiveKit, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package registrar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/livekit/sip/pkg/config"
)

// AuthRequest describes an endpoint asking to register, or to place a call.
type AuthRequest struct {
	Username string
	Realm    string
	// DeviceID identifies the device when known: its +sip.instance, or a MAC address found in
	// the User-Agent or Contact.
	DeviceID  string
	SourceIP  string
	UserAgent string
	// Method is REGISTER or INVITE (SIP), or RRQ for an H.323 registration.
	Method string
}

// AuthResult is the account behind a username.
type AuthResult struct {
	// Allowed is false for unknown or disabled accounts.
	Allowed bool
	// AcceptAnyResponse skips the digest check: any credentials are accepted. Only the
	// accept_all authenticator sets it.
	AcceptAnyResponse bool
	// Extension is the user part of the AOR the endpoint registers as. Empty means the username.
	Extension   string
	DisplayName string
	// The digest is checked locally against one of these: HA1 = H(username:realm:password)
	// per algorithm, or the plain password. H.323 password tokens (H.235) can only be checked
	// against the plain password.
	HA1MD5    string
	HA1SHA256 string
	Password  string
	// NoPenalty, on a refused account, means the refusal is the account's fault, not the
	// endpoint's: it is not counted toward banning the endpoint's address or username.
	NoPenalty bool
	// Reason explains a refusal, for logs.
	Reason string
	// Stale is set when the lookup service could not be reached and this is the account's
	// last successful answer.
	Stale bool
	// ContentSharing lets the account's endpoints share content (a presentation: BFCP and a
	// second, a=content:slides, video stream) into meetings. Off unless the account service
	// turns it on.
	ContentSharing bool
}

// Authenticator looks up accounts.
type Authenticator interface {
	Lookup(ctx context.Context, req AuthRequest) (AuthResult, error)
}

// NewAuthenticator returns the authenticator selected by the config.
func NewAuthenticator(conf config.RegistrarAuthConfig) (Authenticator, error) {
	switch conf.Mode {
	case "", config.RegistrarAuthAcceptAll:
		return acceptAll{}, nil
	case config.RegistrarAuthHTTP:
		return newHTTPAuth(conf), nil
	}
	return nil, errors.New("registrar: unknown auth mode " + conf.Mode)
}

// acceptAll challenges every endpoint (so its client code path is exercised) and accepts any
// credentials. Endpoints register the address they ask for, and call as the address they call
// from. It is a placeholder until an account service is available: anyone can register any
// extension.
type acceptAll struct{}

func (acceptAll) Lookup(context.Context, AuthRequest) (AuthResult, error) {
	return AuthResult{Allowed: true, AcceptAnyResponse: true}, nil
}

// httpAuth looks accounts up from the API server:
//
//	POST <url>
//	Authorization: Bearer <token>
//	{"username": "1001", "realm": "meet.example.local", "method": "REGISTER",
//	 "device_id": "...", "source_ip": "...", "user_agent": "..."}
//
//	200 {"allowed": true, "extension": "1001", "display_name": "Room A",
//	     "ha1_md5": "...", "ha1_sha256": "..."}     (method RRQ: also "password")
//	404 {"allowed": false}   unknown or removed extension, or the wrong protocol: rejected
//	503                      the stored password cannot be decrypted: rejected, no penalty
//
// HA1 = hex(H(username:realm:password)) on the username and realm sent. H.323 accounts (RRQ)
// need the password: H.235 tokens are keyed with it. Anything else (401 bad token, 422, a 404
// without that body when the route is disabled, a timeout) is an error: the account's last
// successful answer is used for up to staleTTL, else the request is refused as unavailable.
type httpAuth struct {
	url      string
	token    string
	staleTTL time.Duration
	client   *http.Client
	now      func() time.Time

	mu    sync.Mutex
	stale map[string]staleResult
}

type staleResult struct {
	res AuthResult
	at  time.Time
}

// maxStale bounds the last-good-answer cache.
const maxStale = 10000

// maxLookupBody bounds what is read of a lookup response.
const maxLookupBody = 64 << 10

func newHTTPAuth(conf config.RegistrarAuthConfig) *httpAuth {
	return &httpAuth{
		url:      conf.URL,
		token:    conf.Token,
		staleTTL: conf.StaleTTL,
		client: &http.Client{
			Transport: &http.Transport{
				Proxy:               nil, // the API server is local or internal: never via a proxy
				MaxIdleConns:        16,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     90 * time.Second,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		now:   time.Now,
		stale: make(map[string]staleResult),
	}
}

type lookupRequest struct {
	Username  string `json:"username"`
	Realm     string `json:"realm"`
	Method    string `json:"method"`
	DeviceID  string `json:"device_id,omitempty"`
	SourceIP  string `json:"source_ip,omitempty"`
	UserAgent string `json:"user_agent,omitempty"`
}

type lookupResponse struct {
	Allowed     *bool  `json:"allowed"`
	Extension   string `json:"extension"`
	DisplayName string `json:"display_name"`
	HA1MD5      string `json:"ha1_md5"`
	HA1SHA256   string `json:"ha1_sha256"`
	Password    string `json:"password"`
	// ContentSharing is optional: absent means false.
	ContentSharing bool `json:"content_sharing"`
}

// staleKey separates SIP and H.323 answers: only H.323 ones carry the password.
func staleKey(req AuthRequest) string {
	class := "sip:"
	if req.Method == "RRQ" {
		class = "h323:"
	}
	return class + strings.ToLower(req.Username)
}

func (a *httpAuth) Lookup(ctx context.Context, req AuthRequest) (AuthResult, error) {
	res, err := a.lookup(ctx, req)
	key := staleKey(req)
	switch {
	case err == nil && res.Allowed:
		a.remember(key, res)
	case err == nil:
		a.forget(key)
	default:
		if prev, ok := a.recall(key); ok {
			return prev, nil
		}
	}
	return res, err
}

func (a *httpAuth) lookup(ctx context.Context, req AuthRequest) (AuthResult, error) {
	body, err := json.Marshal(lookupRequest{
		Username:  req.Username,
		Realm:     req.Realm,
		Method:    req.Method,
		DeviceID:  req.DeviceID,
		SourceIP:  req.SourceIP,
		UserAgent: req.UserAgent,
	})
	if err != nil {
		return AuthResult{}, err
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.url, bytes.NewReader(body))
	if err != nil {
		return AuthResult{}, err
	}
	hreq.Header.Set("Authorization", "Bearer "+a.token)
	hreq.Header.Set("Content-Type", "application/json")
	hreq.Header.Set("Accept", "application/json")
	resp, err := a.client.Do(hreq)
	if err != nil {
		return AuthResult{}, fmt.Errorf("account lookup: %w", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxLookupBody))
	if err != nil {
		return AuthResult{}, fmt.Errorf("account lookup: reading the answer: %w", err)
	}
	var lr lookupResponse
	jsonErr := json.Unmarshal(data, &lr)
	switch resp.StatusCode {
	case http.StatusOK:
		if jsonErr != nil {
			return AuthResult{}, fmt.Errorf("account lookup: bad answer: %w", jsonErr)
		}
		if lr.Allowed == nil || !*lr.Allowed {
			return AuthResult{}, nil
		}
		return AuthResult{
			Allowed:     true,
			Extension:   lr.Extension,
			DisplayName: lr.DisplayName,
			HA1MD5:      strings.ToLower(lr.HA1MD5),
			HA1SHA256:   strings.ToLower(lr.HA1SHA256),
			Password:    lr.Password,

			ContentSharing: lr.ContentSharing,
		}, nil
	case http.StatusNotFound:
		if jsonErr == nil && lr.Allowed != nil && !*lr.Allowed {
			return AuthResult{}, nil // unknown or removed extension
		}
		return AuthResult{}, fmt.Errorf("account lookup: %s answered 404 without an account answer: is the lookup route enabled on the API server (DAAKIA_ONPREM=true and DAAKIA_REGISTRAR_TOKEN set)?", a.url)
	case http.StatusServiceUnavailable:
		// The account exists but its password cannot be used: refuse it, without counting
		// it against the endpoint's address (an admin resets the password).
		return AuthResult{NoPenalty: true, Reason: "the account's stored password is unusable: reset the extension's password"}, nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return AuthResult{}, fmt.Errorf("account lookup: the API server refused our token (HTTP %d): check registrar.auth.token / %s", resp.StatusCode, config.RegistrarTokenEnv)
	case http.StatusUnprocessableEntity, http.StatusBadRequest:
		return AuthResult{}, fmt.Errorf("account lookup: the API server refused the request (HTTP %d): %s", resp.StatusCode, snippet(data))
	}
	return AuthResult{}, fmt.Errorf("account lookup: unexpected HTTP %d: %s", resp.StatusCode, snippet(data))
}

// snippet is the start of a response body, for logs.
func snippet(b []byte) string {
	const n = 200
	if len(b) > n {
		b = b[:n]
	}
	return strings.ToValidUTF8(string(b), "?")
}

func (a *httpAuth) remember(key string, res AuthResult) {
	if a.staleTTL <= 0 {
		return
	}
	now := a.now()
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.stale[key]; !ok && len(a.stale) >= maxStale {
		for k, v := range a.stale {
			if now.Sub(v.at) > a.staleTTL {
				delete(a.stale, k)
			}
		}
		if len(a.stale) >= maxStale {
			return
		}
	}
	a.stale[key] = staleResult{res: res, at: now}
}

func (a *httpAuth) forget(key string) {
	a.mu.Lock()
	delete(a.stale, key)
	a.mu.Unlock()
}

func (a *httpAuth) recall(key string) (AuthResult, bool) {
	if a.staleTTL <= 0 {
		return AuthResult{}, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	v, ok := a.stale[key]
	if !ok {
		return AuthResult{}, false
	}
	if a.now().Sub(v.at) > a.staleTTL {
		delete(a.stale, key)
		return AuthResult{}, false
	}
	res := v.res
	res.Stale = true
	return res, true
}
