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
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/livekit/sip/pkg/config"
)

const testToken = "0123456789abcdef0123456789abcdef"

// fakeAPI is the API server's account lookup: extension -> password.
type fakeAPI struct {
	t   *testing.T
	srv *httptest.Server

	mu       sync.Mutex
	accounts map[string]string
	broken   map[string]bool // stored password cannot be decrypted: 503
	content  map[string]bool // accounts with content_sharing
	status   int             // when non-zero, every request gets it (an outage, a bad token)
	reqs     []lookupRequest
}

func newFakeAPI(t *testing.T, accounts map[string]string) *fakeAPI {
	f := &fakeAPI{t: t, accounts: accounts, broken: map[string]bool{}, content: map[string]bool{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func hexHash(h interface{ Sum([]byte) []byte }) string { return hex.EncodeToString(h.Sum(nil)) }

func (f *fakeAPI) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Cache-Control", "no-store")
	if f.status != 0 {
		w.WriteHeader(f.status)
		_, _ = w.Write([]byte(`{"detail":"nope"}`))
		return
	}
	if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+testToken {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var req lookupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Username == "" || req.Realm == "" ||
		(req.Method != "REGISTER" && req.Method != "INVITE" && req.Method != "RRQ") {
		w.WriteHeader(http.StatusUnprocessableEntity)
		return
	}
	f.reqs = append(f.reqs, req)
	pw, ok := f.accounts[req.Username]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"allowed": false}`))
		return
	}
	if f.broken[req.Username] {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	a := strings.Join([]string{req.Username, req.Realm, pw}, ":")
	m, s := md5.New(), sha256.New()
	m.Write([]byte(a))
	s.Write([]byte(a))
	resp := map[string]any{"allowed": true, "extension": req.Username, "display_name": "Room " + req.Username,
		"ha1_md5": strings.ToUpper(hexHash(m)), "ha1_sha256": hexHash(s)}
	if req.Method == "RRQ" {
		resp["password"] = pw
	}
	if f.content[req.Username] {
		resp["content_sharing"] = true
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func (f *fakeAPI) set(fn func(f *fakeAPI)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeAPI) authConfig() config.RegistrarAuthConfig {
	return config.RegistrarAuthConfig{Mode: config.RegistrarAuthHTTP, URL: f.srv.URL + "/internal/registrar/v1/lookup", Token: testToken, Timeout: time.Second, StaleTTL: 10 * time.Minute}
}

func newTestHTTPAuth(t *testing.T, f *fakeAPI) *httpAuth {
	a, err := NewAuthenticator(f.authConfig())
	require.NoError(t, err)
	return a.(*httpAuth)
}

func TestHTTPAuthLookup(t *testing.T) {
	ctx := context.Background()
	f := newFakeAPI(t, map[string]string{"1001": "pw", "1002": "pw2"})
	a := newTestHTTPAuth(t, f)

	res, err := a.Lookup(ctx, AuthRequest{Username: "1001", Realm: "meet.example.local", Method: "REGISTER", SourceIP: "10.0.0.1", UserAgent: "Poly"})
	require.NoError(t, err)
	assert.True(t, res.Allowed)
	assert.Equal(t, "1001", res.Extension)
	assert.Equal(t, "Room 1001", res.DisplayName)
	assert.Empty(t, res.Password, "SIP answers carry no password")
	assert.Equal(t, strings.ToLower(res.HA1MD5), res.HA1MD5, "HA1 is compared as lower-case hex")
	ha1, _ := HA1("MD5", "1001", "meet.example.local", "pw")
	assert.Equal(t, ha1, res.HA1MD5)
	assert.Equal(t, lookupRequest{Username: "1001", Realm: "meet.example.local", Method: "REGISTER", SourceIP: "10.0.0.1", UserAgent: "Poly"}, f.reqs[0])

	res, err = a.Lookup(ctx, AuthRequest{Username: "1001", Realm: "meet.example.local", Method: "RRQ"})
	require.NoError(t, err)
	assert.Equal(t, "pw", res.Password, "H.323 answers carry the password")

	res, err = a.Lookup(ctx, AuthRequest{Username: "9999", Realm: "meet.example.local", Method: "REGISTER"})
	require.NoError(t, err, "an unknown extension is a refusal, not an error")
	assert.False(t, res.Allowed)
	assert.False(t, res.NoPenalty)

	f.set(func(f *fakeAPI) { f.broken["1002"] = true })
	res, err = a.Lookup(ctx, AuthRequest{Username: "1002", Realm: "meet.example.local", Method: "REGISTER"})
	require.NoError(t, err)
	assert.False(t, res.Allowed)
	assert.True(t, res.NoPenalty, "a broken account is refused without a ban")

	_, err = a.Lookup(ctx, AuthRequest{Username: "1003", Realm: "meet.example.local", Method: "BYE"})
	assert.ErrorContains(t, err, "422")

	conf := f.authConfig()
	conf.Token = "wrong"
	bad, err := NewAuthenticator(conf)
	require.NoError(t, err)
	_, err = bad.Lookup(ctx, AuthRequest{Username: "1001", Realm: "meet.example.local", Method: "REGISTER"})
	assert.ErrorContains(t, err, "token")

	// The route disabled on the API server: a 404 that is not an account answer.
	f.set(func(f *fakeAPI) { f.status = http.StatusNotFound })
	_, err = a.Lookup(ctx, AuthRequest{Username: "7777", Realm: "meet.example.local", Method: "REGISTER"})
	assert.ErrorContains(t, err, "DAAKIA_ONPREM")
}

// content_sharing is per account, absent meaning off, and kept in a stale answer.
func TestHTTPAuthContentSharing(t *testing.T) {
	ctx := context.Background()
	f := newFakeAPI(t, map[string]string{"1001": "pw", "1002": "pw2"})
	f.content["1001"] = true
	a := newTestHTTPAuth(t, f)

	res, err := a.Lookup(ctx, AuthRequest{Username: "1001", Realm: "r", Method: "INVITE"})
	require.NoError(t, err)
	assert.True(t, res.ContentSharing)
	res, err = a.Lookup(ctx, AuthRequest{Username: "1002", Realm: "r", Method: "INVITE"})
	require.NoError(t, err)
	assert.False(t, res.ContentSharing, "absent means off")

	f.set(func(f *fakeAPI) { f.status = http.StatusBadGateway })
	res, err = a.Lookup(ctx, AuthRequest{Username: "1001", Realm: "r", Method: "INVITE"})
	require.NoError(t, err)
	assert.True(t, res.Stale)
	assert.True(t, res.ContentSharing)
}

// While the API server cannot be reached, an account's last answer is used for StaleTTL.
func TestHTTPAuthStale(t *testing.T) {
	ctx := context.Background()
	f := newFakeAPI(t, map[string]string{"1001": "pw", "1002": "pw2"})
	a := newTestHTTPAuth(t, f)
	now := time.Unix(1_800_000_000, 0)
	a.now = func() time.Time { return now }
	sipReq := AuthRequest{Username: "1001", Realm: "r", Method: "REGISTER"}
	rrqReq := AuthRequest{Username: "1001", Realm: "r", Method: "RRQ"}

	_, err := a.Lookup(ctx, sipReq)
	require.NoError(t, err)
	_, err = a.Lookup(ctx, AuthRequest{Username: "1002", Realm: "r", Method: "REGISTER"})
	require.NoError(t, err)

	f.set(func(f *fakeAPI) { f.status = http.StatusBadGateway })
	res, err := a.Lookup(ctx, sipReq)
	require.NoError(t, err)
	assert.True(t, res.Allowed)
	assert.True(t, res.Stale)
	assert.Equal(t, "1001", res.Extension)
	_, err = a.Lookup(ctx, rrqReq)
	assert.Error(t, err, "H.323 answers are kept apart from SIP ones")

	now = now.Add(11 * time.Minute)
	_, err = a.Lookup(ctx, sipReq)
	assert.Error(t, err, "too old")

	// The API server answering again: always asked; a removal drops the kept answer.
	f.set(func(f *fakeAPI) { f.status = 0; delete(f.accounts, "1002") })
	res, err = a.Lookup(ctx, AuthRequest{Username: "1002", Realm: "r", Method: "REGISTER"})
	require.NoError(t, err)
	assert.False(t, res.Allowed)
	f.set(func(f *fakeAPI) { f.status = http.StatusBadGateway })
	_, err = a.Lookup(ctx, AuthRequest{Username: "1002", Realm: "r", Method: "REGISTER"})
	assert.Error(t, err, "a removed account is not kept")

	// Unreachable altogether.
	f.srv.Close()
	f2 := newFakeAPI(t, map[string]string{"1003": "x"})
	a2 := newTestHTTPAuth(t, f2)
	a2.url = f.srv.URL
	_, err = a2.Lookup(ctx, AuthRequest{Username: "1003", Realm: "r", Method: "REGISTER"})
	assert.Error(t, err)
}

func TestHTTPAuthTimeout(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-block }))
	defer srv.Close()
	defer close(block)
	a, err := NewAuthenticator(config.RegistrarAuthConfig{Mode: config.RegistrarAuthHTTP, URL: srv.URL, Token: testToken})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = a.Lookup(ctx, AuthRequest{Username: "1001", Realm: "r", Method: "REGISTER"})
	assert.Error(t, err)
}

// A phone registers through the registrar against the API server's HA1.
func TestHandleRegisterHTTPAuth(t *testing.T) {
	ctx := context.Background()
	f := newFakeAPI(t, map[string]string{"1001": "pw", "1002": "pw2"})
	r := newTestRegistrar(t, nil, "MD5", "SHA-256")
	r.auth = newTestHTTPAuth(t, f)
	src := "106.222.209.124:3981"
	contactURI := "<sip:1001@192.168.1.9:5060>"

	tx := &fakeTx{}
	r.HandleRegister(ctx, parseReq(t, register("1001", 1, contactURI, "3600", ""), src), tx)
	chals := tx.last().GetHeaders("WWW-Authenticate")
	require.Len(t, chals, 2)

	authz := answer(t, chals[0].Value(), "REGISTER", "sip:crc.daakia.ai", "1001", "wrong")
	tx = &fakeTx{}
	r.HandleRegister(ctx, parseReq(t, register("1001", 2, contactURI, "3600", authz), src), tx)
	assert.Equal(t, sip.StatusUnauthorized, tx.last().StatusCode, "wrong password")

	for i, chal := range chals { // MD5, then SHA-256
		authz = answer(t, chal.Value(), "REGISTER", "sip:crc.daakia.ai", "1001", "pw")
		tx = &fakeTx{}
		r.HandleRegister(ctx, parseReq(t, register("1001", 3+i, contactURI, "3600", authz), src), tx)
		require.Equal(t, sip.StatusOK, tx.last().StatusCode)
	}
	bs, err := r.Lookup(ctx, "1001")
	require.NoError(t, err)
	require.Len(t, bs, 1)
	assert.Equal(t, "Room 1001", bs[0].DisplayName, "the API server's display name")
	last := f.reqs[len(f.reqs)-1]
	assert.Equal(t, "crc.daakia.ai", last.Realm)
	assert.Equal(t, "REGISTER", last.Method)

	// Unknown extension: refused (challenged again).
	authz = answer(t, chals[0].Value(), "REGISTER", "sip:crc.daakia.ai", "3003", "pw")
	tx = &fakeTx{}
	r.HandleRegister(ctx, parseReq(t, register("3003", 6, "<sip:3003@192.168.1.9:5060>", "3600", authz), src), tx)
	assert.Equal(t, sip.StatusUnauthorized, tx.last().StatusCode)

	// A broken account is refused without counting toward a ban, however often it retries.
	f.set(func(f *fakeAPI) { f.broken["1002"] = true })
	for i := range 15 {
		authz = answer(t, chals[0].Value(), "REGISTER", "sip:crc.daakia.ai", "1002", "pw2")
		tx = &fakeTx{}
		r.HandleRegister(ctx, parseReq(t, register("1002", 10+i, "<sip:1002@192.168.1.9:5060>", "3600", authz), src), tx)
		assert.Equal(t, sip.StatusForbidden, tx.last().StatusCode)
	}
	assert.False(t, r.ipLim.banned("106.222.209.124"))

	// The API server down: 1001 keeps its registration, 1002 has no kept answer: 503.
	f.set(func(f *fakeAPI) { f.status = http.StatusInternalServerError })
	authz = answer(t, chals[1].Value(), "REGISTER", "sip:crc.daakia.ai", "1001", "pw")
	tx = &fakeTx{}
	r.HandleRegister(ctx, parseReq(t, register("1001", 40, contactURI, "3600", authz), src), tx)
	assert.Equal(t, sip.StatusOK, tx.last().StatusCode)
	authz = answer(t, chals[0].Value(), "REGISTER", "sip:crc.daakia.ai", "1002", "pw2")
	tx = &fakeTx{}
	r.HandleRegister(ctx, parseReq(t, register("1002", 41, "<sip:1002@192.168.1.9:5060>", "3600", authz), src), tx)
	assert.Equal(t, sip.StatusServiceUnavailable, tx.last().StatusCode)
}
