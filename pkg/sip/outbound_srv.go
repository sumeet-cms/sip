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

package sip

import (
	"context"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/sipgo/sip"
)

// srvTimeout bounds the DNS lookups of one dial-out.
const srvTimeout = 5 * time.Second

// srvGrace is how long, once a less preferred service has answered, we still wait for a more
// preferred one. A resolver that has the records answers in milliseconds; one still pending
// after this is a slow "not found" (some resolvers take seconds to say so).
const srvGrace = 750 * time.Millisecond

// srvResolver is the DNS the transport pick uses; tests replace it.
type srvResolver interface {
	LookupSRV(ctx context.Context, service, proto, name string) (string, []*net.SRV, error)
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

var outboundDNS srvResolver = net.DefaultResolver

// srvChoices are the SIP services a domain may publish (RFC 3263 §4.1), in the order we take
// them. UDP first: a domain that offers it is called as before (UDP is also what a request
// without SRV uses). TCP before TLS, which needs SRTP at many services.
var srvChoices = []struct {
	service, proto string
	transport      livekit.SIPTransport
}{
	{"sip", "udp", livekit.SIPTransport_SIP_TRANSPORT_UDP},
	{"sip", "tcp", livekit.SIPTransport_SIP_TRANSPORT_TCP},
	{"sips", "tcp", livekit.SIPTransport_SIP_TRANSPORT_TLS},
}

// pickSRVTransport finds where to send a dial-out to a domain, from its SIP SRV records, when
// the request leaves both the transport and the port open. A service such as Webex lists its
// SIP servers only there: the domain's own address is a web front end that never answers SIP,
// and it takes no UDP. It returns the transport and the address of the first record that
// resolves, or ok false when the domain publishes none (then the host is called as before).
func pickSRVTransport(ctx context.Context, uri *sip.Uri) (livekit.SIPTransport, string, bool) {
	if uri == nil || uri.Host == "" || uri.Port != 0 {
		return 0, "", false
	}
	if uri.UriParams != nil {
		if v, ok := uri.UriParams.Get("transport"); ok && v != "" {
			return 0, "", false
		}
	}
	if strings.EqualFold(uri.Scheme, "sips") {
		return 0, "", false
	}
	if _, err := netip.ParseAddr(strings.Trim(uri.Host, "[]")); err == nil {
		return 0, "", false
	}
	ctx, cancel := context.WithTimeout(ctx, srvTimeout)
	defer cancel()
	// The services are looked up at once, not in turn: a resolver slow to say "not found" for
	// the preferred ones (UDP, TCP) must not use up the time before the one that exists (Webex
	// lists only TLS).
	type answer struct {
		i       int
		records []*net.SRV
	}
	dns := outboundDNS // read once, before the lookups start on their own goroutines
	answers := make(chan answer, len(srvChoices))
	for i, c := range srvChoices {
		go func() {
			_, records, err := dns.LookupSRV(ctx, c.service, c.proto, uri.Host)
			if err != nil {
				records = nil
			}
			answers <- answer{i, records}
		}()
	}
	got := make([][]*net.SRV, len(srvChoices))
	done := make([]bool, len(srvChoices))
	var grace <-chan time.Time
	// best is the most preferred service that is settled: everything before it answered empty.
	best := func() (int, bool) {
		for i := range srvChoices {
			if !done[i] {
				return -1, false
			}
			if len(got[i]) > 0 {
				return i, true
			}
		}
		return -1, true
	}
	pick := -1
wait:
	for pending := len(srvChoices); pending > 0; {
		select {
		case a := <-answers:
			pending--
			done[a.i], got[a.i] = true, a.records
			if i, settled := best(); settled {
				pick = i
				break wait
			}
			if len(a.records) > 0 && grace == nil {
				grace = time.After(srvGrace)
			}
		case <-grace:
			break wait
		case <-ctx.Done():
			break wait
		}
	}
	if pick < 0 {
		// Out of time: take the most preferred service that answered.
		for i := range srvChoices {
			if len(got[i]) > 0 {
				pick = i
				break
			}
		}
	}
	for i := max(pick, 0); pick >= 0 && i < len(srvChoices); i++ {
		if i != pick && len(got[i]) == 0 {
			continue
		}
		// Sorted by priority, shuffled by weight within it: take the first that resolves.
		for _, r := range got[i] {
			target := strings.TrimSuffix(r.Target, ".")
			if target == "" || r.Port == 0 {
				continue // "." is the service deliberately not offered
			}
			ips, err := dns.LookupNetIP(ctx, "ip4", target)
			if err != nil || len(ips) == 0 {
				continue
			}
			return srvChoices[i].transport, net.JoinHostPort(ips[0].Unmap().String(), strconv.Itoa(int(r.Port))), true
		}
	}
	return 0, "", false
}

// routesOutbound reports whether a dial-out goes through a proxy (Route headers), which then
// picks the far end's address itself.
func routesOutbound(c sipOutboundConfig) bool {
	if c.featureFlags[outboundRouteHeadersFeatureFlag] == "true" {
		return true
	}
	for k := range c.headers {
		if strings.EqualFold(k, "Route") {
			return true
		}
	}
	return false
}
