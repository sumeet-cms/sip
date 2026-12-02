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
const srvTimeout = 3 * time.Second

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
	for _, c := range srvChoices {
		_, records, err := outboundDNS.LookupSRV(ctx, c.service, c.proto, uri.Host)
		if err != nil || len(records) == 0 {
			continue
		}
		// Sorted by priority, shuffled by weight within it: take the first that resolves.
		for _, r := range records {
			target := strings.TrimSuffix(r.Target, ".")
			if target == "" || r.Port == 0 {
				continue // "." is the service deliberately not offered
			}
			ips, err := outboundDNS.LookupNetIP(ctx, "ip4", target)
			if err != nil || len(ips) == 0 {
				continue
			}
			return c.transport, net.JoinHostPort(ips[0].Unmap().String(), strconv.Itoa(int(r.Port))), true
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
