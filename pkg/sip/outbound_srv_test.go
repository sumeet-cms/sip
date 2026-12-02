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
	"errors"
	"net"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/sipgo/sip"
)

// fakeDNS answers SRV and address lookups from maps; anything else is not found.
type fakeDNS struct {
	srv     map[string][]*net.SRV // "_service._proto.name"
	ips     map[string]string
	queries []string
}

func (f *fakeDNS) LookupSRV(_ context.Context, service, proto, name string) (string, []*net.SRV, error) {
	key := "_" + service + "._" + proto + "." + name
	f.queries = append(f.queries, key)
	if r, ok := f.srv[key]; ok {
		return "", r, nil
	}
	return "", nil, errors.New("no such host")
}

func (f *fakeDNS) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	if ip, ok := f.ips[host]; ok {
		return []netip.Addr{netip.MustParseAddr(ip)}, nil
	}
	return nil, errors.New("no such host")
}

// Every other test in the package dials without real DNS.
func init() { outboundDNS = &fakeDNS{} }

func withDNS(t *testing.T, f *fakeDNS) {
	t.Helper()
	old := outboundDNS
	outboundDNS = f
	t.Cleanup(func() { outboundDNS = old })
}

func srvURI(t *testing.T, raw string) *sip.Uri {
	t.Helper()
	u, err := buildRawURI(raw, livekit.SIPTransport_SIP_TRANSPORT_AUTO)
	require.NoError(t, err)
	return u
}

func TestPickSRVTransportWebex(t *testing.T) {
	// Webex: SIP over TCP and TLS only, at hosts other than the domain's own address.
	f := &fakeDNS{
		srv: map[string][]*net.SRV{
			"_sip._tcp.meet309.webex.com":  {{Target: "ecccppr1.apac.pub.webex.com.", Port: 5060}},
			"_sips._tcp.meet309.webex.com": {{Target: "ecccppr1.apac.pub.webex.com.", Port: 5061}},
		},
		ips: map[string]string{"ecccppr1.apac.pub.webex.com": "62.109.200.10"},
	}
	withDNS(t, f)
	tr, dest, ok := pickSRVTransport(context.Background(), srvURI(t, "sip:pr26449091944@meet309.webex.com"))
	require.True(t, ok)
	assert.Equal(t, livekit.SIPTransport_SIP_TRANSPORT_TCP, tr)
	assert.Equal(t, "62.109.200.10:5060", dest)
}

func TestPickSRVTransportPrefersUDP(t *testing.T) {
	// Zoom lists UDP too: it is called over UDP, as before.
	f := &fakeDNS{
		srv: map[string][]*net.SRV{
			"_sip._udp.zoomcrc.com": {{Target: "zoomcrc.com.", Port: 5060}},
			"_sip._tcp.zoomcrc.com": {{Target: "zoomcrc.com.", Port: 5060}},
		},
		ips: map[string]string{"zoomcrc.com": "144.195.1.1"},
	}
	withDNS(t, f)
	tr, dest, ok := pickSRVTransport(context.Background(), srvURI(t, "sip:88910098913@zoomcrc.com"))
	require.True(t, ok)
	assert.Equal(t, livekit.SIPTransport_SIP_TRANSPORT_UDP, tr)
	assert.Equal(t, "144.195.1.1:5060", dest)
}

func TestPickSRVTransportTLSOnly(t *testing.T) {
	f := &fakeDNS{
		srv: map[string][]*net.SRV{
			"_sips._tcp.example.com": {{Target: ".", Port: 0}, {Target: "sip.example.com.", Port: 5061}},
		},
		ips: map[string]string{"sip.example.com": "198.51.100.7"},
	}
	withDNS(t, f)
	tr, dest, ok := pickSRVTransport(context.Background(), srvURI(t, "sip:room@example.com"))
	require.True(t, ok)
	assert.Equal(t, livekit.SIPTransport_SIP_TRANSPORT_TLS, tr)
	assert.Equal(t, "198.51.100.7:5061", dest)
}

func TestPickSRVTransportSkips(t *testing.T) {
	f := &fakeDNS{
		srv: map[string][]*net.SRV{"_sip._tcp.example.com": {{Target: "sip.example.com.", Port: 5060}}},
		ips: map[string]string{"sip.example.com": "198.51.100.7"},
	}
	withDNS(t, f)
	for _, raw := range []string{
		"sip:room@example.com:5070",          // a port chosen on purpose
		"sip:room@example.com;transport=udp", // a transport chosen on purpose
		"sip:room@203.0.113.5",               // an address
		"sips:room@example.com",              // TLS asked for: the transport layer's own way
		"sip:room@nosrv.example.net",         // no records
	} {
		_, _, ok := pickSRVTransport(context.Background(), srvURI(t, raw))
		assert.False(t, ok, raw)
	}
}

func TestRoutesOutbound(t *testing.T) {
	assert.False(t, routesOutbound(sipOutboundConfig{}))
	assert.True(t, routesOutbound(sipOutboundConfig{headers: map[string]string{"route": "<sip:proxy;lr>"}}))
	assert.True(t, routesOutbound(sipOutboundConfig{featureFlags: map[string]string{outboundRouteHeadersFeatureFlag: "true"}}))
}
