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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/rpc"
	"github.com/livekit/sipgo/sip"

	"github.com/livekit/sip/pkg/config"
	"github.com/livekit/sip/pkg/registrar"
)

func TestCallerStatusFor(t *testing.T) {
	assert.Equal(t, sip.StatusBusyHere, callerStatusFor([]int{408, 486}), "any busy device: busy")
	assert.Equal(t, sip.StatusBusyHere, callerStatusFor([]int{603}), "declined: busy")
	assert.Equal(t, sip.StatusTemporarilyUnavailable, callerStatusFor([]int{408, 487}))
	assert.Equal(t, sip.StatusTemporarilyUnavailable, callerStatusFor(nil))
}

func TestPBXIdentity(t *testing.T) {
	assert.Equal(t, "sip_1001_abcdefgh", pbxIdentity("1001", "SCL_abcdefghijk"))
	assert.Equal(t, "sip_1001_xy", pbxIdentity("1001", "xy"))
	assert.NotEqual(t, pbxIdentity("1001", "SCL_aaaaaaaa1"), pbxIdentity("1001", "SCL_bbbbbbbb1"),
		"two calls of one extension get distinct identities")
}

func sipSelf(src string) func(b *registrar.Binding) bool {
	return func(b *registrar.Binding) bool { return b.IsSIP() && b.Received == src }
}

func newPBXTestManager(t *testing.T) *callManager {
	t.Helper()
	conf := &config.Config{
		ApiKey: "key", ApiSecret: "secret-secret-secret-secret-secret", WsUrl: "ws://localhost:7880",
		Registrar: config.RegistrarConfig{Enabled: true, Domain: "crc.daakia.ai"},
	}
	require.NoError(t, conf.Registrar.ApplyDefaultsForTest())
	reg, err := registrar.New(conf.Registrar, "NE_test", conf.ApiSecret, registrar.NewMemStore(), logger.GetLogger())
	require.NoError(t, err)
	return &callManager{conf: conf, registrar: reg, log: logger.GetLogger()}
}

func TestPBXDispatch(t *testing.T) {
	cm := newPBXTestManager(t)
	caller := registrar.Caller{Extension: "1001", DisplayName: "Room A"}
	bindings := []*registrar.Binding{{Contact: "sip:1002@192.168.1.20", Received: "203.0.113.20:5060"}}
	p := cm.newPBXCall(logger.GetLogger(), caller, "1002", bindings, sipSelf("203.0.113.9:5060"), "SCL_callerid1234")
	assert.Equal(t, "ext-1001", p.room, "the caller's room")

	d, err := p.dispatch()
	require.NoError(t, err)
	assert.Equal(t, DispatchAccept, d.Result)
	assert.Equal(t, "ext-1001", d.Room.RoomName)
	assert.Equal(t, "ws://localhost:7880", d.Room.WsUrl)
	assert.Equal(t, "sip_1001_callerid", d.Room.Participant.Identity)
	assert.Equal(t, "Room A (1001)", d.Room.Participant.Name)
	assert.Equal(t, "1002", d.Room.Participant.Attributes[AttrPBXCallee])
	assert.Equal(t, livekit.SIPStatusCode_SIP_STATUS_TEMPORARILY_UNAVAILABLE, d.RingingTimeoutStatus)
	assert.Greater(t, d.RingingTimeout, 45*time.Second, "the callee legs time out first")
	assert.Empty(t, d.Room.Token, "the room connection signs a SIP participant token itself")
}

func TestPBXCallingOwnExtension(t *testing.T) {
	cm := newPBXTestManager(t)
	caller := registrar.Caller{Extension: "1001"}
	desk := &registrar.Binding{Contact: "sip:1001@192.168.1.9", Received: "203.0.113.9:5060"}
	phone := &registrar.Binding{Contact: "sip:1001@10.0.0.5", Received: "198.51.100.5:5060"}
	p := cm.newPBXCall(logger.GetLogger(), caller, "1001", []*registrar.Binding{desk, phone}, sipSelf("203.0.113.9:5060"), "SCL_x")
	assert.Equal(t, []*registrar.Binding{phone}, p.bindings, "the calling device does not ring itself")

	// An H.323 endpoint calling its own extension: its other devices, SIP and H.323, ring.
	poly := &registrar.Binding{Protocol: registrar.ProtocolH323, DeviceID: "ep1", Received: "203.0.113.9:1719"}
	other := &registrar.Binding{Protocol: registrar.ProtocolH323, DeviceID: "ep2", Received: "203.0.113.9:1719"}
	p = cm.newPBXCall(logger.GetLogger(), caller, "1001", []*registrar.Binding{desk, poly, other}, func(b *registrar.Binding) bool {
		return b.Protocol == registrar.ProtocolH323 && b.DeviceID == "ep1"
	}, "SCL_y")
	assert.Equal(t, []*registrar.Binding{desk, other}, p.bindings)
}

func TestPBXAllLegsFail(t *testing.T) {
	cm := newPBXTestManager(t)
	p := cm.newPBXCall(logger.GetLogger(), registrar.Caller{Extension: "1001"}, "1002", nil, nil, "SCL_x")
	a, b := &pbxLeg{cancel: func() {}}, &pbxLeg{cancel: func() {}}
	p.legs = []*pbxLeg{a, b}
	p.legFailed(a, 408)
	select {
	case <-p.failed:
		t.Fatal("one device is still ringing")
	default:
	}
	p.legFailed(b, 486)
	assert.Equal(t, sip.StatusBusyHere, <-p.failed)

	// No device left to ring (e.g. calling yourself from your only device): busy.
	p = cm.newPBXCall(logger.GetLogger(), registrar.Caller{Extension: "1001"}, "1002", nil, nil, "SCL_y")
	p.ring(t.Context(), func() {})
	assert.Equal(t, sip.StatusBusyHere, <-p.failed)
}

func TestApplyInviteResponseKeepsPinnedDestination(t *testing.T) {
	newReq := func() *sip.Request {
		uri := sip.Uri{Scheme: "sip", User: "1002", Host: "192.168.1.20", Port: 5060}
		req := sip.NewRequest(sip.INVITE, uri)
		req.SetDestination("203.0.113.20:41234")
		return req
	}
	res := func(contact string) *sip.Response {
		r := sip.NewResponse(200, "OK")
		var c sip.ContactHeader
		c.Address = sip.Uri{Scheme: "sip", User: "1002", Host: contact, Port: 5060}
		r.AppendHeader(&c)
		return r
	}

	req := newReq()
	applyInviteResponse(req, res("192.168.1.21"), "203.0.113.20:41234")
	assert.Equal(t, "203.0.113.20:41234", req.Destination(), "a private Contact is unreachable: keep the observed address")

	req = newReq()
	applyInviteResponse(req, res("192.168.1.21"), "")
	assert.Equal(t, "192.168.1.21:5060", req.Destination(), "without a pinned address the Contact is used, as before")
}

func TestPBXLegRingingOnce(t *testing.T) {
	p := &pbxCall{ringing: make(chan struct{})}
	select {
	case <-p.ringing:
		t.Fatal("ringing before any leg rings")
	default:
	}
	p.legRinging()
	p.legRinging() // a second device ringing does not panic
	select {
	case <-p.ringing:
	default:
		t.Fatal("not ringing")
	}
}

// A room calls an extension with two devices: each rings as "<requested identity>_<n>", and the
// room's attributes ride on both, so the room can follow and hang up every device of its call.
func TestPBXRoomCallLegIdentities(t *testing.T) {
	cm := newPBXTestManager(t)
	desk := &registrar.Binding{Contact: "sip:1001@10.0.0.1"}
	poly := &registrar.Binding{Contact: "h323:1001", DisplayName: "Poly"}
	req := &rpc.InternalCreateSIPParticipantRequest{
		RoomName:              "dk_room",
		ParticipantIdentity:   "sipout_abc",
		ParticipantName:       "Extension 1001",
		ParticipantAttributes: map[string]string{"daakia.dial_out": "1"},
	}
	p := cm.newPBXRoomCall(logger.GetLogger(), req, registrar.Caller{Extension: "daakia"}, "1001", []*registrar.Binding{desk, poly})
	id1, name, attrs := p.legParticipant(desk, "SCL_1")
	id2, _, _ := p.legParticipant(poly, "SCL_2")
	assert.Equal(t, "sipout_abc_1", id1)
	assert.Equal(t, "sipout_abc_2", id2)
	assert.Equal(t, "Extension 1001", name)
	assert.Equal(t, "1", attrs["daakia.dial_out"])

	one := cm.newPBXRoomCall(logger.GetLogger(), req, registrar.Caller{Extension: "daakia"}, "1001", []*registrar.Binding{desk})
	id, _, _ := one.legParticipant(desk, "SCL_3")
	assert.Equal(t, "sipout_abc", id, "one device: the requested identity as is")
}

func TestPBXRoomCallRingingTimeout(t *testing.T) {
	cm := newPBXTestManager(t)
	desk := &registrar.Binding{Contact: "sip:1001@10.0.0.1"}
	req := &rpc.InternalCreateSIPParticipantRequest{RoomName: "dk_room", ParticipantIdentity: "sipout_abc"}
	p := cm.newPBXRoomCall(logger.GetLogger(), req, registrar.Caller{Extension: "daakia"}, "1001", []*registrar.Binding{desk})
	assert.Equal(t, cm.registrar.Config().RingingTimeout, p.legRingingTimeout(), "none asked: the registrar's")

	req.RingingTimeout = durationpb.New(60 * time.Second)
	p = cm.newPBXRoomCall(logger.GetLogger(), req, registrar.Caller{Extension: "daakia"}, "1001", []*registrar.Binding{desk})
	assert.Equal(t, 60*time.Second, p.legRingingTimeout(), "the room's request decides how long devices ring")
}

func TestPBXOutsideCaller(t *testing.T) {
	cm := newPBXTestManager(t)
	bindings := []*registrar.Binding{{Contact: "sip:1003@192.168.1.30", Received: "203.0.113.30:5060"}}

	// A Webex room calling 1003: its own room, and its own address as the caller ID.
	webex := registrar.Caller{Extension: "26449091944", DisplayName: "Webex", Host: "meet309.webex.com"}
	require.True(t, webex.External())
	p := cm.newPBXCall(logger.GetLogger(), webex, "1003", bindings, nil, "SCL_PFLCCwtQYYvu")
	assert.Equal(t, "ext-in-PFLCCwtQYYvu", p.room, "a room of this call only")
	assert.Equal(t, "sip:26449091944@meet309.webex.com", p.callerURI())
	assert.Len(t, p.bindings, 1, "the extension's device rings")

	// An outside user named like one of our extensions never joins that extension's room.
	spoof := registrar.Caller{Extension: "1001", Host: "evil.example.com"}
	q := cm.newPBXCall(logger.GetLogger(), spoof, "1003", bindings, nil, "SCL_abcdefgh")
	assert.NotEqual(t, "ext-1001", q.room)
	assert.Equal(t, "sip:1001@evil.example.com", q.callerURI())

	// A registered caller keeps its extension's room and our domain.
	own := cm.newPBXCall(logger.GetLogger(), registrar.Caller{Extension: "1001"}, "1003", bindings, nil, "SCL_x")
	assert.Equal(t, "ext-1001", own.room)
	assert.Equal(t, "sip:1001@crc.daakia.ai", own.callerURI())
}
