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

package call

import (
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/livekit/protocol/logger"
	"github.com/stretchr/testify/require"

	"github.com/livekit/sip/pkg/h323/h245"
)

var (
	ourContent      = netip.MustParseAddrPort("203.0.113.1:30020")
	ourContentRTCP  = netip.MustParseAddrPort("203.0.113.1:30021")
	polyContentRTCP = netip.MustParseAddrPort("192.168.1.20:2331")
)

type contentRecorder struct {
	mu     sync.Mutex
	events []bool
	last   *ContentMedia
}

func (r *contentRecorder) on(m *ContentMedia, shared bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, shared)
	if m != nil {
		r.last = m
	}
}

func (r *contentRecorder) get() []bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]bool(nil), r.events...)
}

func newContentSession(t *testing.T, content bool) (*h245Session, *contentRecorder) {
	s := newH245Session(logger.NewTestLogger(t), false)
	v := localVideo(ourVideo, ourVRTCP)
	if content {
		v.Content = &LocalContent{RTP: ourContent, RTCP: ourContentRTCP, Receive: h245.H264{Profiles: h245.H264ProfileBaseline, Level: 71, MaxBitRate: 1536000}}
	}
	s.setLocal(&localMedia{RTP: ourRTP, RTCP: ourRTCP, Codecs: audioOf([]h245.AudioCodec{h245.G711Alaw64k}, 20), Video: v})
	rec := &contentRecorder{}
	fn := rec.on
	s.onContent.Store(&fn)
	return s, rec
}

// feed hands encoded PDUs to the session and decodes its replies.
func feed(t *testing.T, s *h245Session, pdus ...[]byte) []*h245.Message {
	t.Helper()
	var in []*h245.Message
	for _, p := range pdus {
		ms, err := h245.Decode(p)
		require.NoError(t, err)
		in = append(in, ms...)
	}
	var out []*h245.Message
	for _, r := range s.handle(in) {
		ms, err := h245.Decode(r)
		require.NoError(t, err)
		out = append(out, ms...)
	}
	return out
}

func contentOLC(channel uint16, role int) []byte {
	return h245.EncodeOLC(&h245.OpenLogicalChannel{
		Channel: channel,
		Forward: h245.DataType{Video: &h245.Video{H264: &h245.H264{Profiles: h245.H264ProfileHigh, Level: 71}, Kind: "extended", Role: role}},
		ForwardParams: &h245.ChannelParams{
			SessionID:           32,
			MediaControlChannel: polyContentRTCP,
			DynamicPayloadType:  109,
		},
	})
}

func tokenRequest(channel uint16) []byte {
	return h245.EncodeGeneric(h245.Request, h245.OIDH239Message, h245.H239TokenRequest, []h245.GenericParam{
		{ID: h245.H239ParamTerminalLabel}, {ID: h245.H239ParamChannelID, Value: uint32(channel)}, {ID: h245.H239ParamSymmetryBreaking, Value: 9},
	})
}

func tokenRelease(channel uint16) []byte {
	return h245.EncodeGeneric(h245.Command, h245.OIDH239Message, h245.H239TokenRelease, []h245.GenericParam{
		{ID: h245.H239ParamTerminalLabel}, {ID: h245.H239ParamChannelID, Value: uint32(channel)},
	})
}

func eventually(t *testing.T, rec *contentRecorder, want ...bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		got := rec.get()
		if len(got) != len(want) {
			return false
		}
		for i := range got {
			if got[i] != want[i] {
				return false
			}
		}
		return true
	}, time.Second, 5*time.Millisecond, "events %v, want %v", rec.get(), want)
}

func TestContentTCS(t *testing.T) {
	s, _ := newContentSession(t, true)
	m, err := h245.Decode(s.tcs([]h245.AudioCodec{h245.G711Alaw64k}))
	require.NoError(t, err)
	require.True(t, m[0].TCS.H239Control)
	require.Len(t, m[0].TCS.ContentVideo, 1)

	s, _ = newContentSession(t, false)
	m, err = h245.Decode(s.tcs([]h245.AudioCodec{h245.G711Alaw64k}))
	require.NoError(t, err)
	require.False(t, m[0].TCS.H239Control)
}

// The endpoint asks for the token, then opens its channel; releases, then closes it.
func TestContentTokenThenChannel(t *testing.T) {
	s, rec := newContentSession(t, true)

	out := feed(t, s, tokenRequest(7))
	require.Len(t, out, 1)
	require.Equal(t, h245.RespGeneric, out[0].Type)
	require.True(t, out[0].Generic.Has(h245.H239ParamAcknowledge))
	require.EqualValues(t, 7, out[0].Generic.Params[h245.H239ParamChannelID])
	require.Empty(t, rec.get(), "no channel yet")

	out = feed(t, s, contentOLC(7, h245.RolePresentation))
	require.Len(t, out, 1)
	require.Equal(t, h245.RespOLCAck, out[0].Type)
	require.Equal(t, ourContent, out[0].OLCAck.MediaChannel)
	require.Equal(t, ourContentRTCP, out[0].OLCAck.MediaControlChannel)
	require.Equal(t, 32, out[0].OLCAck.SessionID, "the endpoint's session")
	eventually(t, rec, true)
	rec.mu.Lock()
	require.Equal(t, 109, rec.last.PayloadType)
	require.Equal(t, polyContentRTCP, rec.last.RemoteRTCP)
	require.EqualValues(t, 7, rec.last.Channel)
	rec.mu.Unlock()
	require.NotNil(t, s.contentFastUpdate())

	require.Empty(t, feed(t, s, tokenRelease(7)))
	eventually(t, rec, true, false)

	// Shares again on the same channel, then closes it.
	feed(t, s, tokenRequest(7))
	eventually(t, rec, true, false, true)
	out = feed(t, s, h245.EncodeCLC(7))
	require.Equal(t, h245.RespCLCAck, out[0].Type)
	eventually(t, rec, true, false, true, false)
	require.Nil(t, s.contentFastUpdate())
}

// Some endpoints open the channel without asking for the token.
func TestContentChannelWithoutToken(t *testing.T) {
	s, rec := newContentSession(t, true)
	feed(t, s, contentOLC(9, h245.RolePresentation))
	eventually(t, rec, true)
	out := feed(t, s, contentOLC(10, h245.RolePresentation))
	require.Equal(t, h245.RespOLCReject, out[0].Type, "one presentation channel")
	feed(t, s, h245.EncodeCLC(9))
	eventually(t, rec, true, false)
}

func TestContentRefused(t *testing.T) {
	s, rec := newContentSession(t, false)
	out := feed(t, s, tokenRequest(7))
	require.True(t, out[0].Generic.Has(h245.H239ParamReject))
	out = feed(t, s, contentOLC(7, h245.RolePresentation))
	require.Equal(t, h245.RespOLCReject, out[0].Type)
	time.Sleep(20 * time.Millisecond)
	require.Empty(t, rec.get())

	// A live-role channel is refused even with content on.
	s, rec = newContentSession(t, true)
	out = feed(t, s, contentOLC(7, h245.RoleLive))
	require.Equal(t, h245.RespOLCReject, out[0].Type)
	time.Sleep(20 * time.Millisecond)
	require.Empty(t, rec.get())

	// The main video channel is unaffected by content.
	require.Nil(t, s.video.remoteOLC)
}
