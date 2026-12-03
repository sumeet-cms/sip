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

	"github.com/pion/rtp"
	psdp "github.com/pion/sdp/v3"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/logger"
	"github.com/livekit/sip/pkg/videomix"
)

// fakeRepairMixer is a videomix.Mixer that records what the repair does with it.
type fakeRepairMixer struct {
	videomix.Mixer // unused methods panic
	in             []rtp.Packet
	onPacket       func(*rtp.Packet)
	view           videomix.View
	keyframes      int
	closed         bool
}

func (m *fakeRepairMixer) WriteRTP(p *rtp.Packet) error {
	m.in = append(m.in, *p)
	return nil
}

func (m *fakeRepairMixer) Frames() uint64 { return uint64(len(m.in)) }

func (m *fakeRepairMixer) AddOutput(spec videomix.OutputSpec, view videomix.View, onPacket func(*rtp.Packet)) (videomix.Output, error) {
	m.view, m.onPacket = view, onPacket
	return &fakeRepairOutput{m: m, spec: spec}, nil
}

func (m *fakeRepairMixer) Close() { m.closed = true }

type fakeRepairOutput struct {
	m    *fakeRepairMixer
	spec videomix.OutputSpec
}

func (o *fakeRepairOutput) Spec() videomix.OutputSpec { return o.spec }
func (o *fakeRepairOutput) RequestKeyframe()          { o.m.keyframes++ }
func (o *fakeRepairOutput) SetBitrateLimit(int)       {}
func (o *fakeRepairOutput) Close()                    {}

func newTestRepair() (*videoRepair, *fakeRepairMixer) {
	m := &fakeRepairMixer{}
	return &videoRepair{log: logger.GetLogger(), mixer: m, in: m, ssrc: 0xabcd,
		spec: videomix.OutputSpec{Width: 1280, Height: 720, BitrateKbps: 1024, PacketizationMode: 1}}, m
}

// An endpoint that ignores keyframe requests (a Poly over H.323) gets its video re-encoded: the
// room then gets the bridge's stream, numbered on from the endpoint's, and keyframe requests
// are answered by the bridge's encoder.
func TestVideoRepairTakesOver(t *testing.T) {
	r, m := newTestRepair()
	w := &recordingVideoWriter{}
	v := &videoPort{log: logger.GetLogger(), repair: r}
	v.sink.Store(&videoWriterBox{w: w})

	// The endpoint's stream so far, forwarded as is and decoded by the repair.
	pass := newH264Passthrough(nil)
	var out []rtp.Packet
	for i := range 3 {
		h := rtp.Header{SSRC: 1, SequenceNumber: uint16(100 + i), Timestamp: uint32(9000 + 3000*i), Marker: true}
		out = pass.process(&h, []byte{0x41, 0x9a, byte(i)}, out)
		for j := range out {
			r.decode(&out[j])
			require.NoError(t, w.WriteRTP(&out[j]))
		}
	}
	require.Len(t, m.in, 3)
	require.False(t, r.active())

	v.startRepair(r, pass, 4*time.Second)
	require.True(t, r.active())
	require.Equal(t, videomix.View{Solo: repairInputID}, m.view)
	require.Equal(t, 1, m.keyframes, "the re-encoded stream starts at a keyframe")

	// The encoder's packets reach the room on the room stream's numbering.
	m.onPacket(&rtp.Packet{Header: rtp.Header{SequenceNumber: 5000, Timestamp: 777777, Marker: true}, Payload: []byte{0x65, 0x88, 0x80}})
	m.onPacket(&rtp.Packet{Header: rtp.Header{SequenceNumber: 5001, Timestamp: 780777, Marker: true}, Payload: []byte{0x41, 0x9a, 0x00}})
	w.mu.Lock()
	got := append([]rtp.Packet(nil), w.pkts...)
	w.mu.Unlock()
	require.Len(t, got, 5)
	require.Equal(t, uint16(103), got[3].SequenceNumber)
	require.Equal(t, uint32(15000+streamGapTS), got[3].Timestamp)
	require.Equal(t, uint16(104), got[4].SequenceNumber)
	require.Equal(t, uint32(15000+streamGapTS+3000), got[4].Timestamp)

	// Keyframe requests now go to the bridge's encoder, and no longer count against the endpoint.
	v.kfPending.Store(0)
	v.RequestKeyframe()
	require.Equal(t, 2, m.keyframes)
	require.Zero(t, v.kfPending.Load())

	r.close()
	require.True(t, m.closed)
}

// Until it is needed, an unanswered keyframe request is only remembered.
func TestVideoRepairWaitsForEndpoint(t *testing.T) {
	r, m := newTestRepair()
	v := &videoPort{log: logger.GetLogger(), repair: r}
	v.RequestKeyframe()
	require.NotZero(t, v.kfPending.Load())
	first := v.kfPending.Load()
	v.RequestKeyframe()
	require.Equal(t, first, v.kfPending.Load(), "the wait counts from the first unanswered request")
	require.Zero(t, m.keyframes)
	require.False(t, r.active())
}

func TestH264PassthroughSuccessor(t *testing.T) {
	p := newH264Passthrough(nil)
	next := p.successor()
	h := rtp.Header{SSRC: 7, SequenceNumber: 10, Timestamp: 100}
	out := next.process(&h, []byte{0x41, 0x9a}, nil)
	require.Equal(t, uint16(10), out[0].SequenceNumber, "nothing forwarded yet: no renumbering")
}

func TestNeedsRepair(t *testing.T) {
	h323 := &VideoConfig{PeerDirection: psdp.DirectionSendRecv}
	require.True(t, needsRepair(h323), "no RTCP keyframe feedback: keyframes only through signaling")
	webex := &VideoConfig{PeerDirection: psdp.DirectionSendRecv, Feedback: VideoFeedback{FIR: true, PLI: true}}
	require.False(t, needsRepair(webex))
	recvOnly := &VideoConfig{PeerDirection: psdp.DirectionRecvOnly}
	require.False(t, needsRepair(recvOnly), "the endpoint sends no video")
}

// The re-encoded video runs at the configured composite frame rate, not the endpoint's 30 fps.
func TestRepairMixerConfigKeepsFPS(t *testing.T) {
	conf := repairMixerConfig(logger.GetLogger(), videomix.Config{Width: 1280, Height: 720, FPS: 15, OnLayout: func() {}})
	require.Equal(t, 15, conf.FPS)
	require.Nil(t, conf.OnLayout)
}
