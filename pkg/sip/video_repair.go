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
	"math/rand/v2"
	"sync"
	"time"

	"github.com/pion/rtp"

	"github.com/livekit/protocol/logger"
	"github.com/livekit/sip/pkg/videomix"
)

// repairAfter is how long an endpoint may take to answer a keyframe request before its video is
// re-encoded. Endpoints that honour requests answer within about 2s (Webex: 1-2s).
const repairAfter = 4 * time.Second

// repairInputID is the one input of a call's repair mixer.
const repairInputID = "endpoint"

// videoRepair stands by to re-encode a SIP/H.323 endpoint's video, for an endpoint that ignores
// keyframe requests (a Poly Studio over H.323 sends one IDR at call start and none after, whatever
// H.245 fast updates or RTCP PLIs it gets). Room subscribers can only start, or recover after a
// loss, at a keyframe: without one, a late subscriber (the room's video hub, a browser joining)
// gets nothing and a browser that loses the stream freezes for the rest of the call.
//
// Until it is needed, the repair only decodes the endpoint's stream (from the call's first
// packet, so the decoder keeps every reference picture) and the endpoint's packets go to the
// room as they are. Once a keyframe request goes unanswered for repairAfter, the call's video
// is re-encoded for the rest of the call, and the bridge's own encoder answers keyframe requests.
type videoRepair struct {
	log   logger.Logger
	mixer videomix.Mixer
	in    videomix.Input
	spec  videomix.OutputSpec
	ssrc  uint32

	mu     sync.Mutex
	out    videomix.Output // set once active
	closed bool
}

// newVideoRepair starts decoding an endpoint's video, or returns nil when the binary cannot
// transcode (built without GStreamer) or the pipeline cannot be made.
func newVideoRepair(log logger.Logger, mconf videomix.Config, bitrateKbps int) *videoRepair {
	if !videomix.Available() {
		return nil
	}
	m, err := videomix.New(repairMixerConfig(log, mconf))
	if err != nil {
		log.Debugw("cannot prepare video repair", "error", err)
		return nil
	}
	in, err := m.AddInput(repairInputID, videomix.InputInfo{Owner: repairInputID, Kind: videomix.InputCamera, Codec: videomix.CodecH264})
	if err != nil {
		m.Close()
		log.Debugw("cannot prepare video repair", "error", err)
		return nil
	}
	return &videoRepair{
		log:   log,
		mixer: m,
		in:    in,
		spec:  videomix.OutputSpec{Width: mconf.Width, Height: mconf.Height, BitrateKbps: bitrateKbps, PacketizationMode: 1},
		ssrc:  rand.Uint32(),
	}
}

// repairMixerConfig is the mixer configuration of a call's repair. The re-encoded video runs at
// the configured composite frame rate (video.composite.fps), like the grid: re-encoding at the
// endpoint's own 30 fps doubles the encoder's work for little gain.
func repairMixerConfig(log logger.Logger, mconf videomix.Config) videomix.Config {
	mconf.Log = log
	mconf.OnLayout = nil
	return mconf
}

// decode feeds one packet of the endpoint's stream, as forwarded to the room.
func (r *videoRepair) decode(p *rtp.Packet) {
	_ = r.in.WriteRTP(p)
}

func (r *videoRepair) active() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.out != nil
}

// activate starts re-encoding; onPacket gets the encoded packets, with the repair's own SSRC.
// It reports whether this call activated it.
func (r *videoRepair) activate(onPacket func(*rtp.Packet)) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.out != nil {
		return false
	}
	out, err := r.mixer.AddOutput(r.spec, videomix.View{Solo: repairInputID}, func(p *rtp.Packet) {
		p.SSRC = r.ssrc
		onPacket(p)
	})
	if err != nil {
		r.log.Warnw("cannot re-encode SIP video", err)
		return false
	}
	r.out = out
	return true
}

// requestKeyframe asks the repair's encoder for a keyframe, if it is active.
func (r *videoRepair) requestKeyframe() bool {
	r.mu.Lock()
	out := r.out
	r.mu.Unlock()
	if out == nil {
		return false
	}
	out.RequestKeyframe()
	return true
}

func (r *videoRepair) close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	out := r.out
	r.mu.Unlock()
	if out != nil {
		out.Close()
	}
	r.mixer.Close()
}
