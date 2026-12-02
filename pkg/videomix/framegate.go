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

package videomix

import "time"

// frameGate decides which composed frames an encoder gets.
//
// It passes a frame only when the picture may have changed: within gateSettle of a change in
// the view (a new frame from a shown input, a new overlay, a new layout), when a keyframe is
// wanted, or after gateKeepalive without one, so the endpoint never sees the video stop. A
// still screen share is then encoded at about 1 fps, not at the compositor's rate.
//
// It also keeps the encoder at its frame rate: a token bucket filled at the frame rate, holding
// at most gateBurst frames. A live compositor that falls behind catches up by producing the
// frames it missed in a burst; the bucket thins the burst instead of encoding all of it.
//
// It is used from one streaming thread and needs no lock.
type frameGate struct {
	fps       float64
	tokens    float64
	last      time.Time
	lastGen   uint64
	changedAt time.Time
	lastPass  time.Time

	passed  uint64 // frames encoded
	skipped uint64 // frames dropped: nothing changed
	dropped uint64 // frames dropped: over the frame rate (behind)
}

const (
	gateBurst = 2
	// gateSettle is how long after a change frames still pass: the change reaches the
	// compositor's output within a frame or two.
	gateSettle = 150 * time.Millisecond
	// gateKeepalive is the longest the encoder goes without a frame.
	gateKeepalive = time.Second
)

func newFrameGate(fps int) *frameGate {
	if fps <= 0 {
		fps = 15
	}
	return &frameGate{fps: float64(fps), tokens: gateBurst}
}

// pass reports whether a frame arriving at now goes on to the encoder. gen is the view's change
// counter; keyframe is whether a keyframe is wanted.
func (g *frameGate) pass(now time.Time, gen uint64, keyframe bool) bool {
	if !g.last.IsZero() {
		g.tokens = min(gateBurst, g.tokens+now.Sub(g.last).Seconds()*g.fps)
	}
	g.last = now
	if gen != g.lastGen {
		g.lastGen, g.changedAt = gen, now
	}
	wanted := keyframe || g.lastPass.IsZero() ||
		(!g.changedAt.IsZero() && now.Sub(g.changedAt) < gateSettle) ||
		now.Sub(g.lastPass) >= gateKeepalive
	if !wanted {
		g.skipped++
		return false
	}
	if g.tokens < 1 {
		g.dropped++
		return false
	}
	g.tokens--
	g.lastPass = now
	g.passed++
	return true
}
