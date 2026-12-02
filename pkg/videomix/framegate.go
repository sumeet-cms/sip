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

// frameGate keeps an encoder at its frame rate. A live compositor that falls behind (the CPU is
// short) catches up by producing every frame it missed in a burst; encoding all of them takes
// more CPU still, and the pipeline never recovers. The gate is a token bucket filled at the frame
// rate, holding at most gateBurst frames: frames on time pass even with scheduling jitter, and a
// burst is thinned to the frame rate, so the encoder skips frames instead of falling behind.
//
// It is used from one streaming thread and needs no lock.
type frameGate struct {
	fps     float64
	tokens  float64
	last    time.Time
	dropped uint64
}

const gateBurst = 2

func newFrameGate(fps int) *frameGate {
	if fps <= 0 {
		fps = 15
	}
	return &frameGate{fps: float64(fps), tokens: gateBurst}
}

// pass reports whether a frame arriving at now goes on to the encoder.
func (g *frameGate) pass(now time.Time) bool {
	if !g.last.IsZero() {
		g.tokens = min(gateBurst, g.tokens+now.Sub(g.last).Seconds()*g.fps)
	}
	g.last = now
	if g.tokens < 1 {
		g.dropped++
		return false
	}
	g.tokens--
	return true
}
