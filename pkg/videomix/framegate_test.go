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

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// compositor feeds the gate the compositor's output for d at 15 fps; changed says whether the
// view changed before the frame at t. It returns the frames passed.
func compositor(g *frameGate, t0 time.Time, d time.Duration, changed func(t time.Duration) bool, kf func(t time.Duration) bool) int {
	var gen uint64
	passed := 0
	for t := time.Duration(0); t < d; t += time.Second / 15 {
		if changed(t) {
			gen++
		}
		if g.pass(t0.Add(t), gen, kf != nil && kf(t)) {
			passed++
		}
	}
	return passed
}

func never(time.Duration) bool { return false }

func TestFrameGateKeepsOnTimeFrames(t *testing.T) {
	g := newFrameGate(15)
	t0 := time.Unix(1000, 0)
	for i := range 30 {
		// 15 fps with up to 10ms of jitter, every frame new.
		jitter := time.Duration(i%3-1) * 10 * time.Millisecond
		require.True(t, g.pass(t0.Add(time.Duration(i)*time.Second/15+jitter), uint64(i+1), false), "frame %d", i)
	}
	require.Zero(t, g.dropped)
	require.Zero(t, g.skipped)
}

// A compositor catching up emits the frames it missed back to back: only the frame rate goes on.
func TestFrameGateThinsBursts(t *testing.T) {
	g := newFrameGate(15)
	t0 := time.Unix(1000, 0)
	passed := 0
	// 74 frames a second for 2 seconds, as measured on a saturated host.
	for i := range 148 {
		if g.pass(t0.Add(time.Duration(i)*time.Second/74), uint64(i+1), false) {
			passed++
		}
	}
	require.LessOrEqual(t, passed, 2*15+gateBurst, "at most the frame rate")
	require.GreaterOrEqual(t, passed, 2*15-1, "but the picture keeps moving")
}

// A still screen share: nothing changes, so only the keepalive is encoded.
func TestFrameGateStillPicture(t *testing.T) {
	g := newFrameGate(15)
	passed := compositor(g, time.Unix(1000, 0), 10*time.Second, never, nil)
	require.InDelta(t, 10, passed, 1, "about one frame a second")
}

// A text-mode share at 7 fps is encoded at about 7 fps (each change and the frame after it).
func TestFrameGateFollowsInputRate(t *testing.T) {
	g := newFrameGate(15)
	every := func(n time.Duration) func(time.Duration) bool {
		var next time.Duration
		return func(t time.Duration) bool {
			if t >= next {
				next += time.Second / n
				return true
			}
			return false
		}
	}
	passed := compositor(g, time.Unix(1000, 0), 10*time.Second, every(1), nil)
	require.LessOrEqual(t, passed, 10*3+1, "1 fps in: a few frames per change, not 15 a second")
	g = newFrameGate(15)
	passed = compositor(g, time.Unix(1000, 0), 10*time.Second, every(30), nil)
	require.InDelta(t, 150, passed, 2, "a moving picture runs at the frame rate")
}

// A keyframe request is answered by the next frame, even on a still picture.
func TestFrameGateKeyframe(t *testing.T) {
	g := newFrameGate(15)
	t0 := time.Unix(1000, 0)
	require.True(t, g.pass(t0, 0, false))
	require.False(t, g.pass(t0.Add(200*time.Millisecond), 0, false), "still: skipped")
	require.True(t, g.pass(t0.Add(266*time.Millisecond), 0, true), "keyframe wanted: passed")
	require.False(t, g.pass(t0.Add(333*time.Millisecond), 0, false))
	require.True(t, g.pass(t0.Add(400*time.Millisecond), 1, false), "changed: passed")
	require.True(t, g.pass(t0.Add(466*time.Millisecond), 1, false), "and the frame after it")
}
