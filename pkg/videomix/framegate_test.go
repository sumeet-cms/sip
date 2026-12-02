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

func TestFrameGateKeepsOnTimeFrames(t *testing.T) {
	g := newFrameGate(15)
	t0 := time.Unix(1000, 0)
	for i := range 30 {
		// 15 fps with up to 10ms of jitter.
		jitter := time.Duration(i%3-1) * 10 * time.Millisecond
		require.True(t, g.pass(t0.Add(time.Duration(i)*time.Second/15+jitter)), "frame %d", i)
	}
	require.Zero(t, g.dropped)
}

// A compositor catching up emits the frames it missed back to back: only the frame rate goes on.
func TestFrameGateThinsBursts(t *testing.T) {
	g := newFrameGate(15)
	t0 := time.Unix(1000, 0)
	passed := 0
	// 74 frames a second for 2 seconds, as measured on a saturated host.
	for i := range 148 {
		if g.pass(t0.Add(time.Duration(i) * time.Second / 74)) {
			passed++
		}
	}
	require.LessOrEqual(t, passed, 2*15+gateBurst, "at most the frame rate")
	require.GreaterOrEqual(t, passed, 2*15-1, "but the picture keeps moving")
}
