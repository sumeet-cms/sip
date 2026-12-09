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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/logger"
	"github.com/livekit/sip/pkg/h323/h245"
)

func tcsWithVideo(bitrate int) *h245.TerminalCapabilitySet {
	return &h245.TerminalCapabilitySet{Video: []h245.H264{{Profiles: h245.H264ProfileBaseline, Level: 78, MaxBitRate: bitrate}}}
}

// A Poly sends a provisional capability set at 64 kbit/s, then its real one and a flow control
// command: what we send follows the latest, within our own cap.
func TestSendBitRateFollowsLatestCaps(t *testing.T) {
	s := newH245Session(logger.GetLogger(), false)
	s.local = &localMedia{Video: &LocalVideo{Send: h245.H264{MaxBitRate: 2048000}}}
	s.remoteTCS = tcsWithVideo(64000)
	s.video.ourSent = h245.H264{MaxBitRate: 64000} // our channel opened on the provisional set
	require.Equal(t, 64000, s.sendBitRateLocked())

	s.remoteTCS = tcsWithVideo(2112000)
	require.Equal(t, 2048000, s.sendBitRateLocked(), "our cap")

	s.video.flowLimit = 1500000
	require.Equal(t, 1500000, s.sendBitRateLocked(), "flow control lowers it")

	s.video.flowLimit = 2048000
	s.remoteTCS = tcsWithVideo(0)
	require.Equal(t, 2048000, s.sendBitRateLocked(), "no remote limit: our cap and flow control")
}

// The remote's capability set may list H.264 several times (a Poly lists Baseline and High with
// their own levels): our channel uses our most preferred profile it receives, with that
// capability's level and limits.
func TestOpenVideoPicksPreferredProfile(t *testing.T) {
	s := newH245Session(logger.GetLogger(), false)
	s.local = &localMedia{Video: &LocalVideo{
		Send:   h245.H264{Profiles: h245.H264ProfileBaseline | h245.H264ProfileMain | h245.H264ProfileHigh, Level: 85, MaxBitRate: 4096000},
		Prefer: []int{h245.H264ProfileHigh, h245.H264ProfileMain, h245.H264ProfileBaseline},
	}}
	s.remoteTCS = &h245.TerminalCapabilitySet{Video: []h245.H264{
		{Profiles: h245.H264ProfileBaseline, Level: 85, MaxBitRate: 4096000},
		{Profiles: h245.H264ProfileHigh, Level: 71, MaxFS: 3600, MaxBitRate: 2048000},
	}}
	peer, bit, ok := s.pickRemoteH264Locked()
	require.True(t, ok)
	require.Equal(t, h245.H264ProfileHigh, bit)
	require.Equal(t, 71, peer.Level)

	s.openVideoLocked(videoChannel, 1)
	require.Equal(t, h245.H264ProfileHigh, s.video.ourSent.Profiles, "one profile, our preferred")
	require.Equal(t, 71, s.video.ourSent.Level, "lowered to the High capability's level")
	require.Equal(t, 3600, s.video.ourSent.MaxFS)
	require.Equal(t, "64001f", s.video.ourSent.ProfileLevelID())

	// In mode 0 we keep to Baseline when the remote receives it.
	s.openVideoLocked(videoChannel+1, 0)
	require.Equal(t, h245.H264ProfileBaseline, s.video.ourSent.Profiles)

	// Baseline only configured: the High capability is passed over.
	s.local.Video.Prefer = []int{h245.H264ProfileBaseline}
	s.local.Video.Send.Profiles = h245.H264ProfileBaseline
	_, bit, _ = s.pickRemoteH264Locked()
	require.Equal(t, h245.H264ProfileBaseline, bit)
}

// Flow control after video started reaches the call's video: it used to be read only once.
func TestFlowControlAfterVideoStarted(t *testing.T) {
	s := newH245Session(logger.GetLogger(), false)
	s.local = &localMedia{Video: &LocalVideo{Send: h245.H264{MaxBitRate: 2048000}}}
	s.remoteTCS = tcsWithVideo(2112000)
	s.video.ourChannel = videoChannel
	got := make(chan int, 4)
	fn := func(bps int) { got <- bps }
	s.onBitRate.Store(&fn)

	s.onFlowControl(videoChannel, &h245.FlowControl{MaxBitRate: 768000})
	require.Equal(t, 768000, <-got)

	s.onFlowControl(videoChannel, &h245.FlowControl{MaxBitRate: 768000})
	select {
	case r := <-got:
		t.Fatalf("unchanged rate reported again: %d", r)
	default:
	}

	s.onFlowControl(videoChannel+5, &h245.FlowControl{MaxBitRate: 64000})
	select {
	case r := <-got:
		t.Fatalf("another channel's flow control reported: %d", r)
	default:
	}
}
