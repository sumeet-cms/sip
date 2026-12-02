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
