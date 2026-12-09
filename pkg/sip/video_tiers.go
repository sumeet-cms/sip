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
	"sync/atomic"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/sip/pkg/videomix"
)

// videoTier is a step of the resolution ladder video sent to an endpoint follows: the most it can
// decode (max-fs, level, our max_resolution) and the bitrate its network carries decide the tier.
type videoTier struct {
	Name          string
	Width, Height int
	// MinKbps is the least bitrate the tier is used at: below it the next tier down looks better.
	MinKbps int
	// Quality is the LiveKit simulcast layer that fits the tier, for forwarded video.
	Quality livekit.VideoQuality
}

// macroblocks is the frame size in 16x16 macroblocks, as max-fs counts it.
func (t videoTier) macroblocks() int {
	return ((t.Width + 15) / 16) * ((t.Height + 15) / 16)
}

// videoTiers, largest first. LiveKit's layers are roughly 720p (or the publisher's size), 360p and 180p.
var videoTiers = []videoTier{
	{Name: "1080p", Width: 1920, Height: 1080, MinKbps: 2500, Quality: livekit.VideoQuality_HIGH},
	{Name: "720p", Width: 1280, Height: 720, MinKbps: 1000, Quality: livekit.VideoQuality_HIGH},
	{Name: "432p", Width: 768, Height: 432, MinKbps: 600, Quality: livekit.VideoQuality_MEDIUM},
	{Name: "360p", Width: 640, Height: 360, MinKbps: 300, Quality: livekit.VideoQuality_MEDIUM},
	{Name: "180p", Width: 320, Height: 180, MinKbps: 0, Quality: livekit.VideoQuality_LOW},
}

const (
	tier1080p = 0
	tier720p  = 1
	tierLast  = 4
)

// endpointMaxFS is the largest frame, in macroblocks, the endpoint declared it decodes: its max-fs,
// else the limit of its level.
func endpointMaxFS(conf *VideoConfig) int {
	if fs := conf.Params.MaxFS; fs > 0 {
		return fs
	}
	return h264LevelMaxFS[conf.Params.Level()]
}

// topTier is the largest tier an endpoint can be sent: within what it decodes and our max_resolution.
// A 640x360 frame needs 920 macroblocks but endpoints declaring 900 (a common 640x360 rounding) take it.
func topTier(conf *VideoConfig, maxRes VideoResolution) int {
	fs := endpointMaxFS(conf)
	first := tier1080p
	if maxRes == VideoResolution720p {
		first = tier720p
	}
	for i := first; i < tierLast; i++ {
		need := videoTiers[i].macroblocks()
		if i == tierLast-1 {
			need = 900
		}
		if fs >= need {
			return i
		}
	}
	return tierLast
}

// tierFor is the tier to use at kbps, no larger than top. Zero kbps means unknown: top.
func tierFor(top, kbps int) int {
	if kbps <= 0 {
		return top
	}
	for i := top; i < tierLast; i++ {
		if kbps >= videoTiers[i].MinKbps {
			return i
		}
	}
	return tierLast
}

// startKbps is the bitrate a call starts sending at: our cap, lowered to the peer's b=TIAS/AS or
// H.245 maxBitRate.
func startKbps(conf *VideoConfig, maxKbps int) int {
	kbps := maxKbps
	if conf.PeerBitrate > 0 {
		kbps = min(kbps, int(conf.PeerBitrate/1000))
	}
	return kbps
}

// encoderProfile is the H.264 profile the grid encodes for an endpoint: the one it negotiated.
func encoderProfile(conf *VideoConfig) string {
	switch conf.Params.ProfileClass() {
	case H264ProfileHigh:
		return videomix.ProfileHigh
	case H264ProfileMain:
		return videomix.ProfileMain
	}
	return videomix.ProfileConstrainedBaseline
}

// specForTier is the grid output for an endpoint at a tier.
func specForTier(conf *VideoConfig, tier, kbps int) videomix.OutputSpec {
	t := videoTiers[tier]
	return videomix.OutputSpec{
		Width:             t.Width,
		Height:            t.Height,
		BitrateKbps:       kbps,
		PacketizationMode: conf.Params.PacketizationMode,
		Profile:           encoderProfile(conf),
	}
}

// hd1080Outputs counts this node's 1080p grid outputs, for video.composite.max_1080p_outputs.
var hd1080Outputs atomic.Int64

// acquire1080p takes one of the node's 1080p grid slots. It returns false when they are all taken
// (max < 0 means none).
func acquire1080p(max int) bool {
	if max < 0 {
		return false
	}
	for {
		n := hd1080Outputs.Load()
		if n >= int64(max) {
			return false
		}
		if hd1080Outputs.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func release1080p() { hd1080Outputs.Add(-1) }
