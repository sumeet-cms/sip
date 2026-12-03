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
	"fmt"
	"sync"
	"time"

	"github.com/pion/rtcp"

	mrtcp "github.com/livekit/media-sdk/rtcp"
	"github.com/livekit/protocol/logger"
)

// feedbackEvery is how often a call logs what its SIP endpoint reported about the video we send.
const feedbackEvery = 30 * time.Second

// videoFeedback sums up the endpoint's RTCP about our video (loss, jitter, keyframe requests),
// so a corrupted or frozen picture on the endpoint can be traced to loss on the way to it.
type videoFeedback struct {
	mu       sync.Mutex
	since    time.Time
	reports  int
	maxLost  uint8  // worst fraction lost in a report (/256)
	baseLost uint32 // cumulative packets lost when the window started
	haveBase bool
	jitter   uint32 // worst interarrival jitter (RTP units, 90kHz)
	pli, fir int
}

func (f *videoFeedback) keyframeRequested(method mrtcp.KeyframeMethod) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if method == mrtcp.KeyframeFIR {
		f.fir++
	} else {
		f.pli++
	}
}

// report records one reception report and logs the summary every feedbackEvery.
func (f *videoFeedback) report(log logger.Logger, r rtcp.ReceptionReport, limitKbps int) {
	now := time.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.since.IsZero() {
		f.since = now
	}
	if !f.haveBase {
		// The first report's losses happened before we were counting: they show in lostTotal.
		f.baseLost, f.haveBase = r.TotalLost, true
	}
	f.reports++
	f.maxLost = max(f.maxLost, r.FractionLost)
	f.jitter = max(f.jitter, r.Jitter)
	if now.Sub(f.since) < feedbackEvery {
		return
	}
	lost := int64(r.TotalLost) - int64(f.baseLost)
	log.Infow("SIP endpoint video feedback",
		"maxLossPct", fmt.Sprintf("%.1f", float64(f.maxLost)*100/256),
		"lostTotal", r.TotalLost,
		"lostInWindow", lost,
		"jitterMs", f.jitter/90,
		"pli", f.pli, "fir", f.fir,
		"limitKbps", limitKbps,
		"reports", f.reports)
	f.since, f.reports, f.maxLost, f.jitter, f.pli, f.fir = now, 0, 0, 0, 0, 0
	f.baseLost = r.TotalLost
}
