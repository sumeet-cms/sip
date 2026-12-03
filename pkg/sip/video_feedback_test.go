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

	"github.com/pion/rtcp"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/logger"
)

func TestVideoPortBitrateLimit(t *testing.T) {
	v := &videoPort{log: logger.NewTestLogger(t)}
	var got []int
	v.setBitrateLimit("tmmbr", 1_000_000) // before anyone listens
	v.OnBitrateLimit(func(kbps int) { got = append(got, kbps) })
	require.Equal(t, []int{1000}, got, "a new listener gets the current limit at once")

	v.setBitrateLimit("tmmbr", 1_000_000)
	require.Equal(t, []int{1000}, got, "an unchanged limit is not repeated")

	v.setBitrateLimit("remb", 640_000)
	require.Equal(t, []int{1000, 640}, got)

	v.OnBitrateLimit(nil)
	v.setBitrateLimit("tmmbr", 2_000_000)
	require.Equal(t, []int{1000, 640}, got)
}

func TestVideoFeedbackLostInWindow(t *testing.T) {
	var f videoFeedback
	log := logger.NewTestLogger(t)
	f.report(log, rtcp.ReceptionReport{TotalLost: 0}, 0)
	f.report(log, rtcp.ReceptionReport{TotalLost: 3}, 0)
	f.report(log, rtcp.ReceptionReport{TotalLost: 7}, 0)
	require.Equal(t, uint32(0), f.baseLost, "the window counts from its first report")

	f.since = f.since.Add(-feedbackEvery) // the next report closes the window
	f.report(log, rtcp.ReceptionReport{TotalLost: 7}, 0)
	require.Equal(t, uint32(7), f.baseLost, "the next window counts from where this one ended")
	require.Zero(t, f.reports)
}
