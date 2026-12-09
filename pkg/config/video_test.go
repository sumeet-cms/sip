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

package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVideoConfigDefaults(t *testing.T) {
	var v VideoConfig
	require.NoError(t, v.applyDefaults())
	require.Equal(t, []string{VideoCodecH264High, VideoCodecH264Main, VideoCodecH264Baseline}, v.Codecs)
	require.Equal(t, VideoResolution1080p, v.MaxResolution)
	require.True(t, v.AdaptationEnabled())
	require.Equal(t, 2, v.Composite.Max1080pOutputs)

	off := false
	v = VideoConfig{Codecs: []string{" H264-Baseline "}, MaxResolution: "720P", Adaptation: &off}
	require.NoError(t, v.applyDefaults())
	require.Equal(t, []string{VideoCodecH264Baseline}, v.Codecs)
	require.Equal(t, VideoResolution720p, v.MaxResolution)
	require.False(t, v.AdaptationEnabled())

	v = VideoConfig{Codecs: []string{"h264-high", "H264-SVC"}}
	require.NoError(t, v.applyDefaults())
	require.Equal(t, []string{VideoCodecH264High, VideoCodecH264SVC}, v.Codecs)

	for _, bad := range []VideoConfig{
		{Codecs: []string{"h265"}},
		{Codecs: []string{"vp8"}},
		{Codecs: []string{"h264-high", "h264-high"}},
		{MaxResolution: "4k"},
	} {
		require.Error(t, bad.applyDefaults(), "%+v", bad)
	}
	err := (&VideoConfig{Codecs: []string{"h265"}}).applyDefaults()
	require.ErrorContains(t, err, "not yet supported")
}
