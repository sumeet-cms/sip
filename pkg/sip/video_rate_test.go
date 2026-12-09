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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/rtp"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/sip/pkg/videomix"
)

func tierName(i int) string { return videoTiers[i].Name }

func TestVideoTiers(t *testing.T) {
	conf := func(plid string, maxFS int) *VideoConfig {
		return &VideoConfig{Params: H264Params{ProfileLevelID: plid, MaxFS: maxFS}}
	}
	assert.Equal(t, "1080p", tierName(topTier(conf("640028", 0), "")), "level 4.0")
	assert.Equal(t, "720p", tierName(topTier(conf("640028", 0), VideoResolution720p)), "our max_resolution")
	assert.Equal(t, "1080p", tierName(topTier(conf("428016", 8160), "")), "Cisco: level 2.2 raised by max-fs")
	assert.Equal(t, "720p", tierName(topTier(conf("42e01f", 0), "")), "level 3.1")
	assert.Equal(t, "432p", tierName(topTier(conf("428016", 0), "")), "level 2.2")
	assert.Equal(t, "360p", tierName(topTier(conf("42e01f", 900), "")), "640x360 declared as 900 macroblocks")
	assert.Equal(t, "180p", tierName(topTier(conf("42800d", 0), "")), "CIF")

	assert.Equal(t, "1080p", tierName(tierFor(tier1080p, 0)), "unknown bitrate: the top")
	assert.Equal(t, "1080p", tierName(tierFor(tier1080p, 4096)))
	assert.Equal(t, "720p", tierName(tierFor(tier1080p, 2048)))
	assert.Equal(t, "432p", tierName(tierFor(tier1080p, 700)))
	assert.Equal(t, "360p", tierName(tierFor(tier1080p, 300)))
	assert.Equal(t, "180p", tierName(tierFor(tier1080p, 200)))
	assert.Equal(t, "720p", tierName(tierFor(tier720p, 9000)), "never above the top")

	assert.Equal(t, 8160, videoTiers[tier1080p].macroblocks())
	assert.Equal(t, 3600, videoTiers[tier720p].macroblocks())
}

// fakeClock is a settable clock.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }
func newFakeClock() *fakeClock               { return &fakeClock{t: time.Unix(1000, 0)} }
func lossReports(c *rateController, n int, f float64, clk *fakeClock, every time.Duration) {
	for range n {
		clk.advance(every)
		c.OnLoss(f)
	}
}

func TestRateControllerLossStepsDownAndBack(t *testing.T) {
	clk := newFakeClock()
	c := newRateController(logger.NewTestLogger(t), 4096, tier1080p, clk.now)
	var updates []rateUpdate
	c.OnUpdate(func(u rateUpdate) { updates = append(updates, u) })
	require.Equal(t, rateUpdate{Kbps: 4096, Tier: tier1080p}, updates[0], "called at once with the start")

	// 20% loss: the bitrate falls by 10% per report; below 2500 kbps for 4 s, the picture drops.
	lossReports(c, 3, 0.20, clk, time.Second)
	assert.Equal(t, tier1080p, c.Current().Tier, "the bitrate goes first")
	lossReports(c, 8, 0.20, clk, time.Second)
	cur := c.Current()
	assert.Less(t, cur.Kbps, 2500)
	assert.Greater(t, cur.Tier, tier1080p, "then the resolution")
	assert.True(t, updates[len(updates)-1].Tier == cur.Tier)

	// Moderate loss holds the bitrate.
	held := c.Current().Kbps
	lossReports(c, 5, 0.05, clk, time.Second)
	assert.Equal(t, held, c.Current().Kbps)

	// Clean: no increase for 10 s after the last loss, then 8% per report, and the tiers come back
	// one at a time, each after 15 s above the next one's minimum.
	lossReports(c, 9, 0, clk, time.Second)
	assert.Equal(t, held, c.Current().Kbps, "waits before probing")
	lossReports(c, 120, 0, clk, time.Second)
	cur = c.Current()
	assert.Equal(t, 4096, cur.Kbps, "back to our cap, never above")
	assert.Equal(t, tier1080p, cur.Tier, "back to 1080p")

	// Never below the floor.
	lossReports(c, 100, 0.9, clk, time.Second)
	assert.Equal(t, rateMinKbps, c.Current().Kbps)
	assert.Equal(t, tierLast, c.Current().Tier)
}

func TestRateControllerLimits(t *testing.T) {
	clk := newFakeClock()
	c := newRateController(logger.NewTestLogger(t), 4096, tier1080p, clk.now)
	var last rateUpdate
	c.OnUpdate(func(u rateUpdate) { last = u })

	// An explicit limit is no guess: bitrate and tier follow at once.
	c.SetLimit("tmmbr", 800)
	assert.Equal(t, rateUpdate{Kbps: 800, Tier: 2, TierChanged: true}, last, "432p at 800 kbps")

	// A higher limit from another source does not raise it; the lowest holds.
	c.SetLimit("h245", 3000)
	assert.Equal(t, 800, c.Current().Kbps)

	// Cleared: the target probes back up, from where it is.
	c.SetLimit("tmmbr", 0)
	assert.Equal(t, 800, c.Current().Kbps, "no jump")
	lossReports(c, 60, 0, clk, time.Second)
	assert.Equal(t, 3000, c.Current().Kbps, "up to the remaining limit")
	assert.Equal(t, tier1080p, c.Current().Tier)

	// A peer limit below 1080p's minimum lowers the tier at once.
	c.SetLimit("sdp", 1500)
	assert.Equal(t, rateUpdate{Kbps: 1500, Tier: tier720p, TierChanged: true}, last)
}

func TestRateControllerTopTier(t *testing.T) {
	clk := newFakeClock()
	c := newRateController(nil, 4096, tier720p, clk.now)
	assert.Equal(t, tier720p, c.Current().Tier, "an endpoint that decodes 720p never gets more")
	lossReports(c, 60, 0, clk, time.Second)
	assert.Equal(t, tier720p, c.Current().Tier)
}

// A camera whose stream the endpoint cannot decode (High to a Constrained Baseline endpoint) is
// not forwarded: it is shown transcoded, through its solo view.
func TestForwarderUndecodableProfile(t *testing.T) {
	comp := &fakeComposite{}
	vo := newRoomVideoOut(logger.NewTestLogger(t), &fakeVideoOut{}, livekit.VideoQuality_HIGH, comp.start)
	vo.fw.decodes = H264ProfileBaseline
	defer vo.close()

	alice := camera("TR_alice")
	vo.addTrack(alice, "alice")
	_, pending := vo.fw.Current()
	require.Equal(t, "TR_alice", pending, "forwarded at first")

	highSPS := []byte{0x67, 0x64, 0x00, 0x28, 0xac}
	require.NoError(t, vo.fw.WriteRTP("TR_alice", vpkt(1, 0, highSPS)))
	require.Eventually(t, func() bool {
		return comp.isRunning(videomix.View{Solo: "TR_alice"})
	}, 2*time.Second, 5*time.Millisecond, "shown transcoded")
	_, pending = vo.fw.Current()
	assert.Equal(t, soloSourceID("TR_alice"), pending)
	assert.NoError(t, vo.fw.WriteRTP("TR_alice", vpkt(2, 0, testKeyframe)), "its packets are dropped")

	// A Baseline stream to the same endpoint is forwarded.
	vo2 := newRoomVideoOut(logger.NewTestLogger(t), &fakeVideoOut{}, livekit.VideoQuality_HIGH, comp.start)
	vo2.fw.decodes = H264ProfileHigh
	defer vo2.close()
	vo2.addTrack(camera("TR_bob"), "bob")
	require.NoError(t, vo2.fw.WriteRTP("TR_bob", vpkt(1, 0, []byte{0x67, 0x42, 0xe0, 0x1f, 0xaa})))
	cur, _ := vo2.fw.Current()
	assert.Equal(t, "TR_bob", cur, "a High endpoint takes Constrained Baseline")
}

func TestRoomVideoOutSetTier(t *testing.T) {
	vo := newRoomVideoOut(logger.NewTestLogger(t), &fakeVideoOut{}, livekit.VideoQuality_HIGH, nil)
	defer vo.close()
	alice := camera("TR_alice")
	vo.addTrack(alice, "alice")
	require.True(t, alice.isSubscribed())
	vo.setTier(3) // 360p
	assert.Equal(t, livekit.VideoQuality_MEDIUM, alice.qualityNow(), "the camera on screen gets the new layer at once")
}

func (p *fakeVideoPub) qualityNow() livekit.VideoQuality {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.quality
}

// fakeTierOutput is one size of a tiered composite.
type fakeTierOutput struct {
	videomix.Output
	tier     int
	onPacket func(*rtp.Packet)
	released atomic.Bool
}

func (o *fakeTierOutput) RequestKeyframe() {}

// A tier change starts the grid at the new size, switches to it at its first keyframe with the
// endpoint's stream continuous, then releases the old size.
func TestTieredCompositeSwitch(t *testing.T) {
	var (
		mu   sync.Mutex
		outs []*fakeTierOutput
	)
	old := subscribeTier
	subscribeTier = func(_ logger.Logger, _ VideoPort, _ videoPublisher, _ *VideoOptions, _ videomix.View, tier int, onPacket func(*rtp.Packet)) (videomix.Output, func() bool, func(), error) {
		o := &fakeTierOutput{tier: tier, onPacket: onPacket}
		mu.Lock()
		outs = append(outs, o)
		mu.Unlock()
		return o, func() bool { return true }, func() { o.released.Store(true) }, nil
	}
	defer func() { subscribeTier = old }()

	sink := &fakeVideoOut{}
	tiers := &tierFanout{}
	tc, err := startTieredComposite(logger.NewTestLogger(t), nil, nil, nil, videomix.View{}, sink, tiers)
	require.NoError(t, err)
	defer tc.close()
	require.Len(t, outs, 1)
	outs[0].onPacket(vpkt(100, 9000, testKeyframe))
	outs[0].onPacket(vpkt(101, 12000, []byte{0x41, 0x9a}))

	tiers.set(tier720p)
	require.Eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(outs) == 2 }, time.Second, time.Millisecond)
	mu.Lock()
	next := outs[1]
	mu.Unlock()
	assert.Equal(t, tier720p, next.tier)

	next.onPacket(vpkt(5000, 777000, []byte{0x41, 0x9a})) // not a keyframe: dropped
	outs[0].onPacket(vpkt(102, 15000, []byte{0x41, 0x9a}))
	assert.False(t, outs[0].released.Load(), "the old size plays until the new one's keyframe")
	next.onPacket(vpkt(5001, 780000, testKeyframe))
	assert.True(t, outs[0].released.Load(), "released once switched")

	pkts := sink.packets()
	require.Len(t, pkts, 4)
	for i := 1; i < len(pkts); i++ {
		assert.Equal(t, pkts[i-1].h.SequenceNumber+1, pkts[i].h.SequenceNumber, "one continuous stream")
	}

	tc.close()
	assert.True(t, next.released.Load())
}
