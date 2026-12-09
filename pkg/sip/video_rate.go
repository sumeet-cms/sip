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
	"time"

	"github.com/livekit/protocol/logger"
)

// Rate controller tuning. The loss thresholds and the 8% increase follow the loss-based part of
// Google Congestion Control (draft-ietf-rmcat-gcc §6).
const (
	rateMinKbps      = 256
	rateHighLoss     = 0.10 // above: decrease by half the loss
	rateLowLoss      = 0.02 // below: increase, once probing is allowed
	rateIncrease     = 1.08
	rateProbeAfter   = 10 * time.Second // after a decrease (or the start of loss), before probing up
	rateTierDownHold = 4 * time.Second  // target below the tier's minimum this long: smaller picture
	rateTierUpHold   = 15 * time.Second // target above the next tier's minimum (+15%) this long: larger
	rateTierUpMargin = 1.15
)

// rateUpdate is a change of what is sent to an endpoint.
type rateUpdate struct {
	Kbps        int  // target bitrate
	Tier        int  // index in videoTiers
	TierChanged bool // Tier differs from the previous update's
}

// rateController adapts the video sent to one endpoint to its network: the bitrate first, from
// packet loss in its receiver reports, then the resolution tier once the bitrate stays below (or
// above) what a tier needs. Explicit limits (b=TIAS/AS, TMMBR, REMB, H.245 maxBitRate and flow
// control) cap the bitrate at once, and a cap below the tier's minimum lowers the tier at once.
type rateController struct {
	log logger.Logger
	now func() time.Time

	mu       sync.Mutex
	maxKbps  int            // our own cap (video.max_bitrate_kbps)
	limits   map[string]int // explicit limits by source, kbps
	top      int            // largest tier the endpoint takes
	tier     int
	target   float64 // kbps
	lastDown time.Time
	lowSince time.Time // target below the current tier's minimum since
	upSince  time.Time // target above the next tier's minimum since
	onUpdate func(rateUpdate)
	sent     rateUpdate
}

// newRateController starts at maxKbps (lowered by limits as they come) and the largest tier it carries.
func newRateController(log logger.Logger, maxKbps, top int, now func() time.Time) *rateController {
	if now == nil {
		now = time.Now
	}
	c := &rateController{
		log:     log,
		now:     now,
		maxKbps: maxKbps,
		limits:  make(map[string]int),
		top:     top,
		target:  float64(maxKbps),
	}
	c.tier = tierFor(top, maxKbps)
	c.sent = rateUpdate{Kbps: maxKbps, Tier: c.tier}
	return c
}

// OnUpdate sets the callback for changes; it is called at once with the current state.
func (c *rateController) OnUpdate(fn func(rateUpdate)) {
	c.mu.Lock()
	c.onUpdate = fn
	cur := c.sent
	c.mu.Unlock()
	if fn != nil {
		fn(cur)
	}
}

// Current returns the target bitrate and tier.
func (c *rateController) Current() rateUpdate {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sent
}

// ceilingLocked is the most the target may be: our cap and every explicit limit.
func (c *rateController) ceilingLocked() int {
	ceil := c.maxKbps
	for _, l := range c.limits {
		if l > 0 && l < ceil {
			ceil = l
		}
	}
	return max(ceil, rateMinKbps)
}

// SetLimit sets (kbps > 0) or clears (0) an explicit limit from source ("sdp", "tmmbr", "remb",
// "h245").
func (c *rateController) SetLimit(source string, kbps int) {
	c.mu.Lock()
	if kbps > 0 {
		c.limits[source] = kbps
	} else {
		delete(c.limits, source)
	}
	ceil := c.ceilingLocked()
	if c.target > float64(ceil) {
		c.target = float64(ceil)
	}
	now := c.now()
	// An explicit limit is no guess: a tier it cannot carry goes at once.
	if t := tierFor(c.top, ceil); t > c.tier {
		c.tier = t
		c.lowSince = time.Time{}
	}
	c.upSince = time.Time{}
	c.evaluateLocked(now)
	c.emitLocked("limit " + source)
}

// OnLoss takes the fraction of our packets lost (0..1) from one of the endpoint's receiver reports.
func (c *rateController) OnLoss(fraction float64) {
	c.mu.Lock()
	now := c.now()
	switch {
	case fraction > rateHighLoss:
		c.target *= 1 - 0.5*fraction
		c.lastDown = now
	case fraction >= rateLowLoss:
		c.lastDown = now // hold, and wait before probing again
	default:
		if c.lastDown.IsZero() || now.Sub(c.lastDown) >= rateProbeAfter {
			c.target *= rateIncrease
		}
	}
	c.target = min(max(c.target, rateMinKbps), float64(c.ceilingLocked()))
	c.evaluateLocked(now)
	c.emitLocked("loss")
}

// evaluateLocked moves the tier when the target has stayed out of its range long enough.
// REQUIRES: c.mu held.
func (c *rateController) evaluateLocked(now time.Time) {
	target := int(c.target)
	if c.tier < tierLast && target < videoTiers[c.tier].MinKbps {
		if c.lowSince.IsZero() {
			c.lowSince = now
		}
		if now.Sub(c.lowSince) >= rateTierDownHold {
			c.tier = tierFor(c.top, target)
			c.lowSince = time.Time{}
		}
	} else {
		c.lowSince = time.Time{}
	}
	if c.tier > c.top && float64(target) >= float64(videoTiers[c.tier-1].MinKbps)*rateTierUpMargin {
		if c.upSince.IsZero() {
			c.upSince = now
		}
		if now.Sub(c.upSince) >= rateTierUpHold {
			c.tier--
			c.upSince = time.Time{}
		}
	} else {
		c.upSince = time.Time{}
	}
}

// emitLocked reports a change: a new tier, or a bitrate that moved by 5% or more.
// It unlocks c.mu.
func (c *rateController) emitLocked(reason string) {
	u := rateUpdate{Kbps: int(c.target), Tier: c.tier}
	prev := c.sent
	changed := u.Tier != prev.Tier || abs(u.Kbps-prev.Kbps)*20 >= prev.Kbps
	if !changed {
		c.mu.Unlock()
		return
	}
	u.TierChanged = u.Tier != prev.Tier
	c.sent = u
	fn := c.onUpdate
	c.mu.Unlock()
	if u.TierChanged && c.log != nil {
		c.log.Infow("SIP endpoint video tier changed", "tier", videoTiers[u.Tier].Name, "was", videoTiers[prev.Tier].Name, "kbps", u.Kbps, "reason", reason)
	}
	if fn != nil {
		fn(u)
	}
}

func abs(v int) int {
	if v < 0 {
		return -v
	}
	return v
}
