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

	"github.com/pion/rtp"

	"github.com/livekit/protocol/logger"
)

const (
	// keyframeRetryInterval is how long the forwarder waits for a keyframe from a new source
	// before asking again.
	keyframeRetryInterval = time.Second
	// minFrameTicks is the smallest RTP timestamp step inserted at a source switch (one frame at 30 fps).
	minFrameTicks = h264ClockRate / 30
	// switchStallWarn is how long a switch may wait for the new source's keyframe before it is logged.
	switchStallWarn = 5 * time.Second
)

// videoRTPWriter is where forwarded video goes: the SIP leg (VideoPort implements it).
type videoRTPWriter interface {
	WriteRTP(h *rtp.Header, payload []byte) error
}

// videoForwarder sends one room video track at a time to a SIP endpoint, without transcoding.
//
// SIP endpoints receive a single video stream, so the forwarder switches between room tracks
// (normally following the active speaker). A switch takes effect at the new track's next keyframe:
// until then the old track keeps playing, so the endpoint never sees an undecodable picture.
// Sequence numbers and timestamps are rewritten so the endpoint sees one continuous stream.
type videoForwarder struct {
	out             videoRTPWriter
	requestKeyframe func(sourceID string)
	onSwitched      func(prev, cur string)
	now             func() time.Time
	log             logger.Logger // optional
	retryInterval   time.Duration

	mu      sync.Mutex
	closed  bool
	current string // source being forwarded
	pending string // source to switch to at its next keyframe
	// pendingAsked is when a keyframe was last requested for the pending source.
	pendingAsked time.Time
	// pendingSince is when the pending switch was asked for; pendingPkts counts the packets
	// that came from the pending source without completing the switch.
	pendingSince time.Time
	pendingPkts  uint64
	stallWarned  bool
	// watchdog asks for the pending source's keyframe again even when the source sends nothing:
	// the retry in WriteRTP only runs on a packet of that source.
	watchdog *time.Timer

	started   bool
	lastSeq   uint16
	lastTS    uint32
	lastWall  time.Time
	seqOffset uint16
	tsOffset  uint32

	forwarded uint64
	switches  uint64

	// decodes is the H.264 profile class the endpoint negotiated; empty accepts any stream.
	// A room source whose parameter sets need more is not forwarded: onUndecodable is called once
	// for it, and its packets are dropped.
	decodes       H264Profile
	onUndecodable func(sourceID string)
	undecodable   map[string]bool
}

// spsProfileClass returns the profile class of an SPS NAL unit (header byte included).
func spsProfileClass(sps []byte) (H264Profile, bool) {
	if len(sps) < 4 {
		return "", false
	}
	return H264Params{ProfileLevelID: fmt.Sprintf("%02x%02x%02x", sps[1], sps[2], sps[3])}.ProfileClass(), true
}

func newVideoForwarder(out videoRTPWriter, requestKeyframe func(sourceID string), onSwitched func(prev, cur string)) *videoForwarder {
	return &videoForwarder{
		out:             out,
		requestKeyframe: requestKeyframe,
		onSwitched:      onSwitched,
		now:             time.Now,
		retryInterval:   keyframeRetryInterval,
	}
}

// close stops the keyframe watchdog. The forwarder forwards nothing afterwards.
func (f *videoForwarder) close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	f.current, f.pending = "", ""
	if f.watchdog != nil {
		f.watchdog.Stop()
		f.watchdog = nil
	}
}

// armWatchdogLocked makes sure a pending switch is retried while it waits.
// REQUIRES: f.mu held.
func (f *videoForwarder) armWatchdogLocked() {
	if f.watchdog != nil || f.closed || f.pending == "" {
		return
	}
	f.watchdog = time.AfterFunc(f.retryInterval, f.checkPending)
}

// checkPending runs while a switch waits for the new source's keyframe: it asks again when the
// last request is old, and logs once when the switch takes long.
func (f *videoForwarder) checkPending() {
	f.mu.Lock()
	f.watchdog = nil
	id := f.pending
	if id == "" || f.closed {
		f.mu.Unlock()
		return
	}
	now := f.now()
	ask := now.Sub(f.pendingAsked) >= f.retryInterval
	if ask {
		f.pendingAsked = now
	}
	var warn []any
	if !f.stallWarned && now.Sub(f.pendingSince) >= switchStallWarn {
		f.stallWarned = true
		warn = []any{"pending", id, "current", f.current, "waited", now.Sub(f.pendingSince).Round(time.Millisecond), "packetsFromPending", f.pendingPkts}
	}
	f.armWatchdogLocked()
	f.mu.Unlock()
	if warn != nil && f.log != nil {
		f.log.Warnw("video switch still waiting for a keyframe", nil, warn...)
	}
	if ask {
		f.ask(id)
	}
}

// Current returns the source being forwarded and the one waiting for a keyframe.
func (f *videoForwarder) Current() (current, pending string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.current, f.pending
}

// SetSource selects the source to forward. The switch happens at that source's next keyframe,
// which is requested right away. Passing the current source cancels a pending switch.
// Passing "" stops forwarding.
func (f *videoForwarder) SetSource(id string) {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	if id == "" {
		prev := f.current
		f.current, f.pending = "", ""
		f.mu.Unlock()
		if prev != "" && f.onSwitched != nil {
			f.onSwitched(prev, "")
		}
		return
	}
	if id == f.current {
		f.pending = ""
		f.mu.Unlock()
		return
	}
	if id == f.pending {
		f.mu.Unlock()
		return
	}
	now := f.now()
	f.pending = id
	f.pendingAsked = now
	f.pendingSince = now
	f.pendingPkts = 0
	f.stallWarned = false
	f.armWatchdogLocked()
	f.mu.Unlock()
	f.ask(id)
}

// RequestKeyframe asks for a keyframe of the source in use (the SIP endpoint lost the picture).
func (f *videoForwarder) RequestKeyframe() {
	f.mu.Lock()
	id := f.pending
	if id == "" {
		id = f.current
	}
	f.mu.Unlock()
	if id != "" {
		f.ask(id)
	}
}

func (f *videoForwarder) ask(id string) {
	if f.requestKeyframe != nil {
		f.requestKeyframe(id)
	}
}

// isKeyframeStart reports whether an H.264 RTP packet starts a decodable picture:
// an IDR, or the parameter sets in front of one.
func isKeyframeStart(payload []byte) bool {
	info := inspectH264(payload)
	return info.idrStart || info.sps != nil
}

// WriteRTP offers one packet of a room track. Packets from sources other than the current one
// are dropped, except the keyframe that completes a pending switch.
func (f *videoForwarder) WriteRTP(sourceID string, p *rtp.Packet) error {
	if len(p.Payload) == 0 {
		return nil // padding-only probe from the SFU
	}
	f.mu.Lock()
	if f.decodes != "" && !isComposedSource(sourceID) {
		if f.undecodable[sourceID] {
			f.mu.Unlock()
			return nil
		}
		if info := inspectH264(p.Payload); info.sps != nil {
			if class, ok := spsProfileClass(info.sps); ok && !f.decodes.decodes(class) {
				if f.undecodable == nil {
					f.undecodable = make(map[string]bool)
				}
				f.undecodable[sourceID] = true
				cb := f.onUndecodable
				f.mu.Unlock()
				if f.log != nil {
					f.log.Infow("room video needs a decoder the SIP endpoint lacks, sending it transcoded",
						"source", sourceID, "streamProfile", class, "endpointProfile", f.decodes)
				}
				if cb != nil {
					cb(sourceID)
				}
				return nil
			}
		}
	}
	var (
		switched bool
		prev     string
		retry    bool
		now      = f.now()
	)
	switch sourceID {
	case f.pending:
		if !isKeyframeStart(p.Payload) {
			f.pendingPkts++
			if now.Sub(f.pendingAsked) >= f.retryInterval {
				f.pendingAsked = now
				retry = true
			}
			f.mu.Unlock()
			if retry {
				f.ask(sourceID)
			}
			return nil
		}
		prev = f.current
		f.current, f.pending = sourceID, ""
		if f.watchdog != nil {
			f.watchdog.Stop()
			f.watchdog = nil
		}
		f.rebase(p, now)
		f.switches++
		switched = true
	case f.current:
	default:
		f.mu.Unlock()
		return nil
	}

	h := p.Header
	h.SequenceNumber = p.SequenceNumber + f.seqOffset
	h.Timestamp = p.Timestamp + f.tsOffset
	// The SIP endpoint negotiated none of the SFU's header extensions; padding is already removed.
	h.Extension = false
	h.Extensions = nil
	h.ExtensionProfile = 0
	h.Padding = false
	h.PaddingSize = 0
	h.CSRC = nil

	f.started = true
	f.lastSeq = h.SequenceNumber
	if int32(h.Timestamp-f.lastTS) > 0 || f.forwarded == 0 {
		f.lastTS = h.Timestamp
		f.lastWall = now
	}
	f.forwarded++
	err := f.out.WriteRTP(&h, p.Payload)
	f.mu.Unlock()

	if switched && f.onSwitched != nil {
		f.onSwitched(prev, sourceID)
	}
	return err
}

// rebase computes offsets so the new source continues the outgoing sequence and timeline.
// REQUIRES: f.mu held.
func (f *videoForwarder) rebase(p *rtp.Packet, now time.Time) {
	if !f.started {
		f.seqOffset, f.tsOffset = 0, 0
		return
	}
	f.seqOffset = f.lastSeq + 1 - p.SequenceNumber
	ticks := uint32(now.Sub(f.lastWall).Seconds() * h264ClockRate)
	if ticks < minFrameTicks {
		ticks = minFrameTicks
	}
	f.tsOffset = f.lastTS + ticks - p.Timestamp
}
