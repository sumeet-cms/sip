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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pion/rtp"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/livekit/sip/pkg/videomix"
)

// defaultSpeakerDwell is the minimum time between active-speaker switches, so short interjections
// do not make the picture flap.
const defaultSpeakerDwell = 2 * time.Second

// compositeLinger is how long a composed picture stays subscribed after the forwarder switched
// away from it, so cameras turned off and on, a share stopped and restarted, or speakers taking
// turns do not restart it each time.
const compositeLinger = 30 * time.Second

// compositeReadyMax is how long a composed picture that was just started may take to show the
// room's cameras before it is shown anyway. Until then the endpoint keeps its current picture.
const compositeReadyMax = 2 * time.Second

// compositeRetryBackoff is how long to wait before starting a composed picture again after the
// n-th failure in a row.
func compositeRetryBackoff(n int) time.Duration {
	switch {
	case n <= 1:
		return time.Second
	case n == 2:
		return 2 * time.Second
	default:
		return 5 * time.Second
	}
}

// Forwarder sources of composed pictures, next to room track SIDs (which never start with NUL).
const (
	// compositeSourceID is the room without this call's own video: only the share while
	// someone shares, else the cameras that are on, else black.
	compositeSourceID = "\x00composite"
	soloSourcePrefix  = "\x00solo:"
)

// soloSourceID is the forwarder source of one room camera, transcoded.
func soloSourceID(sid string) string { return soloSourcePrefix + sid }

// targetOfSource is the selector target a forwarder source shows: the inverse of sourceForLocked.
func targetOfSource(src string) string {
	if sid, ok := strings.CutPrefix(src, soloSourcePrefix); ok {
		return sid
	}
	return src
}

func isComposedSource(id string) bool { return strings.HasPrefix(id, "\x00") }

// composedView is the view a composed source shows. The starter fills in the call's identity
// to leave out of a view that is not solo.
func composedView(id string) videomix.View {
	if sid, ok := strings.CutPrefix(id, soloSourcePrefix); ok {
		return videomix.View{Solo: sid}
	}
	return videomix.View{}
}

// remoteVideoPub is the part of *lksdk.RemoteTrackPublication the video selector uses.
type remoteVideoPub interface {
	SID() string
	MimeType() string
	Source() livekit.TrackSource
	IsMuted() bool
	SetSubscribed(bool) error
	SetVideoQuality(livekit.VideoQuality) error
}

// compositeStarter subscribes to a composed picture of the room. A view that is not solo leaves
// out this call's own video. Packets go to onPacket until stop is called. ready, if not nil,
// reports whether the picture shows the room's cameras yet (a new one starts black).
type compositeStarter func(view videomix.View, onPacket func(*rtp.Packet)) (requestKeyframe func(), ready func() bool, stop func(), err error)

// composedSub is a running subscription to a composed picture.
type composedSub struct {
	kf     func()
	stop   func()
	linger *time.Timer
}

type roomVideoTrack struct {
	pub         remoteVideoPub
	identity    string
	source      livekit.TrackSource
	forwardable bool // an H.264 camera, sent without transcoding
	composable  bool // a camera the room compositor can decode (H.264, VP8, VP9)
	muted       bool
	subscribed  bool
	pli         func() // asks the publisher for a keyframe; set once subscribed
}

// roomVideoOut chooses what the SIP endpoint sees and feeds it to the forwarder.
//
// It follows the active speaker among cameras that are on. Cameras published in H.264 are
// forwarded without transcoding; at most the current and the incoming one are subscribed.
// When composition is available, a VP8 or VP9 camera is shown transcoded (a solo view of the
// room compositor), and the room's composed picture is shown while someone shares their
// screen (it then shows only the share) and when no camera is on (black).
type roomVideoOut struct {
	log     logger.Logger
	fw      *videoForwarder
	quality livekit.VideoQuality
	// tier is the resolution tier of forwarded cameras (index in videoTiers), or -1 for quality alone.
	tier   int
	dwell  time.Duration
	linger time.Duration
	now    func() time.Time

	mu       sync.Mutex
	tracks   map[string]*roomVideoTrack // by track SID
	order    []string                   // track SIDs in publish order
	speakers []string                   // participant identities, most recent speaker first
	target   string                     // camera track SID, or compositeSourceID, we want on screen
	switched time.Time                  // last time target changed
	timer    *time.Timer
	closed   bool
	done     chan struct{} // closed by close
	// post holds calls into the forwarder and the SDK, queued under mu and run by unlock.
	// They call back into roomVideoOut, so they must not run while mu is held.
	post []func()

	// gridWhenGroup shows the composed picture while 3 or more people are in the room (this call
	// and at least 2 in people): layout auto. In a 1:1 call the other side's camera is forwarded.
	gridWhenGroup bool
	people        map[string]bool // identities of remote SIP/H.323 endpoints and WebRTC users

	// Composed pictures, used only when startComposite is set, by forwarder source ID.
	// compMu serializes starting and stopping them; comps is guarded by mu.
	startComposite compositeStarter
	compMu         sync.Mutex
	comps          map[string]*composedSub
	// A composed picture that failed to start is tried again after a back-off: compFails failures
	// in a row, no new attempt before compRetryAt, and retryTimer re-runs the selection then.
	compFails   int
	compRetryAt time.Time
	retryTimer  *time.Timer
	readyMax    time.Duration
}

// unlock releases mu, then runs the calls queued while it was held.
func (v *roomVideoOut) unlock() {
	post := v.post
	v.post = nil
	v.mu.Unlock()
	for _, fn := range post {
		fn()
	}
}

// later queues fn to run once mu is released.
// REQUIRES: v.mu held.
func (v *roomVideoOut) later(fn func()) {
	v.post = append(v.post, fn)
}

// newRoomVideoOut creates the selector. composite may be nil when composition is unavailable:
// only H.264 cameras are then shown, screen shares are not, and the last picture stays when
// no camera is on.
func newRoomVideoOut(log logger.Logger, out videoRTPWriter, quality livekit.VideoQuality, composite compositeStarter) *roomVideoOut {
	v := &roomVideoOut{
		log:            log.WithComponent("video-out"),
		quality:        quality,
		tier:           -1,
		dwell:          defaultSpeakerDwell,
		linger:         compositeLinger,
		now:            time.Now,
		tracks:         make(map[string]*roomVideoTrack),
		people:         make(map[string]bool),
		comps:          make(map[string]*composedSub),
		startComposite: composite,
		readyMax:       compositeReadyMax,
		done:           make(chan struct{}),
	}
	v.fw = newVideoForwarder(out, v.requestKeyframe, v.onSwitched)
	v.fw.log = v.log
	v.fw.onUndecodable = v.markUndecodable
	return v
}

// isForwardable reports whether a room track can be sent to SIP without transcoding.
func isForwardable(pub remoteVideoPub) bool {
	return pub.Source() == livekit.TrackSource_CAMERA && strings.EqualFold(pub.MimeType(), "video/h264")
}

// addTrack registers a published room video track: cameras and screen shares.
func (v *roomVideoOut) addTrack(pub remoteVideoPub, identity string) {
	src := pub.Source()
	if src != livekit.TrackSource_CAMERA && src != livekit.TrackSource_SCREEN_SHARE {
		return
	}
	fwd := isForwardable(pub)
	_, kind, composable := composableCodec(lksdk.TrackKindVideo, src, pub.MimeType())
	composable = composable && kind == videomix.InputCamera
	if !fwd {
		v.log.Debugw("room video track is only shown transcoded",
			"trackID", pub.SID(), "participant", identity, "mime", pub.MimeType(), "source", src.String())
	}
	v.mu.Lock()
	defer v.unlock()
	sid := pub.SID()
	if v.closed || v.tracks[sid] != nil {
		return
	}
	v.tracks[sid] = &roomVideoTrack{pub: pub, identity: identity, source: src, forwardable: fwd, composable: composable, muted: pub.IsMuted()}
	v.order = append(v.order, sid)
	v.selectLocked()
}

// markUndecodable records that a camera's stream needs a decoder the endpoint lacks (a High
// profile stream to a Constrained Baseline endpoint): it is shown transcoded from now on.
func (v *roomVideoOut) markUndecodable(sid string) {
	v.mu.Lock()
	defer v.unlock()
	t := v.tracks[sid]
	if v.closed || t == nil || !t.forwardable {
		return
	}
	t.forwardable = false
	if v.target == sid {
		// Re-select: the target now shows through its solo view (or another camera without
		// composition).
		v.target = ""
	}
	v.selectLocked()
}

// setMuted records a track's publisher turning it off or on.
func (v *roomVideoOut) setMuted(sid string, muted bool) {
	v.mu.Lock()
	defer v.unlock()
	t := v.tracks[sid]
	if v.closed || t == nil || t.muted == muted {
		return
	}
	t.muted = muted
	v.log.Debugw("room video muted", "trackID", sid, "participant", t.identity, "muted", muted)
	v.selectLocked()
}

// removeTrack forgets an unpublished track.
func (v *roomVideoOut) removeTrack(sid string) {
	v.mu.Lock()
	defer v.unlock()
	v.removeLocked(sid)
}

// groupLocked reports whether 3 or more people are in the room: this call and 2 others.
// REQUIRES: v.mu held.
func (v *roomVideoOut) groupLocked() bool { return len(v.people) >= 2 }

// participantJoined records a participant in the room. Those that count are people: SIP/H.323
// endpoints and WebRTC users, not agents, egress or ingress.
func (v *roomVideoOut) participantJoined(identity string, counts bool) {
	if !counts {
		return
	}
	v.mu.Lock()
	defer v.unlock()
	if v.closed || v.people[identity] {
		return
	}
	v.people[identity] = true
	v.log.Infow("participant counted for the layout", "participant", identity, "people", len(v.people)+1)
	if v.gridWhenGroup && len(v.people) == 2 {
		v.log.Infow("3 or more people in the room: sending the grid", "participant", identity)
	}
	v.selectLocked()
}

// reconcilePeople corrects the people count from the room's participant list, for joins or leaves
// whose events were missed. present holds the identities of remote participants that count.
// It returns how many entries it corrected.
func (v *roomVideoOut) reconcilePeople(present map[string]bool) int {
	v.mu.Lock()
	if v.closed {
		v.unlock()
		return 0
	}
	var added, gone []string
	for id := range present {
		if !v.people[id] {
			added = append(added, id)
		}
	}
	for id := range v.people {
		if !present[id] {
			gone = append(gone, id)
		}
	}
	v.unlock()
	if len(added)+len(gone) == 0 {
		return 0
	}
	// Also seen when an event is still on its way (the SDK delivers them on goroutines); then the
	// event finds the count already right.
	v.log.Infow("correcting the layout count from the room", "joined", added, "left", gone)
	for _, id := range added {
		v.participantJoined(id, true)
	}
	for _, id := range gone {
		v.removeParticipant(id)
	}
	return len(added) + len(gone)
}

// removeParticipant forgets every track of a participant that left.
func (v *roomVideoOut) removeParticipant(identity string) {
	v.mu.Lock()
	defer v.unlock()
	if v.people[identity] {
		delete(v.people, identity)
		v.log.Infow("participant left the layout", "participant", identity, "people", len(v.people)+1)
		if v.gridWhenGroup && len(v.people) == 1 {
			v.log.Infow("1:1 call: forwarding video", "left", identity)
		}
	}
	for _, sid := range slices.Clone(v.order) {
		if t := v.tracks[sid]; t != nil && t.identity == identity {
			v.removeLocked(sid)
		}
	}
	v.speakers = slices.DeleteFunc(v.speakers, func(s string) bool { return s == identity })
	v.selectLocked() // the room may be down to 1:1, with or without tracks
}

func (v *roomVideoOut) removeLocked(sid string) {
	if v.tracks[sid] == nil {
		return
	}
	delete(v.tracks, sid)
	v.order = slices.DeleteFunc(v.order, func(s string) bool { return s == sid })
	v.selectLocked() // a removed target is no longer a live camera, so it is replaced
}

// activeSpeakers updates the speaker order from the room's active-speaker event.
func (v *roomVideoOut) activeSpeakers(identities []string) {
	if len(identities) == 0 {
		return // silence: keep showing the last speaker
	}
	v.mu.Lock()
	defer v.unlock()
	if v.closed {
		return
	}
	// Speakers first, in the room's order (loudest first), then the previous order.
	order := slices.Clone(identities)
	for _, s := range v.speakers {
		if !slices.Contains(order, s) {
			order = append(order, s)
		}
	}
	v.speakers = order
	v.selectLocked()
}

// liveCameraLocked reports whether sid is a camera that is on and can be shown: forwarded,
// or transcoded when composition is available.
func (v *roomVideoOut) liveCameraLocked(sid string) bool {
	t := v.tracks[sid]
	return t != nil && !t.muted && (t.forwardable || (t.composable && v.startComposite != nil))
}

// sourceForLocked is the forwarder source that shows target: the camera itself when it can be
// forwarded, else its solo view.
func (v *roomVideoOut) sourceForLocked(target string) string {
	if t := v.tracks[target]; t != nil && !t.forwardable {
		return soloSourceID(target)
	}
	return target
}

// selectLocked decides what the endpoint should see:
//   - while anyone shares their screen, the composed picture (it shows only the share);
//   - with gridWhenGroup (layout auto), while 3 or more people are in the room, the composed picture;
//   - else the camera of the most recent speaker that has one on;
//   - else the current camera if still on, or the first camera that is on;
//   - else the composed picture (black).
//
// H.264 cameras are forwarded, others transcoded. Without composition, only H.264 cameras are
// shown, shares are ignored, and the last picture stays when no camera is on.
// REQUIRES: v.mu held.
func (v *roomVideoOut) selectLocked() {
	if v.closed {
		return
	}
	canCompose := v.startComposite != nil
	want := ""
	if canCompose && (v.sharingLocked() || v.gridWhenGroup && v.groupLocked()) {
		want = compositeSourceID
	}
	if want == "" {
		for _, identity := range v.speakers {
			if sid := v.cameraOfLocked(identity); sid != "" {
				want = sid
				break
			}
		}
	}
	if want == "" && v.liveCameraLocked(v.target) {
		return // nobody with video on spoke; keep the current picture
	}
	if want == "" {
		for _, sid := range v.order {
			if v.liveCameraLocked(sid) {
				want = sid
				break
			}
		}
	}
	if want == "" {
		if !canCompose {
			if v.target != "" && v.tracks[v.target] == nil {
				// The shown track is gone and nothing replaces it.
				v.target = ""
				v.later(func() { v.fw.SetSource("") })
			}
			return
		}
		want = compositeSourceID
	}
	if want == v.target {
		return
	}
	now := v.now()
	// The dwell time only holds back a switch between two cameras that are both on.
	if want != compositeSourceID && v.liveCameraLocked(v.target) {
		if wait := v.dwell - now.Sub(v.switched); wait > 0 {
			// Too soon after the last switch: re-evaluate when the dwell time is over.
			if v.timer == nil {
				v.timer = time.AfterFunc(wait, func() {
					v.mu.Lock()
					defer v.unlock()
					v.timer = nil
					v.selectLocked()
				})
			}
			return
		}
	}
	v.switchLocked(want, now)
}

func (v *roomVideoOut) sharingLocked() bool {
	for _, sid := range v.order {
		if t := v.tracks[sid]; t.source == livekit.TrackSource_SCREEN_SHARE && !t.muted {
			return true
		}
	}
	return false
}

// cameraOfLocked returns the camera of a participant, if it is on and can be shown.
func (v *roomVideoOut) cameraOfLocked(identity string) string {
	for _, sid := range v.order {
		if t := v.tracks[sid]; t.identity == identity && v.liveCameraLocked(sid) {
			return sid
		}
	}
	return ""
}

// switchLocked subscribes to what shows target and points the forwarder at it.
// REQUIRES: v.mu held.
func (v *roomVideoOut) switchLocked(target string, now time.Time) {
	src := v.sourceForLocked(target)
	if isComposedSource(src) {
		if wait := v.compRetryAt.Sub(now); wait > 0 {
			// The last start failed: keep the current picture until the back-off is over.
			v.retryLaterLocked(wait)
			return
		}
	}
	v.log.Debugw("selecting SIP video", "target", target, "previous", v.target,
		"people", len(v.people)+1, "grid", v.gridWhenGroup && v.groupLocked(), "sharing", v.sharingLocked())
	v.target = target
	v.switched = now
	if isComposedSource(src) {
		identity := ""
		if t := v.tracks[target]; t != nil {
			identity = t.identity
		}
		v.later(func() { v.showComposite(target, src, identity) })
		return
	}
	t := v.tracks[target]
	if t == nil {
		return
	}
	subscribe := !t.subscribed
	t.subscribed = true
	pub, quality, tier, identity := t.pub, v.quality, v.tier, t.identity
	v.later(func() {
		if subscribe {
			if err := pub.SetSubscribed(true); err != nil {
				v.log.Warnw("cannot subscribe to room video, retrying", err, "trackID", target)
				v.subscribeFailed(target)
				return
			}
		}
		v.applyLayer(pub, quality, tier)
		v.log.Infow("switching SIP video", "trackID", target, "participant", identity)
		v.fw.SetSource(target)
	})
}

// videoDimensionsSetter is implemented by *lksdk.RemoteTrackPublication: it asks the SFU for the
// simulcast layer closest to a size, which tells 1080p and 720p layers apart (both are "high").
type videoDimensionsSetter interface {
	SetVideoDimensions(width, height uint32)
}

// applyLayer asks the SFU for the layer of a tier (or a quality, without one).
func (v *roomVideoOut) applyLayer(pub remoteVideoPub, quality livekit.VideoQuality, tier int) {
	if ds, ok := pub.(videoDimensionsSetter); ok && tier >= 0 {
		t := videoTiers[tier]
		ds.SetVideoDimensions(uint32(t.Width), uint32(t.Height))
	}
	if err := pub.SetVideoQuality(quality); err != nil {
		v.log.Debugw("cannot set video quality", "trackID", pub.SID(), "error", err)
	}
}

// setTier changes the resolution tier of forwarded cameras (the rate controller moved): the
// camera on screen gets the new layer at once, the next ones when switched to. The SFU sends a
// keyframe at a layer switch.
func (v *roomVideoOut) setTier(tier int) {
	v.mu.Lock()
	defer v.unlock()
	if v.closed || tier < 0 || tier >= len(videoTiers) {
		return
	}
	v.tier, v.quality = tier, videoTiers[tier].Quality
	t := v.tracks[v.target]
	if t == nil || !t.forwardable || !t.subscribed {
		return
	}
	pub, quality := t.pub, v.quality
	v.later(func() { v.applyLayer(pub, quality, tier) })
}

// showComposite starts the composed picture src if needed and points the forwarder at it, unless
// the selection moved on meanwhile. A failed start is retried after a back-off. A picture that was
// just started is shown once it has the room's cameras (at most readyMax later), so the endpoint
// keeps its current picture instead of a black grid.
func (v *roomVideoOut) showComposite(target, src, identity string) {
	ready, err := v.ensureComposite(src)
	if err != nil {
		v.compositeFailed(target, src, err)
		return
	}
	v.mu.Lock()
	v.compFails = 0
	v.compRetryAt = time.Time{}
	v.mu.Unlock()
	if cur, _ := v.fw.Current(); ready != nil && cur != "" {
		go func() {
			v.waitReady(ready)
			v.pointAt(target, src, identity)
		}()
		return
	}
	v.pointAt(target, src, identity)
}

// waitReady waits until ready reports true, readyMax passes, or the selector closes.
func (v *roomVideoOut) waitReady(ready func() bool) {
	deadline := time.Now().Add(v.readyMax)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		if time.Now().After(deadline) {
			v.log.Debugw("composed picture not ready in time, showing it anyway", "waited", v.readyMax)
			return
		}
		select {
		case <-v.done:
			return
		case <-tick.C:
		}
	}
}

// pointAt switches the forwarder to src if target is still what the endpoint should see.
func (v *roomVideoOut) pointAt(target, src, identity string) {
	v.mu.Lock()
	if v.closed || v.target != target {
		// The selection moved on while the picture started: stop it later unless it is needed.
		if !v.closed && v.sourceForLocked(v.target) != src {
			v.lingerLocked(src)
		}
		v.unlock()
		return
	}
	v.unlock()
	if identity != "" {
		v.log.Infow("switching SIP video", "trackID", target, "participant", identity, "transcoded", true)
	} else {
		v.log.Infow("switching SIP video to the composed picture")
	}
	v.fw.SetSource(src)
}

// compositeFailed records a failed start of src and schedules another selection after a back-off.
// The target goes back to what the forwarder shows, so that selection tries again.
func (v *roomVideoOut) compositeFailed(target, src string, err error) {
	v.mu.Lock()
	defer v.unlock()
	v.compFails++
	wait := compositeRetryBackoff(v.compFails)
	v.compRetryAt = v.now().Add(wait)
	v.log.Warnw("cannot send transcoded room video to SIP, retrying", err,
		"source", composedView(src).String(), "attempt", v.compFails, "retryIn", wait)
	if v.closed {
		return
	}
	if v.target == target {
		cur, _ := v.fw.Current()
		v.target = targetOfSource(cur)
	}
	v.retryLaterLocked(wait)
}

// subscribeFailed undoes the selection of a camera that could not be subscribed, so the
// selection runs again after a back-off instead of leaving the endpoint on the old picture.
func (v *roomVideoOut) subscribeFailed(target string) {
	v.mu.Lock()
	defer v.unlock()
	if t := v.tracks[target]; t != nil {
		t.subscribed = false
	}
	if v.closed || v.target != target {
		return
	}
	cur, _ := v.fw.Current()
	v.target = targetOfSource(cur)
	v.retryLaterLocked(time.Second)
}

// retryLaterLocked re-runs the selection after wait.
// REQUIRES: v.mu held.
func (v *roomVideoOut) retryLaterLocked(wait time.Duration) {
	if v.retryTimer != nil || v.closed {
		return
	}
	v.retryTimer = time.AfterFunc(wait, func() {
		v.mu.Lock()
		defer v.unlock()
		v.retryTimer = nil
		v.selectLocked()
	})
}

// ensureComposite starts a composed picture if it is not running, and cancels a pending stop.
// For a picture it just started, it returns how to tell when the picture shows the cameras.
func (v *roomVideoOut) ensureComposite(src string) (func() bool, error) {
	v.compMu.Lock()
	defer v.compMu.Unlock()
	v.mu.Lock()
	c, closed := v.comps[src], v.closed
	if c != nil && c.linger != nil {
		c.linger.Stop()
		c.linger = nil
	}
	v.mu.Unlock()
	if c != nil || closed {
		return nil, nil
	}
	kf, ready, stop, err := v.startComposite(composedView(src), func(p *rtp.Packet) {
		_ = v.fw.WriteRTP(src, p)
	})
	if err != nil {
		return nil, err
	}
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		stop()
		return nil, nil
	}
	v.comps[src] = &composedSub{kf: kf, stop: stop}
	v.mu.Unlock()
	return ready, nil
}

// lingerLocked stops a composed picture after the linger time, unless it is shown again.
// REQUIRES: v.mu held.
func (v *roomVideoOut) lingerLocked(src string) {
	c := v.comps[src]
	if c == nil || c.linger != nil {
		return
	}
	c.linger = time.AfterFunc(v.linger, func() { v.stopCompositeIfUnused(src) })
}

func (v *roomVideoOut) stopCompositeIfUnused(src string) {
	v.compMu.Lock()
	defer v.compMu.Unlock()
	v.mu.Lock()
	c := v.comps[src]
	if c == nil {
		v.mu.Unlock()
		return
	}
	c.linger = nil
	cur, pending := v.fw.Current()
	if v.sourceForLocked(v.target) == src || cur == src || pending == src {
		v.mu.Unlock()
		return
	}
	delete(v.comps, src)
	v.mu.Unlock()
	c.stop()
	v.log.Debugw("stopped transcoded room video", "source", composedView(src).String())
}

// onSwitched runs when the forwarder starts sending a new source: the previous one is no longer needed.
func (v *roomVideoOut) onSwitched(prev, cur string) {
	if prev == "" || prev == cur {
		return
	}
	v.mu.Lock()
	defer v.unlock()
	if isComposedSource(prev) {
		if v.sourceForLocked(v.target) != prev {
			v.lingerLocked(prev)
		}
		return
	}
	t := v.tracks[prev]
	if t == nil || !t.subscribed || prev == v.target {
		return
	}
	t.subscribed = false
	t.pli = nil
	pub := t.pub
	v.later(func() {
		if err := pub.SetSubscribed(false); err != nil {
			v.log.Debugw("cannot unsubscribe from room video", "trackID", prev, "error", err)
		}
	})
}

// trackSubscribed records how to ask a subscribed track for keyframes.
func (v *roomVideoOut) trackSubscribed(sid string, pli func()) {
	v.mu.Lock()
	t := v.tracks[sid]
	if t != nil {
		t.pli = pli
	}
	v.mu.Unlock()
	if t == nil {
		return
	}
	// The forwarder may already be waiting for this track's keyframe.
	if _, pending := v.fw.Current(); pending == sid {
		pli()
	}
}

func (v *roomVideoOut) requestKeyframe(sid string) {
	v.mu.Lock()
	var pli func()
	if isComposedSource(sid) {
		if c := v.comps[sid]; c != nil {
			pli = c.kf
		}
	} else if t := v.tracks[sid]; t != nil {
		pli = t.pli
	}
	v.mu.Unlock()
	if pli != nil {
		pli()
	}
}

func (v *roomVideoOut) close() {
	v.compMu.Lock()
	defer v.compMu.Unlock()
	v.mu.Lock()
	if !v.closed {
		close(v.done)
	}
	v.closed = true
	if v.timer != nil {
		v.timer.Stop()
		v.timer = nil
	}
	if v.retryTimer != nil {
		v.retryTimer.Stop()
		v.retryTimer = nil
	}
	v.fw.close()
	comps := v.comps
	v.comps = make(map[string]*composedSub)
	v.unlock()
	for _, c := range comps {
		if c.linger != nil {
			c.linger.Stop()
		}
		c.stop()
	}
}

// h264LevelMaxFS is the maximum frame size in macroblocks per H.264 level (ITU-T H.264 Table A-1).
var h264LevelMaxFS = map[byte]int{
	10: 99, 11: 396, 12: 396, 13: 396, 20: 396, 21: 792, 22: 1620,
	30: 1620, 31: 3600, 32: 5120, 40: 8192, 41: 8192, 42: 8704, 50: 22080, 51: 36864, 52: 36864,
}

// videoTierFor picks the tier of room video forwarded to a SIP endpoint from what it can receive:
// its max-fs (or level), our max_resolution and its bandwidth. It also returns the top tier.
func videoTierFor(conf *VideoConfig, opts *VideoOptions) (tier, top int) {
	var maxRes VideoResolution
	if opts != nil {
		maxRes = opts.MaxResolution
	}
	top = topTier(conf, maxRes)
	kbps := 0
	if conf.PeerBitrate > 0 {
		kbps = int(conf.PeerBitrate / 1000)
	}
	return tierFor(top, kbps), top
}

// videoQualityFor is the simulcast layer of videoTierFor.
func videoQualityFor(conf *VideoConfig, opts *VideoOptions) livekit.VideoQuality {
	tier, _ := videoTierFor(conf, opts)
	return videoTiers[tier].Quality
}
