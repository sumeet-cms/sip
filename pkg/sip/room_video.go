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
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/livekit/sip/pkg/config"
	"github.com/livekit/sip/pkg/videomix"
)

// h264TrackCodec is how the SIP endpoint's video is published: H.264 packetization mode 1,
// the format LiveKit and browsers negotiate. The endpoint's bitstream is forwarded as is;
// browsers decode Baseline, Main and High profiles alike.
var h264TrackCodec = webrtc.RTPCodecCapability{
	MimeType:    webrtc.MimeTypeH264,
	ClockRate:   h264ClockRate,
	SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=" + defaultProfileLevelID,
}

// NewVideoTrack publishes a SIP endpoint's video into the room, without transcoding: its camera
// (TrackSource_CAMERA) or its presentation (TrackSource_SCREEN_SHARE). onKeyframe is called when
// room subscribers ask for a keyframe (PLI or FIR from the SFU).
func (r *Room) NewVideoTrack(source livekit.TrackSource, onKeyframe func()) (VideoWriter, error) {
	track, err := lksdk.NewLocalTrack(h264TrackCodec, lksdk.WithRTCPHandler(func(p rtcp.Packet) {
		switch p.(type) {
		case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
			if onKeyframe != nil {
				onKeyframe()
			}
		}
	}))
	if err != nil {
		return nil, err
	}
	room := r.room.Load()
	if room == nil {
		return nil, errRoomClosed
	}
	p := room.LocalParticipant
	name := p.Identity() + " video"
	if source == livekit.TrackSource_SCREEN_SHARE {
		name = p.Identity() + " content"
	}
	pub, err := p.PublishTrack(track, &lksdk.TrackPublicationOptions{
		Name:   name,
		Source: source,
	})
	if err != nil {
		return nil, err
	}
	r.log.Infow("published SIP video track", "trackID", pub.SID(), "source", source.String())
	return &videoTrackWriter{log: r.log, track: track, lp: p, sid: pub.SID()}, nil
}

type videoTrackWriter struct {
	log   logger.Logger
	track *lksdk.LocalTrack
	lp    *lksdk.LocalParticipant
	sid   string
	once  sync.Once
}

func (w *videoTrackWriter) WriteRTP(p *rtp.Packet) error {
	return w.track.WriteRTP(p, nil)
}

func (w *videoTrackWriter) Close() error {
	var err error
	w.once.Do(func() {
		err = w.lp.UnpublishTrack(w.sid)
		if err != nil {
			w.log.Debugw("cannot unpublish SIP video track", "error", err)
		}
	})
	return err
}

// videoOptions returns the video options for a call, or nil if video is off.
// The "sip.video" feature flag overrides the static config either way.
func videoOptions(conf *config.Config, flags map[string]string) *VideoOptions {
	enabled := conf.Video.Enabled
	if v, ok := flags[videoFeatureFlag]; ok {
		if b, err := strconv.ParseBool(v); err == nil {
			enabled = b
		}
	}
	if !enabled {
		return nil
	}
	layout := VideoLayout(conf.Video.Layout)
	switch layout {
	case "":
		layout = VideoLayoutAuto
	case VideoLayoutSpeaker, VideoLayoutGrid, VideoLayoutAuto:
	default:
		layout = VideoLayoutSpeaker
	}
	c := conf.Video.Composite
	var codecs []H264Profile
	for _, name := range conf.Video.Codecs {
		codecs = append(codecs, H264Profile(name))
	}
	return &VideoOptions{
		MaxBitrateKbps:  conf.Video.MaxBitrateKbps,
		Layout:          layout,
		Codecs:          codecs,
		MaxResolution:   VideoResolution(conf.Video.MaxResolution),
		Adaptation:      conf.Video.AdaptationEnabled(),
		Max1080pOutputs: c.Max1080pOutputs,
		Mixer: videomix.Config{
			Width:    c.Width,
			Height:   c.Height,
			FPS:      c.FPS,
			HWAccel:  videomix.HWAccel(c.HWAccel),
			MaxTiles: c.MaxTiles,
		},
	}
}

// withContent turns on content sharing in o when the config enables it and the caller's account
// allows it (allowed). It returns o, which may be nil (audio only).
func withContent(o *VideoOptions, conf *config.Config, allowed bool) *VideoOptions {
	if o == nil || !allowed || !conf.Video.Content.Enabled {
		return o
	}
	c := &ContentOptions{MaxBitrateKbps: conf.Video.Content.MaxBitrateKbps}
	for _, t := range conf.Video.Content.Transports {
		switch t {
		case config.BFCPTransportUDP:
			c.UDP = true
		case config.BFCPTransportTCP:
			c.TCP = true
		}
	}
	if !c.UDP && !c.TCP {
		return o
	}
	o.Content = c
	return o
}

// videoPublisher is a room that can publish SIP video and send room video to SIP. *Room implements it.
type videoPublisher interface {
	NewVideoTrack(source livekit.TrackSource, onKeyframe func()) (VideoWriter, error)
	SetVideoOutput(out videoRTPWriter, s videoOutSettings) *roomVideoOut
	videoHubTarget() (videoHubTarget, bool)
	// localIdentity is the call's participant identity.
	localIdentity() string
}

var _ videoPublisher = (*Room)(nil)

func (r *Room) localIdentity() string {
	if room := r.room.Load(); room != nil {
		return room.LocalParticipant.Identity()
	}
	return ""
}

func (r *Room) videoHubTarget() (videoHubTarget, bool) {
	t := r.hubTarget.Load()
	if t == nil || t.WsURL == "" || t.Room == "" {
		return videoHubTarget{}, false
	}
	return *t, true
}

// callVideo connects a call's video to the room once: when media is connected at call setup,
// or later, when a re-INVITE adds video to a call that started audio-only.
type callVideo struct {
	ready     atomic.Bool // the call's audio is connected to the room
	connected atomic.Bool
	mu        sync.Mutex
	release   func()
	closed    bool // the call ended: video is never connected again
}

// connect is called when the call's media is connected to the room.
func (cv *callVideo) connect(log logger.Logger, media MediaPort, room RoomInterface, infoKeyframe func()) {
	cv.ready.Store(true)
	cv.try(log, media, room, infoKeyframe)
}

// renegotiated is called after a re-INVITE, which may have added video.
func (cv *callVideo) renegotiated(log logger.Logger, media MediaPort, room RoomInterface, infoKeyframe func()) {
	if cv.ready.Load() {
		cv.try(log, media, room, infoKeyframe)
	}
}

func (cv *callVideo) try(log logger.Logger, media MediaPort, room RoomInterface, infoKeyframe func()) {
	if media == nil || room == nil || media.Video() == nil {
		return
	}
	if cv.connected.CompareAndSwap(false, true) {
		release := connectVideo(log, media, room, infoKeyframe)
		cv.mu.Lock()
		if cv.closed {
			// The call ended while video was being connected.
			cv.mu.Unlock()
			if release != nil {
				release()
			}
			return
		}
		cv.release = release
		cv.mu.Unlock()
	}
}

// close releases what the call holds on the room's video (its composition hub, if any).
func (cv *callVideo) close() {
	cv.mu.Lock()
	release := cv.release
	cv.release = nil
	cv.closed = true
	cv.mu.Unlock()
	if release != nil {
		release()
	}
}

// connectVideo connects the call's video to the room in both directions, as negotiated:
// the SIP endpoint's camera is published into the room, and room video is sent to the endpoint,
// forwarded or composed depending on the layout. infoKeyframe sends SIP INFO keyframe requests to
// endpoints without RTCP feedback. It returns a release function, or nil. Video problems never
// fail the call.
func connectVideo(log logger.Logger, media MediaPort, room RoomInterface, infoKeyframe func()) func() {
	v := media.Video()
	if v == nil {
		return nil
	}
	pub, ok := room.(videoPublisher)
	if !ok {
		return nil
	}
	v.SetSignalingKeyframeRequest(infoKeyframe)
	conf := v.Config()
	if conf.PeerSends() {
		w, err := pub.NewVideoTrack(livekit.TrackSource_CAMERA, v.RequestKeyframe)
		if err != nil {
			log.Warnw("cannot publish SIP video", err)
		} else if old := v.WriteInboundVideoTo(w); old != nil {
			_ = old.Close()
		}
	}
	if !conf.PeerReceives() {
		return nil
	}
	opts := v.Options()
	mode1 := conf.Params.PacketizationMode == 1
	wantGrid := opts != nil && opts.Layout == VideoLayoutGrid || !mode1
	if wantGrid {
		if release, err := connectComposite(log, v, pub, opts); err == nil {
			return release
		} else if mode1 {
			log.Infow("composed video unavailable, forwarding the active speaker", "reason", err)
		} else {
			// Room video uses FU-A/STAP-A packets, which a mode 0 endpoint cannot receive.
			log.Infow("SIP endpoint only accepts H.264 packetization mode 0 and composed video is unavailable, not sending room video", "reason", err)
			return nil
		}
	}
	tier, _ := videoTierFor(conf, opts)
	if t, ok := v.Tier(); ok {
		tier = t // the rate controller's
	}
	var composite compositeStarter
	tiers := &tierFanout{}
	if videomix.Available() {
		// Screen shares, VP8/VP9 cameras and rooms with no camera on are sent transcoded.
		composite = func(view videomix.View, onPacket func(*rtp.Packet)) (func(), func() bool, func(), error) {
			// Every SIP/H.323 endpoint gets the same grid, itself included: endpoints with the
			// same output spec then share one compositor and one encoder. The picture follows the
			// call's tier as one continuous stream.
			tc, err := startTieredComposite(log, v, pub, opts, view, rtpWriterFunc(func(h *rtp.Header, payload []byte) error {
				onPacket(&rtp.Packet{Header: *h, Payload: payload})
				return nil
			}), tiers)
			if err != nil {
				return nil, nil, nil, err
			}
			return tc.fw.RequestKeyframe, tc.ready, tc.close, nil
		}
	}
	// With layout auto, the grid is sent while 3 or more people are in the room, and the other
	// side's camera forwarded in a 1:1 call.
	gridWhenGroup := opts != nil && opts.Layout == VideoLayoutAuto && composite != nil
	vo := pub.SetVideoOutput(v, videoOutSettings{
		Tier:          tier,
		Composite:     composite,
		GridWhenGroup: gridWhenGroup,
		Decodes:       conf.Params.ProfileClass(),
	})
	v.OnKeyframeRequest(vo.fw.RequestKeyframe)
	tiers.add(vo.setTier)
	v.OnTierChange(tiers.set)
	log.Infow("forwarding room video to SIP", "tier", videoTiers[tier].Name, "composite", composite != nil, "gridWhenGroup", gridWhenGroup)
	return func() { v.OnTierChange(nil) }
}

// connectComposite sends the room's composed video to the call, through the room's shared hub.
func connectComposite(log logger.Logger, v VideoPort, pub videoPublisher, opts *VideoOptions) (func(), error) {
	if !videomix.Available() {
		return nil, videomix.ErrUnavailable
	}
	view := videomix.View{} // the shared grid, see connectVideo
	tiers := &tierFanout{}
	tc, err := startTieredComposite(log, v, pub, opts, view, v, tiers)
	if err != nil {
		return nil, err
	}
	v.OnKeyframeRequest(tc.fw.RequestKeyframe)
	v.OnTierChange(tiers.set)
	return func() {
		v.OnTierChange(nil)
		v.OnKeyframeRequest(nil)
		tc.close()
	}, nil
}

// subscribeTier subscribes a tiered composite at one size; tests replace it.
var subscribeTier = subscribeCompositeAt

// rtpWriterFunc adapts a function to videoRTPWriter.
type rtpWriterFunc func(h *rtp.Header, payload []byte) error

func (f rtpWriterFunc) WriteRTP(h *rtp.Header, payload []byte) error { return f(h, payload) }

// tierFanout passes a call's tier changes to everything that sends it video: forwarded cameras
// and each composed picture.
type tierFanout struct {
	mu   sync.Mutex
	n    int
	subs map[int]func(int)
}

// add registers fn; the returned func removes it.
func (t *tierFanout) add(fn func(int)) func() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.subs == nil {
		t.subs = make(map[int]func(int))
	}
	t.n++
	id := t.n
	t.subs[id] = fn
	return func() {
		t.mu.Lock()
		delete(t.subs, id)
		t.mu.Unlock()
	}
}

func (t *tierFanout) set(tier int) {
	t.mu.Lock()
	fns := make([]func(int), 0, len(t.subs))
	for _, fn := range t.subs {
		fns = append(fns, fn)
	}
	t.mu.Unlock()
	for _, fn := range fns {
		fn(tier)
	}
}

// startTieredComposite subscribes the call to a composed view at its current tier, writing to out,
// and follows the call's tier changes from tiers until closed.
func startTieredComposite(log logger.Logger, v VideoPort, pub videoPublisher, opts *VideoOptions, view videomix.View, out videoRTPWriter, tiers *tierFanout) (*tieredComposite, error) {
	tc := &tieredComposite{log: log, v: v, pub: pub, opts: opts, view: view}
	tc.fw = newVideoForwarder(out, tc.requestKeyframe, tc.onSwitched)
	tc.fw.log = log
	if err := tc.start(-1); err != nil {
		return nil, err
	}
	tc.unsub = tiers.add(func(tier int) { go tc.switchTier(tier) })
	return tc, nil
}

// tieredComposite sends the shared grid to a call at the rate controller's tier. A tier change
// starts the grid at the new size and switches to it at its first keyframe, through a forwarder
// that keeps the endpoint's RTP stream continuous; the old size is released then.
type tieredComposite struct {
	log  logger.Logger
	v    VideoPort
	pub  videoPublisher
	opts *VideoOptions
	view videomix.View
	fw   *videoForwarder

	unsub func() // stops following the call's tier

	mu     sync.Mutex
	closed bool
	n      int // numbers the sources
	subs   map[string]*tierSub
	readyF func() bool // the view's: any size shows the same picture
}

// ready reports whether the composed picture shows the room's video yet.
func (tc *tieredComposite) ready() bool {
	tc.mu.Lock()
	f := tc.readyF
	tc.mu.Unlock()
	return f == nil || f()
}

type tierSub struct {
	tier    int
	out     videomix.Output
	release func()
}

func (tc *tieredComposite) sourceID(n int) string { return "\x00tier:" + strconv.Itoa(n) }

// start subscribes to the grid at a tier (-1: the call's current one) and points the forwarder at it.
func (tc *tieredComposite) start(tier int) error {
	tc.mu.Lock()
	if tc.closed {
		tc.mu.Unlock()
		return errRoomClosed
	}
	tc.n++
	src := tc.sourceID(tc.n)
	tc.mu.Unlock()
	out, ready, release, err := subscribeTier(tc.log, tc.v, tc.pub, tc.opts, tc.view, tier, func(p *rtp.Packet) {
		_ = tc.fw.WriteRTP(src, p)
	})
	if err != nil {
		return err
	}
	tc.mu.Lock()
	if tc.closed {
		tc.mu.Unlock()
		release()
		return errRoomClosed
	}
	if tc.subs == nil {
		tc.subs = make(map[string]*tierSub)
	}
	if tc.readyF == nil {
		tc.readyF = ready
	}
	tc.subs[src] = &tierSub{tier: tier, out: out, release: release}
	tc.mu.Unlock()
	tc.fw.SetSource(src)
	return nil
}

func (tc *tieredComposite) switchTier(tier int) {
	if err := tc.start(tier); err != nil {
		tc.log.Infow("cannot send the grid at the new tier, keeping the current one", "tier", videoTiers[tier].Name, "error", err)
	}
}

func (tc *tieredComposite) requestKeyframe(src string) {
	tc.mu.Lock()
	s := tc.subs[src]
	tc.mu.Unlock()
	if s != nil {
		s.out.RequestKeyframe()
	}
}

// onSwitched releases every other size once the forwarder shows cur.
func (tc *tieredComposite) onSwitched(_, cur string) {
	tc.mu.Lock()
	var old []*tierSub
	for id, s := range tc.subs {
		if id != cur {
			old = append(old, s)
			delete(tc.subs, id)
		}
	}
	tc.mu.Unlock()
	for _, s := range old {
		s.release()
	}
}

func (tc *tieredComposite) close() {
	if tc.unsub != nil {
		tc.unsub()
	}
	tc.mu.Lock()
	tc.closed = true
	subs := tc.subs
	tc.subs = nil
	tc.mu.Unlock()
	tc.fw.close()
	for _, s := range subs {
		s.release()
	}
}

// subscribeComposite subscribes the call to a composed picture of its room's shared hub,
// sized for the endpoint. ready reports whether the picture shows the room's video yet; release
// unsubscribes it.
func subscribeComposite(log logger.Logger, v VideoPort, pub videoPublisher, opts *VideoOptions, view videomix.View, onPacket func(*rtp.Packet)) (videomix.Output, func() bool, func(), error) {
	return subscribeCompositeAt(log, v, pub, opts, view, -1, onPacket)
}

// compositeSpecAt is the grid output for a call at a tier (-1: the rate controller's current
// tier, or without adaptation, the one its negotiation and bitrate allow).
func compositeSpecAt(v VideoPort, opts *VideoOptions, tier int) videomix.OutputSpec {
	conf := v.Config()
	if tier < 0 {
		t, ok := v.Tier()
		if !ok {
			spec, _, _ := compositeSpec(conf, opts)
			return spec
		}
		tier = t
	}
	// The encoder starts at our cap: the controller's target lowers it, and can raise it back.
	return specForTier(conf, tier, startKbps(conf, opts.bitrateKbps()))
}

// subscribeCompositeAt is subscribeComposite at a tier (-1: see compositeSpecAt).
func subscribeCompositeAt(log logger.Logger, v VideoPort, pub videoPublisher, opts *VideoOptions, view videomix.View, tier int, onPacket func(*rtp.Packet)) (videomix.Output, func() bool, func(), error) {
	if !videomix.Available() {
		return nil, nil, nil, videomix.ErrUnavailable
	}
	target, ok := pub.videoHubTarget()
	if !ok {
		return nil, nil, nil, errRoomClosed
	}
	var (
		mconf    videomix.Config
		max1080p int
	)
	if opts != nil {
		mconf = opts.Mixer
		max1080p = opts.Max1080pOutputs
	}
	hub, releaseHub, err := defaultVideoHubs.acquire(log, target, mconf)
	if err != nil {
		return nil, nil, nil, err
	}
	spec := compositeSpecAt(v, opts, tier)
	held1080p := false
	if spec.Width >= videoTiers[tier1080p].Width && hub.canvasFits(spec) {
		if held1080p = acquire1080p(max1080p); !held1080p {
			// The node runs as many 1080p encodes as it may: this endpoint gets the grid at 720p.
			log.Infow("1080p grid limit reached, sending 720p", "max1080pOutputs", max1080p)
			spec = specForTier(v.Config(), tier720p, spec.BitrateKbps)
		}
	}
	out, err := hub.addOutput(spec, view, onPacket)
	if err != nil {
		if held1080p {
			release1080p()
		}
		releaseHub()
		return nil, nil, nil, err
	}
	log.Infow("sending composed room video to SIP", "spec", out.Spec().String(), "view", view.String())
	// Stay under the bitrate the endpoint asks for: what it cannot take is lost on the way, and
	// each loss corrupts its picture until a keyframe. The handler is replaced by the call's next
	// composed subscription; a closed output ignores it.
	v.OnBitrateLimit(out.SetBitrateLimit)
	ready := func() bool { return hub.ready(view) }
	var once sync.Once
	return out, ready, func() {
		once.Do(func() {
			out.Close()
			if held1080p {
				release1080p()
			}
			releaseHub()
		})
	}, nil
}

// SetVideoOutput starts sending room video to the SIP endpoint through out, following the
// active speaker, as s says. It returns the selector: its forwarder's RequestKeyframe should be
// called when the SIP endpoint asks for a keyframe, and its setTier when the call's tier changes.
func (r *Room) SetVideoOutput(out videoRTPWriter, s videoOutSettings) *roomVideoOut {
	vo := newRoomVideoOut(r.log, out, videoTiers[s.Tier].Quality, s.Composite)
	vo.tier = s.Tier
	vo.fw.decodes = s.Decodes
	gridWhenGroup := s.GridWhenGroup
	vo.gridWhenGroup = gridWhenGroup
	if old := r.videoOut.Swap(vo); old != nil {
		old.close()
	}
	if gridWhenGroup {
		go r.reconcileLayoutLoop(vo)
	}
	// Participants already in the room; later ones arrive through participantJoin.
	if room := r.room.Load(); room != nil {
		for _, rp := range room.GetRemoteParticipants() {
			vo.participantJoined(rp.Identity(), countsForLayout(rp.Kind()))
		}
	}
	// Tracks published before this call; later ones arrive through subscribeTo.
	if room := r.room.Load(); room != nil && r.subscribe.Load() {
		for _, rp := range room.GetRemoteParticipants() {
			for _, pub := range rp.TrackPublications() {
				if rpub, ok := pub.(*lksdk.RemoteTrackPublication); ok && rpub.Kind() == lksdk.TrackKindVideo {
					vo.addTrack(rpub, rp.Identity())
				}
			}
		}
	}
	return vo
}

// videoOutSettings configures the room video sent to a SIP endpoint.
type videoOutSettings struct {
	// Tier is the resolution tier of forwarded video (index in videoTiers).
	Tier int
	// Composite, if set, provides composed pictures: screen shares, cameras that cannot be
	// forwarded, rooms with no camera on, and with GridWhenGroup, rooms of 3 or more people.
	Composite     compositeStarter
	GridWhenGroup bool
	// Decodes is the H.264 profile class the endpoint negotiated: room video needing more is
	// sent transcoded. Empty accepts any.
	Decodes H264Profile
}

// forwardVideo reads a subscribed room video track and offers its packets to the forwarder.
func (r *Room) forwardVideo(log logger.Logger, track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
	vo := r.videoOut.Load()
	if vo == nil {
		return
	}
	sid := pub.SID()
	ssrc := track.SSRC()
	vo.trackSubscribed(sid, func() { rp.WritePLI(ssrc) })
	log.Debugw("forwarding room video to SIP", "codec", track.Codec().MimeType)

	buf := make([]byte, videoMaxPacket)
	var pkt rtp.Packet
	for {
		n, _, err := track.Read(buf)
		if err != nil {
			return
		}
		if err := pkt.Unmarshal(buf[:n]); err != nil {
			continue
		}
		if err := vo.fw.WriteRTP(sid, &pkt); err != nil {
			log.Debugw("cannot forward room video", "error", err)
		}
	}
}

// countsForLayout reports whether a participant of this kind is a person for layout auto: SIP and
// H.323 endpoints (which join as SIP participants) and WebRTC users, not agents, egress or ingress.
func countsForLayout(kind lksdk.ParticipantKind) bool {
	return kind == lksdk.ParticipantStandard || kind == lksdk.ParticipantSIP
}
