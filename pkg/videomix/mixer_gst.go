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

//go:build gst

package videomix

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-gst/go-gst/gst"
	"github.com/go-gst/go-gst/gst/app"
	"github.com/pion/rtp"

	"github.com/livekit/protocol/logger"
)

var initOnce sync.Once

func initGst() { initOnce.Do(func() { gst.Init(nil) }) }

// Available reports whether video composition is built in and the required elements exist.
func Available() bool {
	initGst()
	for _, name := range []string{"compositor", "appsrc", "appsink", "rtph264depay", "h264parse", "imagefreeze"} {
		if gst.Find(name) == nil {
			return false
		}
	}
	return pickEncoder(HWAccelNone, 1) != ""
}

// elementsAvailable reports whether all factories exist.
func elementsAvailable(names ...string) bool {
	for _, n := range names {
		if gst.Find(n) == nil {
			return false
		}
	}
	return true
}

func vaDevice() bool {
	_, err := os.Stat("/dev/dri/renderD128")
	return err == nil
}

// pickEncoder chooses an H.264 encoder. Hardware encoders cannot bound slice sizes,
// so packetization mode 0 always uses x264.
func pickEncoder(hw HWAccel, mode int) string {
	if mode == 1 {
		if (hw == HWAccelAuto || hw == HWAccelVAAPI) && vaDevice() && elementsAvailable("vah264enc") {
			return "vah264enc"
		}
		if (hw == HWAccelAuto || hw == HWAccelNVENC) && elementsAvailable("nvh264enc") {
			return "nvh264enc"
		}
	}
	for _, n := range []string{"x264enc", "openh264enc"} {
		if elementsAvailable(n) {
			return n
		}
	}
	return ""
}

func pickDecoder(hw HWAccel, codec Codec) string {
	switch codec {
	case CodecVP8:
		if (hw == HWAccelAuto || hw == HWAccelVAAPI) && vaDevice() && elementsAvailable("vavp8dec") {
			return "vavp8dec"
		}
		return "vp8dec"
	case CodecVP9:
		if (hw == HWAccelAuto || hw == HWAccelVAAPI) && vaDevice() && elementsAvailable("vavp9dec") {
			return "vavp9dec"
		}
		return "vp9dec"
	default:
		if (hw == HWAccelAuto || hw == HWAccelVAAPI) && vaDevice() && elementsAvailable("vah264dec") {
			return "vah264dec"
		}
		if (hw == HWAccelAuto || hw == HWAccelNVENC) && elementsAvailable("nvh264dec") {
			return "nvh264dec"
		}
		for _, n := range []string{"avdec_h264", "openh264dec"} {
			if elementsAvailable(n) {
				return n
			}
		}
		return ""
	}
}

func newElements(factories ...string) ([]*gst.Element, error) {
	out := make([]*gst.Element, 0, len(factories))
	for _, f := range factories {
		e, err := gst.NewElement(f)
		if err != nil {
			return nil, fmt.Errorf("cannot create %s: %w", f, err)
		}
		out = append(out, e)
	}
	return out, nil
}

func capsFilter(caps string) (*gst.Element, error) {
	e, err := gst.NewElement("capsfilter")
	if err != nil {
		return nil, err
	}
	if err := e.SetProperty("caps", gst.NewCapsFromString(caps)); err != nil {
		return nil, err
	}
	return e, nil
}

type gstMixer struct {
	conf     Config
	log      logger.Logger
	pipeline *gst.Pipeline

	mu     sync.Mutex
	inputs map[string]*gstInput
	order  []string // input IDs in the order they were added
	views  map[View]*gstView
	closed bool

	// Grid state: participants by identity, identities in join order, most recent speaker first.
	participants map[string]Participant
	joinOrder    []string
	speakers     []string
	current      []string        // speaking now, loudest first
	speech       speechTracker   // who has spoken long enough to count as a speaker
	speechTimer  *time.Timer     // replans when a current speaker will have spoken long enough
	shown        map[string]bool // ShownParticipants, as last reported
	retry        *time.Timer     // replans when a deferred promotion is due

	busDone chan struct{}
}

// New creates a GStreamer mixer and starts its pipeline. Views and inputs are added to the
// running pipeline; a view's picture is black until inputs are added.
func New(conf Config) (Mixer, error) {
	conf.applyDefaults()
	initGst()
	m := &gstMixer{
		conf:         conf,
		log:          conf.Log.WithComponent("videomix"),
		inputs:       make(map[string]*gstInput),
		views:        make(map[View]*gstView),
		participants: make(map[string]Participant),
		shown:        make(map[string]bool),
		busDone:      make(chan struct{}),
	}
	var err error
	m.pipeline, err = gst.NewPipeline("sip-videomix")
	if err != nil {
		return nil, err
	}
	if err := m.pipeline.SetState(gst.StatePlaying); err != nil {
		_ = m.pipeline.SetState(gst.StateNull)
		return nil, err
	}
	go m.watchBus()
	return m, nil
}

func (m *gstMixer) watchBus() {
	defer close(m.busDone)
	bus := m.pipeline.GetPipelineBus()
	for {
		msg := bus.TimedPopFiltered(gst.ClockTime(200*time.Millisecond), gst.MessageError|gst.MessageWarning|gst.MessageEOS)
		m.mu.Lock()
		closed := m.closed
		m.mu.Unlock()
		if closed {
			return
		}
		if msg == nil {
			continue
		}
		switch msg.Type() {
		case gst.MessageError:
			gerr := msg.ParseError()
			m.log.Warnw("video mixer error", gerr, "source", msg.Source(), "debug", gerr.DebugString())
		case gst.MessageWarning:
			m.log.Debugw("video mixer warning", "warning", msg.ParseWarning().Error(), "source", msg.Source())
		}
	}
}

// detachTimeout bounds how long teardown waits for a pad to go idle before stopping elements anyway.
const detachTimeout = 2 * time.Second

// waitThen runs fn on a new goroutine once wg is done, or after detachTimeout.
// State changes cannot run on a streaming thread, so teardown always ends up here.
func waitThen(wg *sync.WaitGroup, fn func()) {
	go func() {
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(detachTimeout):
		}
		fn()
	}()
}

func (m *gstMixer) stopElements(elems []*gst.Element) {
	for _, e := range elems {
		_ = e.SetState(gst.StateNull)
	}
	_ = m.pipeline.RemoveMany(elems...)
}

// gstView is one composed picture: black background + compositor ! tee, feeding encoder groups.
// What it shows is selected by view. A grid view also has an overlay on top of the cameras:
// appsrc ! imagefreeze ! videoconvert ! compositor, showing names, initials and "+N".
type gstView struct {
	view   View
	elems  []*gst.Element
	comp   *gst.Element
	tee    *gst.Element
	groups map[OutputSpec]*gstGroup

	planner *gridPlanner // nil for a solo view
	overlay *gstOverlay  // nil for a solo view

	// gen counts changes to the picture: a new frame from a shown input, a new overlay, a new
	// layout. Encoders skip composed frames when it has not moved (see frameGate).
	gen atomic.Uint64
}

// gstOverlay renders a grid view's overlay off the mixer lock: the latest plan wins.
type gstOverlay struct {
	src  *app.Source
	pad  *gst.Pad // on the compositor
	last string   // fingerprint of the last plan sent; guarded by gstMixer.mu
	reqs chan []Tile
	done chan struct{}
	gen  *atomic.Uint64 // the view's change counter
}

// gstLink is one input's branch into one view: input tee ! queue ! compositor sink pad.
type gstLink struct {
	queue   *gst.Element
	teePad  *gst.Pad    // request pad on the input's tee
	compPad *gst.Pad    // request pad on the view's compositor
	shown   atomic.Bool // placed by the layout: its frames change the picture
}

// gstInput is one room track, decoded once: appsrc ! rtpjitterbuffer ! depay ! [parse] ! decoder ! videoconvert ! tee,
// with one link per view.
type gstInput struct {
	id      string
	info    InputInfo
	visible bool // guarded by gstMixer.mu
	src     *app.Source
	elems   []*gst.Element
	tee     *gst.Element
	links   map[*gstView]*gstLink // guarded by gstMixer.mu

	added   time.Time
	packets atomic.Uint64 // RTP packets written
	frames  atomic.Uint64 // frames decoded
	watch   *time.Timer   // warns when no frame is decoded

	mu  sync.Mutex
	buf []byte
}

// inputNoPictureAfter is how long an input may take to decode its first frame before the
// mixer warns: until then its tile is black.
const inputNoPictureAfter = 5 * time.Second

// watchInput logs an input's first decoded frame, and warns when it has none in time:
// a tile stays black until then (no keyframe yet, or a stream the decoder rejects).
func (m *gstMixer) watchInput(in *gstInput) {
	if pad := in.tee.GetStaticPad("sink"); pad != nil {
		pad.AddProbe(gst.PadProbeTypeBuffer, func(pad *gst.Pad, _ *gst.PadProbeInfo) gst.PadProbeReturn {
			if in.frames.Add(1) == 1 {
				w, h := capsSize(pad)
				m.log.Infow("video mixer input decoding", "id", in.id, "owner", in.info.Owner,
					"width", w, "height", h, "after", time.Since(in.added).Round(time.Millisecond), "packets", in.packets.Load())
			}
			return gst.PadProbeOK
		})
	}
	in.watch = time.AfterFunc(inputNoPictureAfter, func() {
		if in.frames.Load() == 0 {
			m.log.Warnw("video mixer input has no picture", nil, "id", in.id, "owner", in.info.Owner,
				"after", time.Since(in.added).Round(time.Millisecond), "packets", in.packets.Load())
		}
	})
}

// capsSize is the frame size in a pad's current caps, or zeros.
func capsSize(pad *gst.Pad) (int, int) {
	caps := pad.GetCurrentCaps()
	if caps == nil || caps.GetSize() == 0 {
		return 0, 0
	}
	st := caps.GetStructureAt(0)
	w, _ := st.GetValue("width")
	h, _ := st.GetValue("height")
	wi, _ := w.(int)
	hi, _ := h.(int)
	return wi, hi
}

func (m *gstMixer) newViewLocked(view View) (*gstView, error) {
	// No format: the compositor must work in a format with alpha (AYUV). In I420 it drops the
	// overlay's alpha, and the overlay's transparent areas turn black over every camera.
	rawCaps := fmt.Sprintf("video/x-raw,width=%d,height=%d,framerate=%d/1", m.conf.Width, m.conf.Height, m.conf.FPS)
	// A live black background keeps the compositor producing frames when no input is shown.
	els, err := newElements("videotestsrc", "compositor", "tee")
	if err != nil {
		return nil, err
	}
	bg, comp, tee := els[0], els[1], els[2]
	bg.SetArg("pattern", "black")
	_ = bg.SetProperty("is-live", true)
	bgCaps, err := capsFilter(rawCaps)
	if err != nil {
		return nil, err
	}
	comp.SetArg("background", "black")
	// Start the output at the first frame (the live background's: the pipeline's running time
	// now). The default, zero, makes a view added to a running pipeline (a call's repair, a grid
	// when a third person joins) first produce every frame since the pipeline started, as fast
	// as it can and all showing a stale picture: minutes of frozen video at full CPU.
	comp.SetArg("start-time-selection", "first")
	outCaps, err := capsFilter(rawCaps)
	if err != nil {
		return nil, err
	}
	_ = tee.SetProperty("allow-not-linked", true)
	chain := []*gst.Element{bg, bgCaps, comp, outCaps, tee}
	if err := m.pipeline.AddMany(chain...); err != nil {
		return nil, err
	}
	if err := gst.ElementLinkMany(chain...); err != nil {
		_ = m.pipeline.RemoveMany(chain...)
		return nil, err
	}
	v := &gstView{view: view, elems: chain, comp: comp, tee: tee, groups: make(map[OutputSpec]*gstGroup)}
	// Downstream first, so the source never pushes into an element that is not running yet.
	for i := len(chain) - 1; i >= 0; i-- {
		chain[i].SyncStateWithParent()
	}
	if view.Solo == "" {
		v.planner = &gridPlanner{}
		if err := m.addOverlayLocked(v); err != nil {
			// The grid still works, without names.
			m.log.Warnw("cannot add video grid overlay", err, "view", view.String())
		}
	}
	for _, id := range m.order {
		if err := m.linkLocked(m.inputs[id], v); err != nil {
			m.log.Warnw("cannot link video input to view", err, "id", id, "view", view.String())
		}
	}
	m.views[view] = v
	m.relayoutLocked()
	m.log.Debugw("video mixer view added", "view", view.String())
	return v, nil
}

// removeViewLocked tears a view down once its last encoder group is gone. The inputs stay:
// each input tee pad is detached when idle, before the view's elements stop, so no input
// ever pushes into a stopped branch.
func (m *gstMixer) removeViewLocked(v *gstView) {
	if m.views[v.view] != v {
		return
	}
	delete(m.views, v.view)
	if v.overlay != nil {
		close(v.overlay.done)
	}
	elems := slices.Clone(v.elems)
	var wg sync.WaitGroup
	for _, in := range m.inputs {
		link := in.links[v]
		if link == nil {
			continue
		}
		delete(in.links, v)
		elems = append(elems, link.queue)
		wg.Add(1)
		tee := in.tee
		link.teePad.AddProbe(gst.PadProbeTypeIdle, func(pad *gst.Pad, _ *gst.PadProbeInfo) gst.PadProbeReturn {
			if peer := pad.GetPeer(); peer != nil {
				pad.Unlink(peer)
			}
			tee.ReleaseRequestPad(pad)
			wg.Done()
			return gst.PadProbeRemove
		})
	}
	waitThen(&wg, func() { m.stopElements(elems) })
	m.log.Debugw("video mixer view removed", "view", v.view.String())
}

// linkLocked adds an input's branch into a view: the compositor side is linked and running
// before the input's tee starts feeding it.
func (m *gstMixer) linkLocked(in *gstInput, v *gstView) error {
	queue, err := gst.NewElement("queue")
	if err != nil {
		return err
	}
	_ = queue.SetProperty("max-size-buffers", uint(3))
	queue.SetArg("leaky", "downstream")
	if err := m.pipeline.Add(queue); err != nil {
		return err
	}
	compPad := v.comp.GetRequestPad("sink_%u")
	if compPad == nil {
		_ = m.pipeline.Remove(queue)
		return errors.New("cannot get compositor pad")
	}
	// Hidden until the layout places it; keep the source's aspect ratio inside its tile.
	_ = compPad.SetProperty("alpha", float64(0))
	compPad.SetArg("sizing-policy", "keep-aspect-ratio")
	queueSrc := queue.GetStaticPad("src")
	if r := queueSrc.Link(compPad); r != gst.PadLinkOK {
		v.comp.ReleaseRequestPad(compPad)
		_ = m.pipeline.Remove(queue)
		return fmt.Errorf("cannot link input to compositor: %v", r)
	}
	m.guardTimestamps(in.id, queueSrc)
	link := &gstLink{queue: queue, compPad: compPad}
	queueSrc.AddProbe(gst.PadProbeTypeBuffer, func(_ *gst.Pad, _ *gst.PadProbeInfo) gst.PadProbeReturn {
		if link.shown.Load() {
			v.gen.Add(1)
		}
		return gst.PadProbeOK
	})
	queue.SyncStateWithParent()
	teePad := in.tee.GetRequestPad("src_%u")
	if teePad == nil {
		queueSrc.Unlink(compPad)
		v.comp.ReleaseRequestPad(compPad)
		_ = queue.SetState(gst.StateNull)
		_ = m.pipeline.Remove(queue)
		return errors.New("cannot get input tee pad")
	}
	if r := teePad.Link(queue.GetStaticPad("sink")); r != gst.PadLinkOK {
		in.tee.ReleaseRequestPad(teePad)
		queueSrc.Unlink(compPad)
		v.comp.ReleaseRequestPad(compPad)
		_ = queue.SetState(gst.StateNull)
		_ = m.pipeline.Remove(queue)
		return fmt.Errorf("cannot link input tee: %v", r)
	}
	link.teePad = teePad
	in.links[v] = link
	return nil
}

func (m *gstMixer) AddInput(id string, info InputInfo) (Input, error) {
	dec := pickDecoder(m.conf.HWAccel, info.Codec)
	var (
		depay, encName string
		parse          []string
	)
	switch info.Codec {
	case CodecVP8:
		depay, encName = "rtpvp8depay", "VP8"
	case CodecVP9:
		depay, encName = "rtpvp9depay", "VP9"
	default:
		depay, encName = "rtph264depay", "H264"
		parse = []string{"h264parse"}
	}
	if dec == "" || !elementsAvailable(dec, depay) {
		return nil, fmt.Errorf("no decoder for %s", info.Codec)
	}

	src, err := app.NewAppSrc()
	if err != nil {
		return nil, err
	}
	// The compositor's pads only accept fully specified raw caps, interlace mode included.
	src.SetCaps(gst.NewCapsFromString(fmt.Sprintf("application/x-rtp,media=video,clock-rate=%d,encoding-name=%s", clockRate, encName)))
	_ = src.SetProperty("is-live", true)
	_ = src.SetProperty("do-timestamp", true)
	src.SetArg("format", "time")
	// Never block the caller: drop the oldest data if the decoder falls behind.
	_ = src.SetProperty("max-bytes", uint64(2<<20))
	src.SetArg("leaky-type", "downstream")

	names := append([]string{"rtpjitterbuffer", depay}, parse...)
	names = append(names, dec, "videoscale", "videoconvert", "tee")
	els, err := newElements(names...)
	if err != nil {
		return nil, err
	}
	if dec == "avdec_h264" {
		// After a loss the decoder would output pictures built on missing references (smeared,
		// colored blocks), which the mixer would compose and re-encode cleanly, so no keyframe
		// request from the endpoint could clear them. Hold the last good picture instead until the
		// keyframe the feed asks for arrives.
		_ = els[slices.Index(names, dec)].SetProperty("output-corrupt", false)
	}
	jb := els[0]
	_ = jb.SetProperty("latency", uint(100))
	_ = jb.SetProperty("drop-on-latency", true)
	tee := els[len(els)-1]
	_ = tee.SetProperty("allow-not-linked", true)
	// An input larger than the picture (a 2880-wide screen share) is scaled down once per
	// decoded frame, keeping its aspect ratio, instead of by the compositor on every output frame.
	// A smaller input passes through untouched.
	maxSize, err := capsFilter(fmt.Sprintf("video/x-raw,width=[2,%d],height=[2,%d],pixel-aspect-ratio=1/1", m.conf.Width, m.conf.Height))
	if err != nil {
		return nil, err
	}
	scaled := slices.Insert(els, len(els)-2, maxSize) // ... videoscale ! caps ! videoconvert ! tee

	chain := append([]*gst.Element{src.Element}, scaled...)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, errors.New("mixer closed")
	}
	if old := m.inputs[id]; old != nil {
		m.removeLocked(id)
	}
	if err := m.pipeline.AddMany(chain...); err != nil {
		return nil, err
	}
	if err := gst.ElementLinkMany(chain...); err != nil {
		_ = m.pipeline.RemoveMany(chain...)
		return nil, err
	}
	in := &gstInput{id: id, info: info, visible: true, src: src, elems: chain, tee: tee, links: make(map[*gstView]*gstLink), added: time.Now()}
	m.watchInput(in)
	for _, v := range m.views {
		if err := m.linkLocked(in, v); err != nil {
			m.log.Warnw("cannot link video input to view", err, "id", id, "view", v.view.String())
		}
	}
	for i := len(chain) - 1; i >= 0; i-- {
		chain[i].SyncStateWithParent()
	}
	m.inputs[id] = in
	m.order = append(m.order, id)
	m.relayoutLocked()
	m.log.Infow("video mixer input added", "id", id, "owner", info.Owner, "kind", info.Kind, "codec", info.Codec, "decoder", dec)
	return in, nil
}

// guardTimestamps keeps one input's untimestamped frame from stopping the whole mixer.
// The compositor fails with "Need timestamped buffers!" on a frame with no PTS, and the
// error stops every input. A decoder fed live WebRTC H.264 can emit such a frame, so a
// frame without a PTS is stamped with the current running time, which is what
// do-timestamp would have given it in a live pipeline. A frame that can't be changed
// in place is dropped.
func (m *gstMixer) guardTimestamps(id string, pad *gst.Pad) {
	var stamped, dropped atomic.Uint64
	pad.AddProbe(gst.PadProbeTypeBuffer, func(_ *gst.Pad, info *gst.PadProbeInfo) gst.PadProbeReturn {
		buf := info.GetBuffer()
		if buf == nil || buf.PresentationTimestamp() != gst.ClockTimeNone {
			return gst.PadProbeOK
		}
		clock := m.pipeline.GetClock()
		if clock == nil || !buf.IsWritable() {
			if n := dropped.Add(1); n == 1 || n%300 == 0 {
				m.log.Infow("video mixer dropped frame without timestamp", "id", id, "count", n)
			}
			return gst.PadProbeDrop
		}
		now, base := clock.GetTime(), m.pipeline.GetBaseTime()
		if now < base {
			return gst.PadProbeDrop
		}
		buf.SetPresentationTimestamp(now - base)
		if n := stamped.Add(1); n == 1 || n%300 == 0 {
			m.log.Infow("video mixer stamped frame without timestamp", "id", id, "count", n)
		}
		return gst.PadProbeOK
	})
}

func (in *gstInput) Frames() uint64 { return in.frames.Load() }

func (in *gstInput) WriteRTP(p *rtp.Packet) error {
	in.mu.Lock()
	n := p.MarshalSize()
	if cap(in.buf) < n {
		in.buf = make([]byte, n)
	}
	b := in.buf[:n]
	_, err := p.MarshalTo(b)
	if err != nil {
		in.mu.Unlock()
		return err
	}
	buf := gst.NewBufferFromBytes(b) // copies into GStreamer memory
	in.mu.Unlock()
	in.packets.Add(1)
	if r := in.src.PushBuffer(buf); r != gst.FlowOK {
		return fmt.Errorf("push: %v", r)
	}
	return nil
}

func (m *gstMixer) SetInputVisible(id string, visible bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	in := m.inputs[id]
	if in == nil || in.visible == visible {
		return
	}
	in.visible = visible
	m.relayoutLocked()
	m.log.Debugw("video mixer input visibility", "id", id, "visible", visible)
}

func (m *gstMixer) RemoveInput(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.removeLocked(id)
}

// removeLocked detaches an input from the running pipeline. Each queue's src pad is unlinked
// from its compositor when idle, so no buffer is in flight to a released compositor pad.
func (m *gstMixer) removeLocked(id string) {
	in := m.inputs[id]
	if in == nil {
		return
	}
	delete(m.inputs, id)
	if in.watch != nil {
		in.watch.Stop()
	}
	m.order = slices.DeleteFunc(m.order, func(s string) bool { return s == id })
	m.relayoutLocked()

	elems := slices.Clone(in.elems)
	var wg sync.WaitGroup
	for v, link := range in.links {
		elems = append(elems, link.queue)
		wg.Add(1)
		comp, compPad := v.comp, link.compPad
		link.queue.GetStaticPad("src").AddProbe(gst.PadProbeTypeIdle, func(pad *gst.Pad, _ *gst.PadProbeInfo) gst.PadProbeReturn {
			pad.Unlink(compPad)
			comp.ReleaseRequestPad(compPad)
			wg.Done()
			return gst.PadProbeRemove
		})
	}
	in.links = nil
	waitThen(&wg, func() { m.stopElements(elems) })
	m.log.Infow("video mixer input removed", "id", id, "owner", in.info.Owner,
		"duration", time.Since(in.added).Round(time.Second), "packets", in.packets.Load(), "frames", in.frames.Load())
}

// overlayZOrder keeps a grid's overlay above its cameras.
const overlayZOrder = 1 << 20

// addOverlayLocked adds a grid view's overlay branch.
func (m *gstMixer) addOverlayLocked(v *gstView) error {
	src, err := app.NewAppSrc()
	if err != nil {
		return err
	}
	src.SetCaps(gst.NewCapsFromString(fmt.Sprintf("video/x-raw,format=RGBA,width=%d,height=%d,framerate=%d/1,interlace-mode=progressive,pixel-aspect-ratio=1/1",
		m.conf.Width, m.conf.Height, m.conf.FPS)))
	src.SetArg("format", "time")
	_ = src.SetProperty("is-live", true)
	_ = src.SetProperty("do-timestamp", true)
	els, err := newElements("imagefreeze", "videoconvert", "queue")
	if err != nil {
		return err
	}
	freeze, convert, queue := els[0], els[1], els[2]
	_ = freeze.SetProperty("is-live", true)
	_ = freeze.SetProperty("allow-replace", true)
	// A live imagefreeze reports almost no buffering. Without a queue, a camera branch whose
	// decoder adds latency makes the compositor's latency invalid (max < min): it then no longer
	// times out a camera that stops sending, e.g. one turned off, and the whole picture freezes.
	// A queue bounded by buffers only makes the branch's max latency unbounded.
	_ = queue.SetProperty("max-size-buffers", uint(2))
	_ = queue.SetProperty("max-size-time", uint64(0))
	_ = queue.SetProperty("max-size-bytes", uint(0))
	queue.SetArg("leaky", "downstream")
	chain := []*gst.Element{src.Element, freeze, convert, queue}
	if err := m.pipeline.AddMany(chain...); err != nil {
		return err
	}
	if err := gst.ElementLinkMany(chain...); err != nil {
		_ = m.pipeline.RemoveMany(chain...)
		return err
	}
	pad := v.comp.GetRequestPad("sink_%u")
	if pad == nil {
		_ = m.pipeline.RemoveMany(chain...)
		return errors.New("cannot get compositor pad")
	}
	_ = pad.SetProperty("zorder", uint(overlayZOrder))
	if r := queue.GetStaticPad("src").Link(pad); r != gst.PadLinkOK {
		v.comp.ReleaseRequestPad(pad)
		_ = m.pipeline.RemoveMany(chain...)
		return fmt.Errorf("cannot link overlay: %v", r)
	}
	for i := len(chain) - 1; i >= 0; i-- {
		chain[i].SyncStateWithParent()
	}
	v.elems = append(v.elems, chain...)
	ov := &gstOverlay{src: src, pad: pad, reqs: make(chan []Tile, 1), done: make(chan struct{}), gen: &v.gen}
	v.overlay = ov
	go m.renderOverlays(ov)
	return nil
}

// renderOverlays draws and pushes a view's overlay for each new plan until the view is removed.
func (m *gstMixer) renderOverlays(ov *gstOverlay) {
	for {
		select {
		case <-ov.done:
			return
		case tiles := <-ov.reqs:
			pix := straightAlpha(renderOverlay(tiles, m.conf.Width, m.conf.Height))
			if r := ov.src.PushBuffer(gst.NewBufferFromBytes(pix)); r != gst.FlowOK {
				m.log.Debugw("cannot push video grid overlay", "result", r)
			}
			ov.gen.Add(1)
		}
	}
}

// sendOverlayLocked queues a view's overlay for drawing if its plan changed.
func (ov *gstOverlay) sendLocked(tiles []Tile) {
	key := fmt.Sprint(tiles)
	if key == ov.last {
		return
	}
	ov.last = key
	select {
	case <-ov.reqs: // replaced by the newer plan
	default:
	}
	ov.reqs <- tiles
}

// relayoutLocked places every input in every view, and redraws the grids' overlays.
func (m *gstMixer) relayoutLocked() {
	if m.closed {
		return
	}
	inputs := make([]layoutInput, 0, len(m.order))
	for _, id := range m.order {
		in := m.inputs[id]
		inputs = append(inputs, layoutInput{ID: id, Owner: in.info.Owner, Kind: in.info.Kind, Visible: in.visible})
	}
	st := newPlanState(m.participants, m.joinOrder, m.speakers, inputs, m.conf.MaxTiles)
	st.speaking = make(map[string]bool, len(m.current))
	for _, id := range m.current {
		st.speaking[id] = true
	}
	now := time.Now()
	var retry time.Duration
	shown := make(map[string]bool)
	for _, v := range m.views {
		var rects map[string]Rect
		if v.planner == nil {
			rects = soloLayout(inputs, v.view.Solo, m.conf.Width, m.conf.Height)
		} else {
			tiles, after, promo := v.planner.plan(st, v.view.Exclude, m.conf.Width, m.conf.Height, now, m.conf.SpeakerDwell)
			if after > 0 && (retry == 0 || after < retry) {
				retry = after
			}
			if promo != nil {
				m.log.Infow("video grid promoted speaker", "view", v.view.String(),
					"identity", promo.identity, "replaced", promo.replaced)
			}
			shownIdentities(tiles, shown)
			rects = make(map[string]Rect, len(tiles))
			for _, t := range tiles {
				if t.InputID != "" {
					rects[t.InputID] = t.Rect
				}
			}
			if v.overlay != nil {
				v.overlay.sendLocked(tiles)
			}
		}
		for i, id := range m.order {
			link := m.inputs[id].links[v]
			if link == nil {
				continue
			}
			pad := link.compPad
			r, ok := rects[id]
			link.shown.Store(ok)
			if !ok {
				_ = pad.SetProperty("alpha", float64(0))
				continue
			}
			_ = pad.SetProperty("xpos", r.X)
			_ = pad.SetProperty("ypos", r.Y)
			_ = pad.SetProperty("width", r.W)
			_ = pad.SetProperty("height", r.H)
			_ = pad.SetProperty("zorder", uint(i+1))
			_ = pad.SetProperty("alpha", float64(1))
		}
		v.gen.Add(1)
	}
	if retry > 0 && m.retry == nil {
		m.retry = time.AfterFunc(retry, func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			m.retry = nil
			m.relayoutLocked()
		})
	}
	if !maps.Equal(shown, m.shown) {
		m.shown = shown
		if fn := m.conf.OnLayout; fn != nil {
			go fn()
		}
	}
}

func (m *gstMixer) SetParticipant(p Participant) {
	if p.Identity == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.participants[p.Identity]
	if ok && old == p {
		return
	}
	if !ok {
		m.joinOrder = append(m.joinOrder, p.Identity)
	}
	m.participants[p.Identity] = p
	m.relayoutLocked()
}

func (m *gstMixer) RemoveParticipant(identity string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.participants[identity]; !ok {
		return
	}
	delete(m.participants, identity)
	m.joinOrder = slices.DeleteFunc(m.joinOrder, func(s string) bool { return s == identity })
	m.speakers = slices.DeleteFunc(m.speakers, func(s string) bool { return s == identity })
	m.current = slices.DeleteFunc(m.current, func(s string) bool { return s == identity })
	m.relayoutLocked()
}

func (m *gstMixer) SetActiveSpeakers(identities []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.current = slices.Clone(identities) // silence clears the speaking border
	m.updateSpeechLocked()
	m.relayoutLocked()
}

// updateSpeechLocked moves the current speakers who have spoken long enough to the front of the
// promotion order (silence keeps the order), and arranges to look again when the next one will
// have. LiveKit reports no change while the same person keeps talking, hence the timer.
func (m *gstMixer) updateSpeechLocked() {
	m.speech.minSpeech = m.conf.MinSpeech
	qualified, next := m.speech.update(time.Now(), m.current)
	if len(qualified) > 0 {
		m.speakers = speakerOrder(m.speakers, qualified)
	}
	if m.speechTimer != nil {
		m.speechTimer.Stop()
		m.speechTimer = nil
	}
	if next > 0 && !m.closed {
		m.speechTimer = time.AfterFunc(next, func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.closed {
				return
			}
			m.speechTimer = nil
			m.updateSpeechLocked()
			m.relayoutLocked()
		})
	}
}

func (m *gstMixer) ShownParticipants() map[string]bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return maps.Clone(m.shown)
}

// gstGroup is one encoder branch of a view: tee ! queue ! videoscale ! caps ! encoder ! caps ! h264parse ! caps ! appsink.
type gstGroup struct {
	m       *gstMixer
	view    *gstView
	spec    OutputSpec
	encoder string
	elems   []*gst.Element
	teePad  *gst.Pad
	enc     *gst.Element

	mu      sync.Mutex
	subs    map[uint64]func(*rtp.Packet)
	pk      *h264Packetizer
	pkts    []*rtp.Packet
	lastKF  time.Time
	nextSub atomic.Uint64
	frames  atomic.Uint64
	// kfWanted makes the frame gate pass the next frame, so a keyframe request is answered at
	// once even on a still picture.
	kfWanted atomic.Bool
	limits   map[uint64]int // subscribers' bitrate limits (kbps), from their endpoints' TMMBR/REMB
	kbps     int            // the encoder's current bitrate
	done     chan struct{}  // closed when the group stops
	stopOnce sync.Once
}

func (g *gstGroup) stop() { g.stopOnce.Do(func() { close(g.done) }) }

func (m *gstMixer) AddOutput(spec OutputSpec, view View, onPacket func(*rtp.Packet)) (Output, error) {
	spec = spec.normalize(m.conf)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, errors.New("mixer closed")
	}
	v := m.views[view]
	if v == nil {
		var err error
		if v, err = m.newViewLocked(view); err != nil {
			return nil, err
		}
	}
	g := v.groups[spec]
	if g == nil {
		var err error
		g, err = m.newGroupLocked(v, spec)
		if err != nil {
			if len(v.groups) == 0 {
				m.removeViewLocked(v)
			}
			return nil, err
		}
		v.groups[spec] = g
		go g.periodicKeyframes()
	}
	id := g.nextSub.Add(1)
	g.mu.Lock()
	g.subs[id] = onPacket
	g.mu.Unlock()
	// The new subscriber can only start decoding at a keyframe.
	g.forceKeyframe(true)
	return &gstOutput{g: g, id: id}, nil
}

func (m *gstMixer) newGroupLocked(v *gstView, spec OutputSpec) (*gstGroup, error) {
	encName := pickEncoder(m.conf.HWAccel, spec.PacketizationMode)
	if encName == "" {
		return nil, errors.New("no H.264 encoder available")
	}
	els, err := newElements("queue", "videoscale", "videoconvert", encName, "h264parse", "appsink")
	if err != nil {
		return nil, err
	}
	queue, scale, convert, enc, parse, sinkEl := els[0], els[1], els[2], els[3], els[4], els[5]
	queue.SetArg("leaky", "downstream")
	_ = queue.SetProperty("max-size-buffers", uint(2))
	scaleCaps, err := capsFilter(fmt.Sprintf("video/x-raw,format=I420,width=%d,height=%d", spec.Width, spec.Height))
	if err != nil {
		return nil, err
	}
	gop := uint(m.conf.FPS * 10) // keyframes are mostly on demand; a long GOP saves bits
	switch encName {
	case "x264enc":
		enc.SetArg("speed-preset", "ultrafast")
		enc.SetArg("tune", "zerolatency")
		_ = enc.SetProperty("bitrate", uint(spec.BitrateKbps))
		_ = enc.SetProperty("key-int-max", gop)
		_ = enc.SetProperty("bframes", uint(0))
		_ = enc.SetProperty("threads", uint(2))
		if spec.PacketizationMode == 0 {
			// Single NAL unit mode: every slice must fit one RTP packet.
			_ = enc.SetProperty("option-string", fmt.Sprintf("slice-max-size=%d", rtpMTU-100))
		} else {
			// ultrafast turns off what Main and High add: CABAC (about 10-15% fewer bits for
			// the same picture) and, for High, the 8x8 transform. Both are cheap next to the
			// motion search ultrafast saves on. x264 labels the stream by the tools it uses.
			switch spec.Profile {
			case ProfileHigh:
				_ = enc.SetProperty("option-string", "cabac=1:8x8dct=1")
			case ProfileMain:
				_ = enc.SetProperty("option-string", "cabac=1")
			}
		}
	case "openh264enc":
		_ = enc.SetProperty("bitrate", uint(spec.BitrateKbps*1000))
		_ = enc.SetProperty("gop-size", gop)
	case "vah264enc":
		_ = enc.SetProperty("bitrate", uint(spec.BitrateKbps))
		_ = enc.SetProperty("key-int-max", gop)
		enc.SetArg("rate-control", "cbr")
	case "nvh264enc":
		_ = enc.SetProperty("bitrate", uint(spec.BitrateKbps))
		_ = enc.SetProperty("gop-size", int(gop))
		_ = enc.SetProperty("zerolatency", true)
		enc.SetArg("preset", "low-latency-hq")
	}
	profile := spec.Profile
	if encName == "openh264enc" {
		profile = ProfileConstrainedBaseline // the only profile it encodes
	}
	encCaps, err := capsFilter("video/x-h264,profile=" + profile)
	if err != nil {
		return nil, err
	}
	_ = parse.SetProperty("config-interval", -1) // SPS/PPS before every IDR
	auCaps, err := capsFilter("video/x-h264,stream-format=byte-stream,alignment=au")
	if err != nil {
		return nil, err
	}
	sink := app.SinkFromElement(sinkEl)
	_ = sink.SetProperty("sync", false)
	_ = sink.SetProperty("max-buffers", uint(4))
	_ = sink.SetProperty("drop", true)

	g := &gstGroup{
		m:       m,
		view:    v,
		spec:    spec,
		encoder: encName,
		enc:     enc,
		subs:    make(map[uint64]func(*rtp.Packet)),
		pk:      newH264Packetizer(spec.PacketizationMode),
		limits:  make(map[uint64]int),
		kbps:    spec.BitrateKbps,
		done:    make(chan struct{}),
	}
	sink.SetCallbacks(&app.SinkCallbacks{NewSampleFunc: g.onSample})

	chain := []*gst.Element{queue, scale, convert, scaleCaps, enc, encCaps, parse, auCaps, sinkEl}
	g.elems = chain
	if err := m.pipeline.AddMany(chain...); err != nil {
		return nil, err
	}
	if err := gst.ElementLinkMany(chain...); err != nil {
		_ = m.pipeline.RemoveMany(chain...)
		return nil, err
	}
	for i := len(chain) - 1; i >= 0; i-- {
		chain[i].SyncStateWithParent()
	}
	g.teePad = v.tee.GetRequestPad("src_%u")
	if g.teePad == nil {
		m.stopElements(chain)
		return nil, errors.New("cannot get tee pad")
	}
	if r := g.teePad.Link(queue.GetStaticPad("sink")); r != gst.PadLinkOK {
		v.tee.ReleaseRequestPad(g.teePad)
		m.stopElements(chain)
		return nil, fmt.Errorf("cannot link output group: %v", r)
	}
	g.gateFrames(queue.GetStaticPad("src"))
	m.log.Infow("video mixer encoder started", "spec", spec.String(), "encoder", encName, "view", v.view.String())
	return g, nil
}

// gateEvery is how often each encoder logs what its frame gate did.
const gateEvery = 30 * time.Second

// gateFrames decides which composed frames reach the encoder (see frameGate).
func (g *gstGroup) gateFrames(pad *gst.Pad) {
	m, v := g.m, g.view
	gate := newFrameGate(m.conf.FPS)
	var logged time.Time
	var last frameGate
	pad.AddProbe(gst.PadProbeTypeBuffer, func(_ *gst.Pad, _ *gst.PadProbeInfo) gst.PadProbeReturn {
		now := time.Now()
		kf := g.kfWanted.Load()
		ok := gate.pass(now, v.gen.Load(), kf)
		if ok && kf {
			g.kfWanted.Store(false)
		}
		if logged.IsZero() {
			logged = now
		} else if now.Sub(logged) >= gateEvery {
			secs := now.Sub(logged).Seconds()
			m.log.Infow("video mixer encoder rate", "view", v.view.String(), "spec", g.spec.String(),
				"fps", fmt.Sprintf("%.1f", float64(gate.passed-last.passed)/secs),
				"encoded", gate.passed-last.passed, "unchanged", gate.skipped-last.skipped, "late", gate.dropped-last.dropped)
			logged, last = now, *gate
		}
		if ok {
			return gst.PadProbeOK
		}
		return gst.PadProbeDrop
	})
}

func (g *gstGroup) onSample(sink *app.Sink) gst.FlowReturn {
	sample := sink.PullSample()
	if sample == nil {
		return gst.FlowEOS
	}
	buf := sample.GetBuffer()
	if buf == nil {
		return gst.FlowOK
	}
	pts := time.Duration(buf.PresentationTimestamp())
	mapped := buf.Map(gst.MapRead)
	if mapped == nil {
		return gst.FlowOK
	}
	data := mapped.Bytes()

	g.mu.Lock()
	g.pkts = g.pk.packetize(data, pts, g.pkts)
	subs := make([]func(*rtp.Packet), 0, len(g.subs))
	for _, fn := range g.subs {
		subs = append(subs, fn)
	}
	pkts := g.pkts
	for _, p := range pkts {
		for _, fn := range subs {
			fn(p)
		}
	}
	g.mu.Unlock()
	buf.Unmap()
	g.frames.Add(1)
	return gst.FlowOK
}

// forceKeyframe asks the encoder for an IDR with SPS/PPS, at most once per KeyframeMinInterval
// unless force is set (a new subscriber always needs one).
func (g *gstGroup) forceKeyframe(force bool) {
	g.mu.Lock()
	now := time.Now()
	if !force && now.Sub(g.lastKF) < g.m.conf.KeyframeMinInterval {
		g.mu.Unlock()
		return
	}
	g.lastKF = now
	g.mu.Unlock()
	// Upstream GstForceKeyUnit event (gst_video_event_new_upstream_force_key_unit); its fields are optional.
	s := gst.NewStructure("GstForceKeyUnit")
	_ = s.SetValue("all-headers", true)
	ev := gst.NewCustomEvent(gst.EventTypeCustomUpstream, s)
	if pad := g.enc.GetStaticPad("src"); pad != nil {
		pad.SendEvent(ev)
	}
	g.kfWanted.Store(true)
}

// removeSub drops a subscriber; the last one stops the group's encoder, and the view's last
// group stops the view.
func (g *gstGroup) removeSub(id uint64) {
	m, v := g.m, g.view
	m.mu.Lock()
	defer m.mu.Unlock()
	g.mu.Lock()
	delete(g.subs, id)
	empty := len(g.subs) == 0
	g.mu.Unlock()
	g.setLimit(id, 0)
	if !empty || m.closed || v.groups[g.spec] != g {
		return
	}
	delete(v.groups, g.spec)
	g.stop()
	var wg sync.WaitGroup
	wg.Add(1)
	tee := v.tee
	g.teePad.AddProbe(gst.PadProbeTypeIdle, func(pad *gst.Pad, _ *gst.PadProbeInfo) gst.PadProbeReturn {
		if peer := pad.GetPeer(); peer != nil {
			pad.Unlink(peer)
		}
		tee.ReleaseRequestPad(pad)
		wg.Done()
		return gst.PadProbeRemove
	})
	waitThen(&wg, func() { m.stopElements(g.elems) })
	m.log.Infow("video mixer encoder stopped", "spec", g.spec.String(), "view", v.view.String(), "frames", g.frames.Load())
	if len(v.groups) == 0 {
		m.removeViewLocked(v)
	}
}

type gstOutput struct {
	g      *gstGroup
	id     uint64
	once   sync.Once
	closed atomic.Bool
}

func (o *gstOutput) Spec() OutputSpec { return o.g.spec }
func (o *gstOutput) RequestKeyframe() { o.g.forceKeyframe(false) }
func (o *gstOutput) Close() {
	o.once.Do(func() {
		o.closed.Store(true)
		o.g.removeSub(o.id)
	})
}

func (o *gstOutput) SetBitrateLimit(kbps int) {
	if !o.closed.Load() {
		o.g.setLimit(o.id, kbps)
	}
}

// minLimitKbps is the lowest bitrate an endpoint's limit can set: below it a 720p picture is mush.
const minLimitKbps = 256

// setLimit records a subscriber's bitrate limit (0: none) and runs the encoder at the lowest
// limit of its subscribers, never above the spec's bitrate. Sending more than an endpoint asked
// for gets packets dropped on the way, and each loss corrupts its picture until a keyframe.
func (g *gstGroup) setLimit(id uint64, kbps int) {
	g.mu.Lock()
	if _, ok := g.subs[id]; ok && kbps > 0 {
		g.limits[id] = kbps
	} else {
		delete(g.limits, id)
	}
	want := g.spec.BitrateKbps
	for _, l := range g.limits {
		want = min(want, max(l, minLimitKbps))
	}
	old := g.kbps
	g.kbps = want
	g.mu.Unlock()
	if want == old {
		return
	}
	switch g.encoder {
	case "openh264enc":
		_ = g.enc.SetProperty("bitrate", uint(want*1000))
	default: // x264enc, vah264enc, nvh264enc: kbps
		_ = g.enc.SetProperty("bitrate", uint(want))
	}
	g.m.log.Infow("video mixer encoder bitrate", "view", g.view.view.String(), "spec", g.spec.String(),
		"kbps", want, "was", old)
}

// keyframeEvery is the longest an encoder goes without a keyframe. key-int-max counts encoded
// frames, and the frame gate encodes as few as 1 a second on a still share: without this, an
// endpoint that lost a packet and did not ask for a keyframe (or whose request was lost) would
// show a corrupted picture for minutes.
const keyframeEvery = 10 * time.Second

func (g *gstGroup) periodicKeyframes() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-g.done:
			return
		case now := <-t.C:
			g.mu.Lock()
			due := now.Sub(g.lastKF) >= keyframeEvery
			g.mu.Unlock()
			if due {
				g.forceKeyframe(true)
			}
		}
	}
}

func (m *gstMixer) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := Stats{Inputs: len(m.inputs), Views: len(m.views)}
	for _, v := range m.views {
		st.Groups += len(v.groups)
		for _, g := range v.groups {
			g.mu.Lock()
			st.Outputs += len(g.subs)
			g.mu.Unlock()
		}
	}
	return st
}

func (m *gstMixer) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	if m.retry != nil {
		m.retry.Stop()
	}
	if m.speechTimer != nil {
		m.speechTimer.Stop()
	}
	for _, v := range m.views {
		if v.overlay != nil {
			close(v.overlay.done)
		}
		for _, g := range v.groups {
			g.stop()
		}
	}
	m.mu.Unlock()
	_ = m.pipeline.SetState(gst.StateNull)
	<-m.busDone
}
