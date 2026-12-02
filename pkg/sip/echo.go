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
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/pion/rtp"

	msdk "github.com/livekit/media-sdk"
	mrtp "github.com/livekit/media-sdk/rtp"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/sipgo/sip"

	"github.com/livekit/sip/pkg/config"
	"github.com/livekit/sip/pkg/h323/call"
	"github.com/livekit/sip/pkg/h323/h225"
	"github.com/livekit/sip/pkg/h323/q931"
	"github.com/livekit/sip/pkg/stats"
)

// The echo test number (config echo_test): anyone, SIP or H.323, registered or not, can dial it
// to check their connectivity. The call is answered without a room: a beep plays, then the
// caller's audio and video are sent back to them after echo_test.delay.

// isEchoTest reports whether a dialed number is the echo test number.
func (cm *callManager) isEchoTest(number string) bool {
	e := &cm.conf.EchoTest
	return e.Enabled() && number == e.Number
}

// acquireEcho takes one of the echo test slots of this node. It returns false when all are busy.
func (cm *callManager) acquireEcho() (release func(), ok bool) {
	limit := int32(cm.conf.EchoTest.MaxCalls)
	if n := cm.echoCalls.Add(1); limit > 0 && n > limit {
		cm.echoCalls.Add(-1)
		return nil, false
	}
	var once sync.Once
	return func() { once.Do(func() { cm.echoCalls.Add(-1) }) }, true
}

// delayLine runs fn on each item pushed, delay after it was pushed, in order. Items that do not
// fit in its queue are dropped.
type delayLine[T any] struct {
	delay  time.Duration
	fn     func(T)
	queue  chan delayed[T]
	stop   chan struct{}
	closed sync.Once
	now    func() time.Time
}

type delayed[T any] struct {
	at time.Time
	v  T
}

func newDelayLine[T any](delay time.Duration, size int, fn func(T)) *delayLine[T] {
	d := &delayLine[T]{
		delay: delay,
		fn:    fn,
		queue: make(chan delayed[T], size),
		stop:  make(chan struct{}),
		now:   time.Now,
	}
	go d.run()
	return d
}

// push queues v. It returns false when v was dropped: the queue is full or closed.
func (d *delayLine[T]) push(v T) bool {
	select {
	case <-d.stop:
		return false
	default:
	}
	select {
	case d.queue <- delayed[T]{at: d.now(), v: v}:
		return true
	default:
		return false
	}
}

func (d *delayLine[T]) run() {
	timer := time.NewTimer(0)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	for {
		var it delayed[T]
		select {
		case <-d.stop:
			return
		case it = <-d.queue:
		}
		if wait := time.Until(it.at.Add(d.delay)); wait > 0 {
			timer.Reset(wait)
			select {
			case <-d.stop:
				return
			case <-timer.C:
			}
		}
		d.fn(it.v)
	}
}

func (d *delayLine[T]) close() {
	d.closed.Do(func() { close(d.stop) })
}

// echoAudio is the caller's audio on its way back to them: a PCM16 writer that writes each
// frame to out, delay later. Closing it does not close out.
type echoAudio struct {
	out  msdk.PCM16Writer
	line *delayLine[msdk.PCM16Sample]
}

// echoAudioQueue holds the frames of echo_test.delay: 20 ms frames, up to 10 s.
const echoAudioQueue = 512

func newEchoAudio(out msdk.PCM16Writer, delay time.Duration) *echoAudio {
	e := &echoAudio{out: out}
	e.line = newDelayLine(delay, echoAudioQueue, func(s msdk.PCM16Sample) {
		_ = out.WriteSample(s)
	})
	return e
}

func (e *echoAudio) String() string  { return "echoAudio(" + e.out.String() + ")" }
func (e *echoAudio) SampleRate() int { return e.out.SampleRate() }

func (e *echoAudio) WriteSample(s msdk.PCM16Sample) error {
	// The frame's buffer may be reused by the writer's caller.
	e.line.push(slices.Clone(s))
	return nil
}

func (e *echoAudio) Close() error {
	e.line.close()
	return nil
}

// echoVideo is the caller's video on its way back to them: packets are sent back on the same
// video port, delay later, with our SSRC and the payload type the caller receives.
type echoVideo struct {
	v    VideoPort
	line *delayLine[*rtp.Packet]
}

// echoVideoQueue holds the packets of echo_test.delay, up to a few Mbit/s.
const echoVideoQueue = 4096

func newEchoVideo(v VideoPort, delay time.Duration) *echoVideo {
	e := &echoVideo{v: v}
	e.line = newDelayLine(delay, echoVideoQueue, func(p *rtp.Packet) {
		_ = v.WriteRTP(&p.Header, p.Payload)
	})
	return e
}

func (e *echoVideo) WriteRTP(p *rtp.Packet) error {
	c := &rtp.Packet{Header: p.Header, Payload: slices.Clone(p.Payload)}
	c.Header.CSRC = slices.Clone(p.Header.CSRC)
	c.Header.Extensions = nil
	c.Header.Extension = false
	e.line.push(c)
	return nil
}

func (e *echoVideo) Close() error {
	e.line.close()
	return nil
}

// connectEchoVideo sends the caller's video back to them. sigKeyframe asks the caller for a
// keyframe through signalling (SIP INFO, H.245), for endpoints without RTCP feedback. It
// returns false when the call has no video.
func connectEchoVideo(log logger.Logger, v VideoPort, delay time.Duration, sigKeyframe func()) bool {
	if v == nil {
		return false
	}
	conf := v.Config()
	if conf == nil || !conf.PeerSends() || !conf.PeerReceives() {
		log.Infow("echo test without two-way video")
		return false
	}
	v.SetSignalingKeyframeRequest(sigKeyframe)
	// When the caller, as a receiver, asks for a keyframe, ask the caller, as a sender, for one.
	v.OnKeyframeRequest(v.RequestKeyframe)
	if old := v.WriteInboundVideoTo(newEchoVideo(v, delay)); old != nil {
		_ = old.Close()
	}
	log.Infow("echo test video looped back")
	return true
}

// echoBeep is the tone played before the echo starts: 400 ms at 1 kHz, at sampleRate.
func echoBeep(sampleRate int) []msdk.PCM16Sample {
	const (
		freq   = 1000.0
		amp    = 8000.0
		frames = 20 // 20 frames of 20 ms
	)
	n := sampleRate * int(mrtp.DefFrameDur) / int(time.Second)
	out := make([]msdk.PCM16Sample, frames)
	i := 0
	for f := range out {
		s := make(msdk.PCM16Sample, n)
		for j := range s {
			// Fade in and out over 10 ms, so the tone does not click.
			t := float64(i) / float64(sampleRate)
			env := math.Min(1, math.Min(t, float64(frames*n-i)/float64(sampleRate))/0.01)
			s[j] = int16(amp * env * math.Sin(2*math.Pi*freq*t))
			i++
		}
		out[f] = s
	}
	return out
}

// startEchoAudio plays the beep to the caller, then sends their audio back to them. Closing the
// media port stops it.
func startEchoAudio(ctx context.Context, log logger.Logger, media MediaPort, delay time.Duration) {
	out := media.GetOutboundAudioWriter()
	_ = msdk.PlayAudio[msdk.PCM16Sample](ctx, out, mrtp.DefFrameDur, echoBeep(out.SampleRate()))
	if ctx.Err() != nil {
		return
	}
	if old := media.WriteInboundAudioTo(newEchoAudio(out, delay)); old != nil {
		_ = old.Close()
	}
	log.Infow("echo test audio looped back", "delay", delay)
}

// echoDispatch is the dispatch of an echo test call: accepted, with no room.
func (c *inboundCall) echoDispatch() CallDispatch {
	return CallDispatch{
		Result:          DispatchAccept,
		MaxCallDuration: c.cm.conf.EchoTest.MaxDuration,
		MediaConfig:     &livekit.SIPMediaConfig{},
	}
}

// runEcho answers an echo test call and sends the caller's media back until either side ends
// it, or echo_test.max_duration passes.
func (c *inboundCall) runEcho(ctx context.Context, disp CallDispatch, sdpBody []byte, mediaTimeout time.Duration, expectingLateAnswer bool, conf *config.Config) error {
	release, ok := c.cm.acquireEcho()
	if !ok {
		c.log().Infow("too many echo test calls, rejected")
		c.cc.RespondAndDrop(sip.StatusBusyHere, "Echo test busy")
		c.closeWithTerm(ctx, stats.ClientError("echo-busy"))
		return nil
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, conf.EchoTest.MaxDuration)
	defer cancel()
	ok, ackTimeout, err := c.acceptCallAndWaitForMedia(ctx, disp, sdpBody, mediaTimeout, expectingLateAnswer)
	if !ok {
		return err // could be success if the caller hung up
	}
	c.state.Update(func(info *livekit.SIPCallInfo) {
		info.StartedAtNs = time.Now().UnixNano()
		info.CallStatus = livekit.SIPCallStatus_SCS_ACTIVE
	})
	c.state.EmitDialog(c.cc.Dialog())
	c.started.Break()
	c.log().Infow("echo test call answered")
	delay := conf.EchoTest.Delay
	connectEchoVideo(c.log(), c.media.Video(), delay, c.infoKeyframe)
	go startEchoAudio(ctx, c.log(), c.media, delay)

	var ackReceived <-chan struct{}
	if !expectingLateAnswer && !conf.Experimental.InboundWaitACK {
		ackReceived = c.cc.InviteACK()
	}
	return c.waitForCallEnd(ctx, ackReceived, ackTimeout, mediaTimeout)
}

// runEcho answers an H.323 echo test call and sends the caller's media back until either side
// ends it, or echo_test.max_duration passes.
func (h *h323Call) runEcho(ctx context.Context) error {
	defer h.mon.SessionDur()()
	cm := h.cm
	release, ok := cm.acquireEcho()
	if !ok {
		h.log.Infow("too many echo test calls, rejected")
		h.reject(-1, q931.CauseUserBusy, stats.ClientError("echo-busy"))
		return nil
	}
	defer release()
	mconf, err := newMediaConfig(&livekit.SIPMediaConfig{}, cm.conf.MediaTimeout)
	if err != nil {
		h.reject(-1, q931.CauseTemporaryFailure, stats.ServerError("media-config-error"))
		return err
	}
	codecs := h323AllowedCodecs(mconf.Codecs)
	if len(codecs) == 0 {
		h.reject(-1, q931.CauseTemporaryFailure, stats.ServerError("no-codecs"))
		return errors.New("no H.323 codec enabled")
	}
	mp, err := cm.newH323MediaPort(h.log, h.mon, &h.stats, mconf, videoOptions(cm.conf, nil))
	if err != nil {
		h.reject(h225.RCGatewayResources, q931.CauseTemporaryFailure, stats.ServerError("media-port"))
		return err
	}
	h.media = mp
	ctx, cancel := context.WithTimeout(ctx, cm.conf.EchoTest.MaxDuration)
	defer cancel()

	local, rtcp, err := cm.h323LocalMedia(mp)
	if err != nil {
		h.reject(h225.RCGatewayResources, q931.CauseTemporaryFailure, stats.ServerError("media-port"))
		return err
	}
	m, err := h.c.Answer(ctx, call.AnswerParams{LocalRTP: local, LocalRTCP: rtcp, Codecs: codecs, Video: cm.h323LocalVideo(mp)})
	if err == nil {
		err = cm.h323ConfigureMedia(h.log, mp, nil, m, local)
	}
	if err != nil {
		h.close(EndCall{Status: callMediaFailed, Term: stats.ClientError("media-negotiation")})
		return err
	}
	h.mon.InviteAccept()
	h.mon.CallStart()
	defer h.mon.CallEnd()
	defer h.mon.CallDur()()
	h.log.Infow("H.323 echo test call answered")

	delay := cm.conf.EchoTest.Delay
	go startEchoAudio(ctx, h.log, mp, delay)
	go func() {
		if h323NegotiateVideo(ctx, h.log, mp, h.c) {
			connectEchoVideo(h.log, mp.Video(), delay, h.c.RequestVideoFastUpdate)
		}
	}()

	for {
		select {
		case <-h.c.DTMF():
			// Digits are not used by the echo test.
		case <-h.c.Done():
			r := h.c.EndReason()
			h.close(EndCall{Status: CallHangup, Term: stats.ClientError(r.Reason), Reason: livekit.DisconnectReason_CLIENT_INITIATED})
			return nil
		case <-ctx.Done():
			h.close(EndCall{Status: CallHangup, Term: stats.Success("echo-test-done")})
			return nil
		case end := <-h.endCall:
			h.close(end)
			return nil
		case <-mp.MediaTimeout():
			h.log.Warnw("H.323 echo test media timeout", nil)
			h.close(EndCall{Status: callHangupMedia, Term: stats.ClientError("media-timeout")})
			return nil
		}
	}
}
