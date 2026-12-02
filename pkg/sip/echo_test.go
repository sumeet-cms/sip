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
	"math"
	"net"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"

	msdk "github.com/livekit/media-sdk"
	"github.com/livekit/media-sdk/g711"
	"github.com/livekit/sipgo/sip"

	"github.com/livekit/sip/pkg/config"
	"github.com/livekit/sip/pkg/h323/call"
	"github.com/livekit/sip/pkg/h323/h225"
	"github.com/livekit/sip/pkg/h323/h245"
	"github.com/livekit/sip/pkg/h323/q931"
)

var testEchoConf = config.EchoTestConfig{Number: "99999", Delay: 200 * time.Millisecond, MaxDuration: 10 * time.Second, MaxCalls: 1}

func TestDelayLineKeepsOrderAndDelay(t *testing.T) {
	type got struct {
		v  int
		at time.Time
	}
	var (
		mu  sync.Mutex
		out []got
	)
	const delay = 100 * time.Millisecond
	d := newDelayLine(delay, 16, func(v int) {
		mu.Lock()
		out = append(out, got{v, time.Now()})
		mu.Unlock()
	})
	defer d.close()
	start := time.Now()
	for i := range 5 {
		require.True(t, d.push(i))
		time.Sleep(10 * time.Millisecond)
	}
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(out) == 5
	}, 2*time.Second, 5*time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	for i, g := range out {
		require.Equal(t, i, g.v, "in order")
		require.GreaterOrEqual(t, g.at.Sub(start), delay+time.Duration(i)*10*time.Millisecond-5*time.Millisecond, "delayed")
	}
}

func TestDelayLineDropsWhenFullOrClosed(t *testing.T) {
	block := make(chan struct{})
	d := newDelayLine(0, 2, func(int) { <-block })
	defer close(block)
	pushed := 0
	for i := range 10 {
		if d.push(i) {
			pushed++
		}
	}
	require.Less(t, pushed, 10, "a full queue drops")
	d.close()
	require.False(t, d.push(1), "a closed line drops")
}

func TestEchoAudioClonesFrames(t *testing.T) {
	var (
		mu  sync.Mutex
		got []msdk.PCM16Sample
	)
	out := &funcPCMWriter{rate: 8000, fn: func(s msdk.PCM16Sample) {
		mu.Lock()
		got = append(got, s)
		mu.Unlock()
	}}
	e := newEchoAudio(out, 20*time.Millisecond)
	frame := msdk.PCM16Sample{1, 2, 3}
	require.NoError(t, e.WriteSample(frame))
	frame[0] = 99 // the caller reuses its buffer
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 1
	}, time.Second, 5*time.Millisecond)
	require.Equal(t, msdk.PCM16Sample{1, 2, 3}, got[0])
	require.Equal(t, 8000, e.SampleRate())
	require.NoError(t, e.Close())
	require.False(t, out.closed, "closing the echo does not close the media port's writer")
}

func TestEchoBeep(t *testing.T) {
	frames := echoBeep(16000)
	require.Len(t, frames, 20)
	require.Len(t, frames[0], 320)
	require.Less(t, math.Abs(float64(frames[0][0])), 1.0, "fades in")
	require.Greater(t, energy(frames[10]), 1000.0)
}

func TestAcquireEcho(t *testing.T) {
	cm := &callManager{conf: &config.Config{EchoTest: config.EchoTestConfig{Number: "99999", MaxCalls: 2}}}
	r1, ok := cm.acquireEcho()
	require.True(t, ok)
	r2, ok := cm.acquireEcho()
	require.True(t, ok)
	_, ok = cm.acquireEcho()
	require.False(t, ok, "full")
	r1()
	r1() // releasing twice frees one slot
	_, ok = cm.acquireEcho()
	require.True(t, ok)
	r2()
	require.True(t, cm.isEchoTest("99999"))
	require.False(t, cm.isEchoTest("9999"))
	cm.conf.EchoTest.Number = config.EchoTestOff
	require.False(t, cm.isEchoTest("off"))
}

type funcPCMWriter struct {
	rate   int
	fn     func(msdk.PCM16Sample)
	closed bool
}

func (w *funcPCMWriter) String() string  { return "funcPCMWriter" }
func (w *funcPCMWriter) SampleRate() int { return w.rate }
func (w *funcPCMWriter) WriteSample(s msdk.PCM16Sample) error {
	w.fn(s)
	return nil
}
func (w *funcPCMWriter) Close() error {
	w.closed = true
	return nil
}

func energy(s msdk.PCM16Sample) float64 {
	var sum float64
	for _, v := range s {
		sum += float64(v) * float64(v)
	}
	return math.Sqrt(sum / float64(max(len(s), 1)))
}

func dialEcho(t *testing.T, tt *h323Test, rtpAddr netip.AddrPort) *call.Caller {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := call.Dial(ctx, call.DialParams{
		Addr:       tt.l.Addr().String(),
		Calling:    []h225.AliasAddress{h225.DialedDigits("1001")},
		Called:     []h225.AliasAddress{h225.DialedDigits("99999")},
		EndpointID: "ep1",
		LocalRTP:   rtpAddr,
		LocalRTCP:  netip.AddrPortFrom(rtpAddr.Addr(), rtpAddr.Port()+1),
		Codecs:     []h245.Audio{{Codec: h245.G711Ulaw64k, Frames: 20}},
	})
	require.NoError(t, err)
	t.Cleanup(c.Hangup)
	return c
}

func withEchoTest(tt *h323Test) {
	tt.h.manager.conf.EchoTest = testEchoConf
}

// An H.323 endpoint that is not registered (and unregistered calls are off) dials the echo test:
// it hears a beep, then its own audio, delayed.
func TestH323EchoTest(t *testing.T) {
	tt := newH323Test(t, false, withEchoTest)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero})
	require.NoError(t, err)
	defer udp.Close()
	rtpAddr := netip.AddrPortFrom(tt.h.manager.sconf.MediaIP, uint16(udp.LocalAddr().(*net.UDPAddr).Port))

	caller := dialEcho(t, tt, rtpAddr)
	m, err := caller.Wait(ctx)
	require.NoError(t, err, "answered although not registered")
	answeredAt := time.Now()
	tt.mu.Lock()
	require.Empty(t, tt.dispatch, "no dispatch rules")
	tt.mu.Unlock()
	require.Empty(t, tt.rooms, "no room")

	// Everything the caller receives, with when it arrived.
	type rx struct {
		at     time.Time
		energy float64
	}
	var (
		mu  sync.Mutex
		got []rx
	)
	go func() {
		buf := make([]byte, 1500)
		for {
			_ = udp.SetReadDeadline(time.Now().Add(5 * time.Second))
			n, _, err := udp.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			var p rtp.Packet
			if p.Unmarshal(buf[:n]) != nil || p.PayloadType != 0 {
				continue
			}
			mu.Lock()
			got = append(got, rx{time.Now(), energy(g711.ULawSample(p.Payload).Decode())})
			mu.Unlock()
		}
	}()
	loud := func(from time.Time) int {
		mu.Lock()
		defer mu.Unlock()
		n := 0
		for _, r := range got {
			if r.at.After(from) && r.energy > 1000 {
				n++
			}
		}
		return n
	}

	// The beep comes first.
	require.Eventually(t, func() bool { return loud(answeredAt) >= 5 }, 3*time.Second, 20*time.Millisecond, "beep")
	time.Sleep(time.Second) // let the beep end

	// The caller speaks: a 400 Hz tone.
	tone := make(msdk.PCM16Sample, 160)
	for i := range tone {
		tone[i] = int16(8000 * math.Sin(2*math.Pi*400*float64(i)/8000))
	}
	var payload g711.ULawSample
	payload.Encode(tone)
	spokeAt := time.Now()
	for i := range 40 {
		pkt := &rtp.Packet{Header: rtp.Header{Version: 2, PayloadType: 0, SequenceNumber: uint16(i), Timestamp: uint32(160 * i), SSRC: 1234}, Payload: payload}
		b, err := pkt.Marshal()
		require.NoError(t, err)
		_, err = udp.WriteToUDPAddrPort(b, m.Remote)
		require.NoError(t, err)
		time.Sleep(20 * time.Millisecond)
	}
	require.Eventually(t, func() bool { return loud(spokeAt) >= 10 }, 3*time.Second, 20*time.Millisecond, "the caller's audio comes back")

	mu.Lock()
	var first time.Time
	for _, r := range got {
		if r.at.After(spokeAt) && r.energy > 1000 {
			first = r.at
			break
		}
	}
	mu.Unlock()
	require.GreaterOrEqual(t, first.Sub(spokeAt), testEchoConf.Delay-50*time.Millisecond, "after the echo delay")

	caller.Hangup()
	require.Eventually(t, func() bool { return tt.h.manager.ActiveCalls().Inbound == 0 && tt.h.manager.echoCalls.Load() == 0 },
		5*time.Second, 20*time.Millisecond)
}

// Echo test calls beyond echo_test.max_calls are answered busy.
func TestH323EchoTestBusy(t *testing.T) {
	tt := newH323Test(t, true, withEchoTest)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first := dialEcho(t, tt, netip.MustParseAddrPort("127.0.0.1:43000"))
	_, err := first.Wait(ctx)
	require.NoError(t, err)

	second := dialEcho(t, tt, netip.MustParseAddrPort("127.0.0.1:43010"))
	select {
	case <-second.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("second echo test call not refused")
	}
	require.EqualValues(t, q931.CauseUserBusy, second.Cause())
}

// A SIP call to the echo test is answered without trunk, dispatch or room, and its audio is
// looped back.
func TestSIPEchoTest(t *testing.T) {
	st := NewServiceTest(t, nil)
	st.Manager.conf.EchoTest = testEchoConf
	dispatched := false
	st.Manager.SetHandler(&TestHandler{
		DispatchCallFunc: func(ctx context.Context, info *CallInfo) CallDispatch {
			dispatched = true
			return CallDispatch{Result: DispatchNoRuleReject}
		},
	})

	c := newTestCall(st.TestUA, false)
	c.remoteUser = "99999"
	req, localSDP, err := c.Invite(nil)
	require.NoError(t, err)
	c.SetLocalSDP(localSDP)
	resp := st.TestUA.TransactionRequest(t, req, true)
	require.Equal(t, sip.StatusCode(200), resp.StatusCode, "the echo test answers")
	remoteTag, ok := resp.To().Params.Get("tag")
	require.True(t, ok)
	c.SetRemoteTag(LocalTag(remoteTag))
	c.SetRouteSet(resp, true)
	require.NoError(t, st.TestUA.Client.WriteRequest(sip.NewAckRequest(req, resp, nil)))

	st.Manager.cmu.RLock()
	ic, ok := st.Manager.byLocalTag[c.remoteTag]
	st.Manager.cmu.RUnlock()
	require.True(t, ok)
	require.True(t, ic.echo)
	require.False(t, dispatched, "no dispatch rules")
	require.Eventually(t, func() bool {
		ic.mmu.Lock()
		defer ic.mmu.Unlock()
		return ic.media != nil && strings.Contains(getMediaPort(t, ic.media).audioIn.String(), "echoAudio")
	}, 3*time.Second, 20*time.Millisecond, "the caller's audio is looped back")

	bye := c.NewRequest(sip.BYE)
	resp = st.TestUA.TransactionRequest(t, bye, true)
	require.Equal(t, sip.StatusCode(200), resp.StatusCode)
	require.Eventually(t, func() bool { return st.Manager.echoCalls.Load() == 0 }, 5*time.Second, 20*time.Millisecond)
}
