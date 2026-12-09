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

package call

import (
	"context"
	"net/netip"
	"time"

	"github.com/livekit/sip/pkg/h323/h245"
)

// H.264 video in H.245: one channel each way, negotiated next to audio and never blocking it.
//
// We open our channel once the remote's capability set says it receives H.264 and master/slave
// determination is done, in packetization mode 1 when it receives it (mode 0 otherwise, or when it
// refuses mode 1). Its channel is accepted when it carries H.264; others (H.263) are refused, and
// the call goes on without them. H.239 content channels are content.go's.

const (
	// videoChannel is the number of the logical channel we send video on (+1 when reopened).
	videoChannel = 201
	// videoPayloadType is the dynamic RTP payload type of the H.264 we send.
	videoPayloadType = 97
	// DefaultVideoGrace is how long video may take to settle once audio is up.
	DefaultVideoGrace = 10 * time.Second
)

// LocalVideo is our side of H.264 video.
type LocalVideo struct {
	RTP, RTCP netip.AddrPort
	// Receive is what we announce we receive.
	Receive h245.H264
	// Send caps what we send (profiles, level, bit rate), below what the remote receives.
	Send h245.H264
	// Prefer lists the H.241 profile bits we send, most preferred first. Empty means Baseline only.
	// Our channel carries the first one the remote receives (and Send.Profiles allows).
	Prefer []int
	// Content, when set, receives the remote's H.239 presentation; nil refuses it.
	Content *LocalContent
}

// VideoMedia is the negotiated video of a call.
type VideoMedia struct {
	// Sends reports that we send video (our channel was accepted), to Remote and RemoteRTCP.
	Sends bool
	// Receives reports that the remote sends us video (we accepted its channel).
	Receives   bool
	Remote     netip.AddrPort
	RemoteRTCP netip.AddrPort
	// SendPT and ReceivePT are the RTP payload types of each direction.
	SendPT    int
	ReceivePT int
	// PacketizationMode is the H.264 packetization mode of what we send.
	PacketizationMode int
	// PeerReceive is what the remote receives, which caps what we send.
	PeerReceive h245.H264
	// PeerSends is what the remote's channel carries.
	PeerSends h245.H264
	// Sent is what our channel carries: one profile, level and limits within PeerReceive.
	Sent h245.H264
	// MaxBitRate is the most we may send in bit/s: the remote's limits (0: none).
	MaxBitRate int
}

type videoState struct {
	ourChannel uint16
	ourMode    int
	ourSent    h245.H264
	retried    bool
	gaveUp     bool
	ourAck     *h245.OpenLogicalChannelAck
	remoteOLC  *h245.OpenLogicalChannel
	flowLimit  int
	lastRate   int // the send bit rate last reported to onBitRate
	settled    chan struct{}
}

func (s *h245Session) isVideoChannel(ch uint16) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return ch != 0 && ch == s.video.ourChannel
}

// remoteH264Locked is the H.264 capability of the remote's we send to, if its capability set
// lists any: the one with our most preferred profile (see pickRemoteH264).
func (s *h245Session) remoteH264Locked() (h245.H264, bool) {
	c, _, ok := s.pickRemoteH264Locked()
	return c, ok
}

// pickRemoteH264Locked chooses among the remote's H.264 capabilities: the first, in our order of
// preference, that receives a profile we send. It returns the capability and that profile's bit.
// A remote whose capabilities name no profile we prefer gets its first capability, in Baseline.
func (s *h245Session) pickRemoteH264Locked() (h245.H264, int, bool) {
	if s.remoteTCS == nil || len(s.remoteTCS.Video) == 0 {
		return h245.H264{}, 0, false
	}
	caps := s.remoteTCS.Video
	var (
		prefer  []int
		allowed = h245.H264ProfileBaseline
	)
	if s.local != nil && s.local.Video != nil {
		prefer = s.local.Video.Prefer
		if p := s.local.Video.Send.Profiles; p != 0 {
			allowed = p
		}
	}
	if len(prefer) == 0 {
		prefer = []int{h245.H264ProfileBaseline}
	}
	for _, bit := range prefer {
		if allowed&bit == 0 {
			continue
		}
		for _, c := range caps {
			if c.Profiles&bit != 0 {
				return c, bit, true
			}
		}
	}
	return caps[0], h245.H264ProfileBaseline, true
}

// maybeOpenVideoLocked opens our video channel once we know the remote receives H.264.
func (s *h245Session) maybeOpenVideoLocked() [][]byte {
	if s.local == nil || s.local.Video == nil || s.video.ourChannel != 0 || s.video.gaveUp || !s.msdDone {
		return nil
	}
	if _, ok := s.remoteH264Locked(); !ok {
		s.checkVideoSettledLocked()
		return nil
	}
	mode := 1
	if mode0, mode1, known := s.remoteTCS.H264PacketizationModes(); known && !mode1 && mode0 {
		mode = 0
	}
	return [][]byte{s.openVideoLocked(videoChannel, mode)}
}

// openVideoLocked opens our video channel: what we send, within what the remote receives.
func (s *h245Session) openVideoLocked(channel uint16, mode int) []byte {
	peer, profile, _ := s.pickRemoteH264Locked()
	if mode == 0 && profile != h245.H264ProfileBaseline {
		// Mode 0 endpoints are the oldest: keep to what all decode, if the remote receives it.
		for _, c := range s.remoteTCS.Video {
			if c.Profiles&h245.H264ProfileBaseline != 0 {
				peer, profile = c, h245.H264ProfileBaseline
				break
			}
		}
	}
	send := s.local.Video.Send
	send.Profiles = profile
	if peer.Level > 0 && peer.Level < send.Level {
		send.Level = peer.Level
	}
	if peer.MaxFS > 0 && (send.MaxFS == 0 || peer.MaxFS < send.MaxFS) {
		send.MaxFS = peer.MaxFS
	}
	if peer.MaxMBPS > 0 && (send.MaxMBPS == 0 || peer.MaxMBPS < send.MaxMBPS) {
		send.MaxMBPS = peer.MaxMBPS
	}
	if peer.MaxBitRate > 0 && (send.MaxBitRate == 0 || peer.MaxBitRate < send.MaxBitRate) {
		send.MaxBitRate = peer.MaxBitRate
	}
	s.video.ourChannel, s.video.ourMode, s.video.ourSent, s.video.ourAck = channel, mode, send, nil
	s.log.Debugw("opening our video channel", "channel", channel, "packetizationMode", mode, "h264", send.String())
	return h245.EncodeOLC(&h245.OpenLogicalChannel{
		Channel: channel,
		Forward: h245.DataType{Video: &h245.Video{H264: &send}},
		ForwardParams: &h245.ChannelParams{
			SessionID:           h245.VideoSession,
			MediaControlChannel: s.local.Video.RTCP,
			DynamicPayloadType:  videoPayloadType,
			MediaPacketization:  h245.H264Packetization(mode, videoPayloadType),
		},
	})
}

// onVideoOLC answers the remote's video channel: H.264 is accepted, anything else refused.
func (s *h245Session) onVideoOLC(o *h245.OpenLogicalChannel) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := o.Forward.Video
	if s.local == nil || s.local.Video == nil || v.H264 == nil || o.ForwardParams == nil {
		s.log.Infow("remote video channel refused", "channel", o.Channel, "kind", v.Kind, "h264", v.H264 != nil, "videoEnabled", s.local != nil && s.local.Video != nil)
		return [][]byte{h245.EncodeOLCReject(o.Channel, h245.OLCRejectDataTypeNotSupported)}
	}
	if s.video.remoteOLC != nil && s.video.remoteOLC.Channel != o.Channel {
		return [][]byte{h245.EncodeOLCReject(o.Channel, h245.OLCRejectUnspecified)}
	}
	s.video.remoteOLC = o
	s.log.Debugw("remote video channel accepted", "channel", o.Channel, "h264", v.H264.String())
	session := o.ForwardParams.SessionID
	if session == 0 {
		session = h245.VideoSession
	}
	s.checkVideoSettledLocked()
	return [][]byte{h245.EncodeOLCAck(&h245.OpenLogicalChannelAck{
		Channel:             o.Channel,
		SessionID:           session,
		MediaChannel:        s.local.Video.RTP,
		MediaControlChannel: s.local.Video.RTCP,
	})}
}

func (s *h245Session) onVideoOLCAck(a *h245.OpenLogicalChannelAck) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.video.ourAck = a
	s.log.Debugw("our video channel accepted", "channel", a.Channel, "remote", a.MediaChannel.String())
	s.checkVideoSettledLocked()
}

// onVideoOLCReject: refused in mode 1, we try mode 0 once; then we send no video.
func (s *h245Session) onVideoOLCReject(r *h245.OpenLogicalChannelReject) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.video.ourMode == 1 && !s.video.retried {
		s.video.retried = true
		s.log.Infow("remote refused our video channel in packetization mode 1, trying mode 0", "cause", r.Cause)
		return [][]byte{s.openVideoLocked(s.video.ourChannel+1, 0)}
	}
	s.log.Infow("remote refused our video channel", "cause", r.Cause)
	s.video.gaveUp = true
	s.checkVideoSettledLocked()
	return nil
}

func (s *h245Session) onFlowControl(channel uint16, fc *h245.FlowControl) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log.Debugw("flow control", "channel", channel, "maxBitRate", fc.MaxBitRate)
	if channel == s.video.ourChannel {
		s.video.flowLimit = fc.MaxBitRate
		s.bitRateChangedLocked()
	}
}

// bitRateChangedLocked tells onBitRate the most we may send now, if it changed: flow control or
// a new capability set after video started, which waitVideo's result no longer reflects.
// REQUIRES: s.mu held.
func (s *h245Session) bitRateChangedLocked() {
	if s.video.ourChannel == 0 {
		return
	}
	rate := s.sendBitRateLocked()
	if rate == s.video.lastRate {
		return
	}
	s.video.lastRate = rate
	if fn := s.onBitRate.Load(); fn != nil {
		f := *fn
		// The callback reaches the call's video, which must not run under s.mu. Calls may run in
		// any order, so each reports the latest rate.
		go func() {
			s.mu.Lock()
			r := s.video.lastRate
			s.mu.Unlock()
			f(r)
		}()
	}
}

// checkVideoSettledLocked closes settled once both directions are resolved.
func (s *h245Session) checkVideoSettledLocked() {
	ours := s.video.ourAck != nil || s.video.gaveUp
	if s.remoteTCS != nil && !s.remoteTCS.Partial && len(s.remoteTCS.Video) == 0 {
		ours = true // it receives no H.264
	}
	if !ours || s.video.remoteOLC == nil {
		return
	}
	select {
	case <-s.video.settled:
	default:
		close(s.video.settled)
	}
}

// waitVideo waits until video settles, at most grace, and returns what was agreed (nil: none).
func (s *h245Session) waitVideo(ctx context.Context, grace time.Duration) *VideoMedia {
	s.mu.Lock()
	enabled := s.local != nil && s.local.Video != nil
	s.mu.Unlock()
	if !enabled {
		return nil
	}
	t := time.NewTimer(grace)
	defer t.Stop()
	select {
	case <-s.video.settled:
	case <-t.C:
	case <-ctx.Done():
	}
	return s.videoMedia()
}

func (s *h245Session) videoMedia() *VideoMedia {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := &s.video
	m := &VideoMedia{
		Sends:             v.ourAck != nil && v.ourAck.MediaChannel.IsValid(),
		Receives:          v.remoteOLC != nil,
		SendPT:            videoPayloadType,
		PacketizationMode: v.ourMode,
	}
	if !m.Sends && !m.Receives {
		return nil
	}
	if peer, ok := s.remoteH264Locked(); ok {
		m.PeerReceive = peer
	}
	m.MaxBitRate = s.sendBitRateLocked()
	if m.Sends {
		m.Remote, m.RemoteRTCP = v.ourAck.MediaChannel, v.ourAck.MediaControlChannel
		m.Sent = v.ourSent
	}
	v.lastRate = m.MaxBitRate
	if o := v.remoteOLC; o != nil {
		m.PeerSends = *o.Forward.Video.H264
		p := o.ForwardParams
		m.ReceivePT = p.DynamicPayloadType
		if m.ReceivePT == 0 && p.MediaPacketization != nil && p.MediaPacketization.PayloadType >= 0 {
			m.ReceivePT = p.MediaPacketization.PayloadType
		}
		if m.ReceivePT == 0 {
			m.ReceivePT = videoPayloadType
		}
		if !m.RemoteRTCP.IsValid() {
			m.RemoteRTCP = p.MediaControlChannel
		}
		if m.PeerReceive.Level == 0 {
			m.PeerReceive = m.PeerSends // its capability set was not readable: assume it receives what it sends
		}
	}
	return m
}

// sendBitRateLocked is the most we may send in bit/s (0: no limit): our cap, within the remote's
// latest capabilities and its flow control. Not what our channel was opened with: a Poly sends a
// provisional capability set at 64 kbit/s, then its real one (2112 kbit/s) and a flow control
// command (2048 kbit/s) once our channel is open on the first.
// REQUIRES: s.mu held.
func (s *h245Session) sendBitRateLocked() int {
	v := &s.video
	rate := v.ourSent.MaxBitRate
	if s.local != nil && s.local.Video != nil {
		rate = s.local.Video.Send.MaxBitRate
		if peer, ok := s.remoteH264Locked(); ok && peer.MaxBitRate > 0 && (rate == 0 || peer.MaxBitRate < rate) {
			rate = peer.MaxBitRate
		}
	}
	if v.flowLimit > 0 && (rate == 0 || v.flowLimit < rate) {
		rate = v.flowLimit
	}
	return rate
}

// fastUpdate is the command asking the remote for a full picture on its channel, or nil.
func (s *h245Session) fastUpdate() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.video.remoteOLC == nil {
		return nil
	}
	return h245.EncodeVideoFastUpdate(s.video.remoteOLC.Channel)
}
