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
	"net/netip"

	"github.com/livekit/sip/pkg/h323/h245"
)

// Content (H.239): the endpoint's presentation, received on a second video channel.
//
// With LocalVideo.Content set, our capability set announces H.239 control and H.264 in the
// presentation role. The endpoint asks for the presentation token (granted at once) and opens a
// channel in that role (accepted). It shares while that channel is open, until it releases the
// token or closes the channel. We never send content, nor ask for the token.

// LocalContent is our side of H.239 content: where the endpoint sends its presentation.
type LocalContent struct {
	RTP, RTCP netip.AddrPort
	// Receive is the H.264 we announce we receive in the presentation role.
	Receive h245.H264
}

// ContentMedia is the endpoint's presentation channel.
type ContentMedia struct {
	// RemoteRTCP is where to send RTCP (receiver reports) for it, when known.
	RemoteRTCP netip.AddrPort
	// PayloadType is its RTP payload type.
	PayloadType int
	// H264 is what the channel carries.
	H264 h245.H264
	// Channel is its logical channel number.
	Channel uint16
}

type contentState struct {
	remoteOLC *h245.OpenLogicalChannel
	token     bool // the endpoint holds the presentation token
	shared    bool // last reported to onContent
}

func (s *h245Session) contentEnabledLocked() bool {
	return s.local != nil && s.local.Video != nil && s.local.Video.Content != nil
}

// onContentOLC answers a channel in an H.239 role: H.264 presentation is accepted when content
// is enabled; anything else is refused, and the call goes on without it.
func (s *h245Session) onContentOLC(o *h245.OpenLogicalChannel) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := o.Forward.Video
	if !s.contentEnabledLocked() || !v.Presentation() || o.ForwardParams == nil {
		s.log.Infow("remote content channel refused", "channel", o.Channel, "role", v.Role, "h264", v.H264 != nil, "contentEnabled", s.contentEnabledLocked())
		return [][]byte{h245.EncodeOLCReject(o.Channel, h245.OLCRejectDataTypeNotSupported)}
	}
	if cur := s.content.remoteOLC; cur != nil && cur.Channel != o.Channel {
		return [][]byte{h245.EncodeOLCReject(o.Channel, h245.OLCRejectUnspecified)}
	}
	s.content.remoteOLC = o
	s.log.Infow("remote content channel accepted", "channel", o.Channel, "session", o.ForwardParams.SessionID, "h264", v.H264.String())
	// An endpoint may open the channel without asking for the token: the open channel is its
	// share. A token release ends it either way.
	s.content.token = true
	s.contentChangedLocked()
	lc := s.local.Video.Content
	return [][]byte{h245.EncodeOLCAck(&h245.OpenLogicalChannelAck{
		Channel:             o.Channel,
		SessionID:           o.ForwardParams.SessionID,
		MediaChannel:        lc.RTP,
		MediaControlChannel: lc.RTCP,
	})}
}

// onContentCLC forgets the presentation channel when the endpoint closes it.
func (s *h245Session) onContentCLC(channel uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o := s.content.remoteOLC; o == nil || o.Channel != channel {
		return
	}
	s.content.remoteOLC = nil
	s.log.Infow("remote content channel closed", "channel", channel)
	s.contentChangedLocked()
}

// onH239 answers H.239 messages. It reports false for messages that are not H.239.
func (s *h245Session) onH239(m *h245.Message) ([][]byte, bool) {
	g := m.Generic
	if !g.IsH239() {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	label := uint16(g.Params[h245.H239ParamTerminalLabel])
	channel := uint16(g.Params[h245.H239ParamChannelID])
	enabled := s.contentEnabledLocked()
	switch {
	case m.Kind == h245.Request && g.SubMessage == h245.H239TokenRequest:
		s.log.Infow("presentation token requested", "channel", channel, "granted", enabled)
		if enabled {
			s.content.token = true
			s.contentChangedLocked()
		}
		return [][]byte{h245.EncodeH239TokenResponse(label, channel, enabled)}, true
	case m.Kind == h245.Request && g.SubMessage == h245.H239FlowControlReleaseRequest:
		return [][]byte{h245.EncodeH239FlowControlReleaseResponse(channel, enabled)}, true
	case m.Kind == h245.Command && g.SubMessage == h245.H239TokenRelease:
		s.log.Infow("presentation token released", "channel", channel)
		s.content.token = false
		s.contentChangedLocked()
		return nil, true
	case m.Kind == h245.Indication:
		return nil, true // presentationTokenIndicateOwner: nothing to do
	case m.Kind == h245.Request:
		return nil, false // FunctionNotUnderstood
	}
	return nil, true
}

// contentChangedLocked reports the presentation to onContent when sharing starts or stops.
// REQUIRES: s.mu held.
func (s *h245Session) contentChangedLocked() {
	shared := s.content.token && s.content.remoteOLC != nil
	if shared == s.content.shared {
		return
	}
	s.content.shared = shared
	var cm *ContentMedia
	if shared {
		cm = contentMediaOf(s.content.remoteOLC)
	}
	fn := s.onContent.Load()
	if fn == nil {
		return
	}
	f := *fn
	// Reported in order, off s.mu: the callback reaches the room.
	s.contentEvents = append(s.contentEvents, contentEvent{cm, shared})
	if s.contentRunning {
		return
	}
	s.contentRunning = true
	go func() {
		for {
			s.mu.Lock()
			if len(s.contentEvents) == 0 {
				s.contentRunning = false
				s.mu.Unlock()
				return
			}
			e := s.contentEvents[0]
			s.contentEvents = s.contentEvents[1:]
			s.mu.Unlock()
			f(e.media, e.shared)
		}
	}()
}

type contentEvent struct {
	media  *ContentMedia
	shared bool
}

func contentMediaOf(o *h245.OpenLogicalChannel) *ContentMedia {
	p := o.ForwardParams
	cm := &ContentMedia{H264: *o.Forward.Video.H264, Channel: o.Channel, RemoteRTCP: p.MediaControlChannel}
	cm.PayloadType = p.DynamicPayloadType
	if cm.PayloadType == 0 && p.MediaPacketization != nil && p.MediaPacketization.PayloadType >= 0 {
		cm.PayloadType = p.MediaPacketization.PayloadType
	}
	if cm.PayloadType == 0 {
		cm.PayloadType = videoPayloadType
	}
	return cm
}

// contentFastUpdate is the command asking the endpoint for a full picture on its presentation
// channel, or nil.
func (s *h245Session) contentFastUpdate() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.content.remoteOLC == nil {
		return nil
	}
	return h245.EncodeVideoFastUpdate(s.content.remoteOLC.Channel)
}
