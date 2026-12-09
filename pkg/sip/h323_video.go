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
	"net/netip"
	"time"

	psdp "github.com/pion/sdp/v3"

	"github.com/livekit/protocol/logger"

	"github.com/livekit/sip/pkg/h323/call"
	"github.com/livekit/sip/pkg/h323/h245"
)

// H.323 video. The endpoint's video is negotiated in H.245 (pkg/h323/call) instead of SDP; the
// result is turned into the VideoConfig SIP video uses, and from there the video port, room
// publishing, speaker forwarding and the grid are SIP's. Keyframe requests go to the endpoint as
// H.245 fast update commands (and RTCP PLI), and its fast update commands reach the room as
// keyframe requests.

// h323VideoLevel is the H.264 level (level_idc) we receive from endpoints and send them at most:
// 4.0 (1080p30) or, with video.max_resolution 720p, 3.1 (720p30). The bit rate is capped by
// video.max_bitrate_kbps.
func h323VideoLevel(opts *VideoOptions) int {
	return int(opts.limits().Level)
}

// h323Profiles maps our codec preference to H.241 profile bits: the union, and the order.
func h323Profiles(opts *VideoOptions) (bits int, order []int) {
	for _, p := range opts.codecs() {
		var b int
		switch p {
		case H264ProfileHigh:
			b = h245.H264ProfileHigh
		case H264ProfileMain:
			b = h245.H264ProfileMain
		case H264ProfileSVC:
			continue // H.323 SVC (H.241 Annex G) is not negotiated yet
		default:
			b = h245.H264ProfileBaseline
		}
		bits |= b
		order = append(order, b)
	}
	return bits, order
}

// h323LocalVideo is our side of an H.323 call's video, or nil when the call has no video port
// (video disabled, or no port could be allocated).
func (cm *callManager) h323LocalVideo(media MediaPort) *call.LocalVideo {
	dv, ok := media.(DirectVideoPort)
	if !ok {
		return nil
	}
	port, opts, ok := dv.DirectVideo()
	if !ok {
		return nil
	}
	bitrate := opts.bitrateKbps() * 1000
	rtp := netip.AddrPortFrom(cm.sconf.MediaIP, uint16(port))
	profiles, prefer := h323Profiles(opts)
	level := h245.H241Level(h323VideoLevel(opts))
	lv := &call.LocalVideo{
		RTP:  rtp,
		RTCP: netip.AddrPortFrom(rtp.Addr(), rtp.Port()+1),
		Receive: h245.H264{
			// Endpoints send what they like best among these: the room takes any profile as is.
			Profiles:   profiles | h245.H264ProfileBaseline,
			Level:      level,
			MaxBitRate: bitrate,
		},
		Send: h245.H264{
			Profiles:   profiles,
			Level:      level,
			MaxBitRate: bitrate,
		},
		Prefer: prefer,
	}
	if cm, ok := media.(contentMedia); ok && cm.Content() != nil {
		// H.239: the endpoint's presentation, on the content port.
		cp := cm.Content()
		crtp := netip.AddrPortFrom(rtp.Addr(), uint16(cp.Video().Port()))
		lv.Content = &call.LocalContent{
			RTP:  crtp,
			RTCP: netip.AddrPortFrom(crtp.Addr(), crtp.Port()+1),
			Receive: h245.H264{
				Profiles:   profiles | h245.H264ProfileBaseline,
				Level:      level,
				MaxBitRate: cp.opts.MaxBitrateKbps * 1000,
			},
		}
	}
	return lv
}

// h323ContentConfig is the VideoConfig of an H.323 endpoint's presentation channel: receive only.
func h323ContentConfig(m *call.ContentMedia) *VideoConfig {
	return &VideoConfig{
		PayloadType:        uint8(m.PayloadType),
		ReceivePayloadType: uint8(m.PayloadType),
		Params: H264Params{
			ProfileLevelID:    m.H264.ProfileLevelID(),
			PacketizationMode: 1,
			MaxFS:             m.H264.MaxFS,
			MaxMBPS:           m.H264.MaxMBPS,
		},
		RemoteRTCP:    m.RemoteRTCP,
		PeerDirection: psdp.DirectionSendOnly,
	}
}

// h323Content is the content side of an H.323 call (H.239).
type h323Content interface {
	OnContent(fn func(m *call.ContentMedia, shared bool))
	RequestContentFastUpdate()
}

// h323FollowContent starts and stops the media port's presentation stream as the endpoint
// shares, and asks for its keyframes with H.245 fast updates. Set it up before answering, so a
// share that starts with the call is not missed; the room side is callContent's.
func h323FollowContent(log logger.Logger, media MediaPort, c h323Content) {
	m, ok := media.(contentMedia)
	if !ok || m.Content() == nil {
		return
	}
	cp := m.Content()
	cp.Video().SetSignalingKeyframeRequest(c.RequestContentFastUpdate)
	c.OnContent(func(cm *call.ContentMedia, shared bool) {
		if shared {
			if err := cp.startDirect(h323ContentConfig(cm)); err != nil {
				log.Warnw("cannot start the H.323 presentation stream", err)
				return
			}
			log.Infow("H.323 endpoint shares content", "channel", cm.Channel, "payloadType", cm.PayloadType, "h264", cm.H264.String())
		}
		cp.SetFloor(shared)
	})
}

// h323VideoConfig is the VideoConfig of negotiated H.323 video.
func h323VideoConfig(vm *call.VideoMedia) *VideoConfig {
	if vm == nil || !vm.Sends && !vm.Receives {
		return nil
	}
	// What we send is what our channel was opened with: its one profile, and the level and limits
	// lowered to the remote's. Without our channel, the remote's capability stands in.
	sent := vm.PeerReceive
	if vm.Sends && vm.Sent.Profiles != 0 {
		sent = vm.Sent
	}
	conf := &VideoConfig{
		PayloadType:        uint8(vm.SendPT),
		ReceivePayloadType: uint8(vm.ReceivePT),
		Params: H264Params{
			ProfileLevelID:    sent.ProfileLevelID(),
			PacketizationMode: vm.PacketizationMode,
			MaxFS:             sent.MaxFS,
			MaxMBPS:           sent.MaxMBPS,
		},
		Remote:      vm.Remote,
		RemoteRTCP:  vm.RemoteRTCP,
		PeerBitrate: uint64(max(vm.MaxBitRate, 0)),
	}
	switch {
	case vm.Sends && vm.Receives:
		conf.PeerDirection = psdp.DirectionSendRecv
	case vm.Receives: // the endpoint only sends
		conf.PeerDirection = psdp.DirectionSendOnly
	default: // the endpoint only receives
		conf.PeerDirection = psdp.DirectionRecvOnly
	}
	return conf
}

// h323Video is the video side of an H.323 call, answering or calling.
type h323Video interface {
	Video(ctx context.Context, grace time.Duration) *call.VideoMedia
	RequestVideoFastUpdate()
	OnVideoFastUpdate(fn func())
	OnVideoBitRate(fn func(bps int))
}

// h323StartVideo waits for the call's video to be negotiated, then connects it to the room as
// SIP video is: published, and room video sent back forwarded or composed. Video problems never
// end the call. Run it once the call's audio is connected to the room.
func h323StartVideo(ctx context.Context, log logger.Logger, media MediaPort, room RoomInterface, cv *callVideo, c h323Video) {
	if !h323NegotiateVideo(ctx, log, media, c) {
		return
	}
	cv.connect(log, media, room, c.RequestVideoFastUpdate)
}

// h323NegotiateVideo waits for the call's video to be negotiated and starts the media port's
// video stream, with H.245 fast update requests from the endpoint taken as keyframe requests.
// It returns false when the call has no video.
func h323NegotiateVideo(ctx context.Context, log logger.Logger, media MediaPort, c h323Video) bool {
	dv, ok := media.(DirectVideoPort)
	if !ok {
		return false
	}
	if _, _, ok := dv.DirectVideo(); !ok {
		return false
	}
	vm := c.Video(ctx, call.DefaultVideoGrace)
	if ctx.Err() != nil {
		return false // the call ended
	}
	conf := h323VideoConfig(vm)
	if conf == nil {
		log.Infow("H.323 call without video")
		return false
	}
	if err := dv.ConfigureDirectVideo(conf); err != nil {
		log.Warnw("cannot start H.323 video, continuing audio-only", err)
		return false
	}
	log.Infow("H.323 video",
		"sends", vm.Sends, "receives", vm.Receives,
		"peerReceives", vm.PeerReceive.String(), "peerSends", vm.PeerSends.String(),
		"sent", vm.Sent.String(), "packetizationMode", vm.PacketizationMode, "maxBitRate", vm.MaxBitRate)
	c.OnVideoFastUpdate(func() {
		if v := media.Video(); v != nil {
			v.KeyframeRequested()
		}
	})
	// Flow control and new capability sets after this point lower (or raise) what we send.
	c.OnVideoBitRate(func(bps int) {
		if v := media.Video(); v != nil {
			log.Infow("H.323 endpoint changed the video bit rate we may send", "bps", bps)
			v.LimitBitrate("h245", bps/1000)
		}
	})
	return true
}
