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
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	psdp "github.com/pion/sdp/v3"

	msdk "github.com/livekit/media-sdk"
	"github.com/livekit/media-sdk/sdp"
	"github.com/livekit/media-sdk/srtp"

	"github.com/livekit/sip/pkg/videomix"
)

const (
	h264ClockRate = 90000
	// Our offered payload types. Any dynamic type works; 96 and 97 (Constrained Baseline) match
	// common SIP endpoints and are kept as they were before High and Main were offered.
	videoPTMode1     = 96  // Constrained Baseline, packetization mode 1
	videoPTMode0     = 97  // Constrained Baseline, packetization mode 0
	videoPTHighMode1 = 98  // High, packetization mode 1
	videoPTMainMode1 = 100 // Main, packetization mode 1
	videoPTSVCMode1  = 102 // H264-SVC (RFC 6190), packetization mode 1
	// Constrained Baseline, level 3.1: the profile browsers and LiveKit use by default (RFC 6184 §8.1).
	defaultProfileLevelID = "42e01f"

	// defaultVideoBitrateKbps is video.max_bitrate_kbps's default: enough for 1080p (whose tier
	// starts at 2500 kbps), or with max_resolution 720p, for 720p.
	defaultVideoBitrateKbps     = 4096
	defaultVideoBitrateKbps720p = 2048
)

var errNoCommonVideoCodec = errors.New("no common video codec")

// VideoOptions enables SIP video on a media port. A nil *VideoOptions means audio only.
type VideoOptions struct {
	// MaxBitrateKbps is the bitrate we ask the peer to send at most (b=AS / b=TIAS).
	MaxBitrateKbps int
	// ReportInterval between RTCP reports. Zero uses the rtcp package default.
	ReportInterval time.Duration
	// KeyframeMinInterval rate-limits keyframe requests to the peer. Zero uses the rtcp package default.
	KeyframeMinInterval time.Duration
	// Layout selects forwarded or composed room video; see config.VideoConfig.Layout.
	Layout VideoLayout
	// Mixer configures composed video.
	Mixer videomix.Config
	// Codecs is the H.264 profiles we accept, most preferred first. Empty means all, High first.
	Codecs []H264Profile
	// MaxResolution is the largest picture we accept and send. Zero means 1080p.
	MaxResolution VideoResolution
	// Adaptation turns on the per-endpoint bitrate and resolution controller.
	Adaptation bool
	// Max1080pOutputs caps the 1080p grid encodes of a node (negative: none).
	Max1080pOutputs int
	// Content, when set, accepts the peer's presentation stream (a=content:slides) with its BFCP
	// floor control, and publishes it to the room as a screen share. Nil declines both lines.
	Content *ContentOptions
}

// ContentOptions enables content sharing (BFCP and a presentation video stream) on a call.
type ContentOptions struct {
	// MaxBitrateKbps is the most content bitrate we ask the peer to send (b=AS / b=TIAS).
	MaxBitrateKbps int
	// UDP and TCP are the BFCP transports we accept.
	UDP, TCP bool
}

// H264Profile is a class of H.264 profiles, as far as decoding goes: Constrained Baseline streams
// decode everywhere, Main streams need a Main (or High) decoder, High streams a High decoder.
type H264Profile string

const (
	H264ProfileHigh     H264Profile = "h264-high"
	H264ProfileMain     H264Profile = "h264-main"
	H264ProfileBaseline H264Profile = "h264-baseline"
	// H264ProfileSVC accepts H.264 SVC (RFC 6190 "H264-SVC"). It is not a decoder class: only the
	// AVC base layer is used, and an SVC format's ProfileClass is its base layer's.
	H264ProfileSVC H264Profile = "h264-svc"
)

var defaultVideoCodecs = []H264Profile{H264ProfileHigh, H264ProfileMain, H264ProfileBaseline}

// codecs returns the accepted profiles, most preferred first.
func (o *VideoOptions) codecs() []H264Profile {
	if o == nil || len(o.Codecs) == 0 {
		return defaultVideoCodecs
	}
	return o.Codecs
}

// limits returns the receive limits we declare.
func (o *VideoOptions) limits() videoLimits {
	if o == nil {
		return limitsFor("")
	}
	return limitsFor(o.MaxResolution)
}

// VideoResolution is a picture size class: "1080p" or "720p".
type VideoResolution string

const (
	VideoResolution1080p VideoResolution = "1080p"
	VideoResolution720p  VideoResolution = "720p"
)

// videoLimits are the H.264 receive limits for a resolution (RFC 6184 §8.1, H.264 Table A-1).
type videoLimits struct {
	Level   byte // level_idc
	MaxFS   int  // macroblocks per frame
	MaxMBPS int  // macroblocks per second
}

// limitsFor returns the limits of a resolution at 30 fps; zero is 1080p.
func limitsFor(r VideoResolution) videoLimits {
	if r == VideoResolution720p {
		return videoLimits{Level: 0x1f, MaxFS: 3600, MaxMBPS: 108000} // level 3.1: 1280x720 30 fps
	}
	return videoLimits{Level: 0x28, MaxFS: 8160, MaxMBPS: 244800} // level 4.0: 1920x1080 30 fps
}

// VideoLayout is what SIP endpoints see of the room.
type VideoLayout string

const (
	VideoLayoutSpeaker VideoLayout = "speaker"
	VideoLayoutGrid    VideoLayout = "grid"
	// VideoLayoutAuto, the default, forwards the other side's camera in a 1:1 call (SIP, H.323 or
	// WebRTC) and sends the grid while 3 or more people are in the room.
	VideoLayoutAuto VideoLayout = "auto"
)

func (o *VideoOptions) bitrateKbps() int {
	if o != nil && o.MaxBitrateKbps > 0 {
		return o.MaxBitrateKbps
	}
	if o != nil && o.MaxResolution == VideoResolution720p {
		return defaultVideoBitrateKbps720p
	}
	return defaultVideoBitrateKbps
}

// H264Params are the RFC 6184 §8.1 fmtp parameters of an H.264 payload type.
type H264Params struct {
	ProfileLevelID     string // 6 hex digits; "420010" if absent (RFC 6184 §8.1)
	PacketizationMode  int
	LevelAsymmetry     bool
	MaxMBPS            int
	MaxFS              int
	MaxBR              int // kbps (in units of 1000 bits/s for Baseline, RFC 6184)
	SPropParameterSets [][]byte
	// SVC marks an RFC 6190 H264-SVC payload type. Its profile-level-id names an SVC profile.
	SVC bool
	// MSTMode is RFC 6190's mst-mode: set when the layers are split over several RTP sessions.
	MSTMode string
}

// encodingName is the rtpmap encoding name of the format.
func (p H264Params) encodingName() string {
	if p.SVC {
		return "H264-SVC"
	}
	return "H264"
}

// Profile returns profile_idc and the constraint flags byte.
func (p H264Params) Profile() (idc, constraints byte) {
	b, err := hex.DecodeString(p.ProfileLevelID)
	if err != nil || len(b) != 3 {
		return 0x42, 0
	}
	return b[0], b[1]
}

// Level returns level_idc.
func (p H264Params) Level() byte {
	b, err := hex.DecodeString(p.ProfileLevelID)
	if err != nil || len(b) != 3 {
		return 0x0a // level 1.0, RFC 6184 default
	}
	return b[2]
}

// IsBaselineCompatible reports whether the stream can be decoded by a Constrained Baseline decoder,
// which is what every browser and SIP endpoint supports. RFC 6184 Table 5: Constrained Baseline is
// 42 (with constraint_set1; plain Baseline is taken as it, as endpoints mean it), 4D with
// constraint_set0, or 58 with constraint_set0 and constraint_set1.
func (p H264Params) IsBaselineCompatible() bool {
	idc, cons := p.Profile()
	switch idc {
	case 0x42:
		return true
	case 0x53:
		// Scalable Baseline (and Scalable Constrained Baseline): the base layer is Constrained
		// Baseline (H.264 G.10.1.1), and that is all we use or send.
		return true
	case 0x4d:
		return cons&0x80 != 0
	case 0x58:
		return cons&0xc0 == 0xc0
	}
	return false
}

// ProfileClass returns the class of decoder the stream needs.
func (p H264Params) ProfileClass() H264Profile {
	if p.IsBaselineCompatible() {
		return H264ProfileBaseline
	}
	idc, _ := p.Profile()
	switch idc {
	case 0x4d, 0x58: // Main; Extended (rare) is closest to it
		return H264ProfileMain
	}
	// 0x64 High and the High 10/4:2:2/4:4:4 family; 0x56 Scalable High, whose base layer is High
	// (Scalable Constrained High's is Constrained High, which a High decoder takes too).
	return H264ProfileHigh
}

// decodes reports whether a decoder for profile class p decodes a stream of class stream:
// High decoders take Main and Constrained Baseline, Main decoders take Constrained Baseline.
func (p H264Profile) decodes(stream H264Profile) bool {
	rank := func(x H264Profile) int {
		switch x {
		case H264ProfileHigh:
			return 2
		case H264ProfileMain:
			return 1
		}
		return 0
	}
	return rank(stream) <= rank(p)
}

// profileLevelID returns an RFC 6184 profile-level-id for a profile class and level.
func profileLevelID(p H264Profile, level byte) string {
	switch p {
	case H264ProfileHigh:
		return fmt.Sprintf("6400%02x", level)
	case H264ProfileMain:
		return fmt.Sprintf("4d00%02x", level)
	case H264ProfileSVC:
		return fmt.Sprintf("5600%02x", level) // Scalable High: we decode a High base layer
	}
	return fmt.Sprintf("42e0%02x", level)
}

func parseH264Fmtp(s string) H264Params {
	p := H264Params{ProfileLevelID: "420010"}
	for _, kv := range strings.Split(s, ";") {
		kv = strings.TrimSpace(kv)
		k, v, _ := strings.Cut(kv, "=")
		k = strings.ToLower(strings.TrimSpace(k))
		v = strings.TrimSpace(v)
		switch k {
		case "profile-level-id":
			if len(v) == 6 {
				p.ProfileLevelID = strings.ToLower(v)
			}
		case "packetization-mode":
			p.PacketizationMode, _ = strconv.Atoi(v)
		case "level-asymmetry-allowed":
			p.LevelAsymmetry = v == "1"
		case "max-mbps":
			p.MaxMBPS, _ = strconv.Atoi(v)
		case "max-fs":
			p.MaxFS, _ = strconv.Atoi(v)
		case "max-br":
			p.MaxBR, _ = strconv.Atoi(v)
		case "mst-mode":
			p.MSTMode = strings.ToUpper(v)
		case "sprop-parameter-sets":
			for _, ps := range strings.Split(v, ",") {
				if b, err := base64.StdEncoding.DecodeString(ps); err == nil && len(b) > 0 {
					p.SPropParameterSets = append(p.SPropParameterSets, b)
				}
			}
		}
	}
	return p
}

// VideoFeedback lists the RTCP feedback messages negotiated with a=rtcp-fb (RFC 4585, RFC 5104).
type VideoFeedback struct {
	PLI   bool // nack pli
	FIR   bool // ccm fir
	NACK  bool // nack
	TMMBR bool // ccm tmmbr
}

// VideoConfig is the negotiated video stream of a call.
type VideoConfig struct {
	PayloadType uint8
	// ReceivePayloadType is the payload type the peer sends, when it differs from PayloadType
	// (H.323 lets each direction choose its own); 0 when the same.
	ReceivePayloadType uint8
	// AltReceivePayloadType is a second payload type taken as the peer's video; 0 when none.
	// It is set when a SIP answer renumbered H.264 (RFC 3264 only says SHOULD keep the offer's
	// numbers): RFC 3264 has the peer send with our offered number, but answerers like Zoom's
	// send with their own, so both are read.
	AltReceivePayloadType uint8
	// Params is what the peer declared for the payload type: its receive capabilities, which cap what we send.
	Params   H264Params
	Feedback VideoFeedback
	RTCPMux  bool
	// Remote RTP and RTCP destinations.
	Remote     netip.AddrPort
	RemoteRTCP netip.AddrPort
	// PeerBitrate is the peer's b=TIAS (or b=AS) in bits/s: the most we should send. Zero if not given.
	PeerBitrate uint64
	// PeerDirection is the peer's direction for the stream.
	PeerDirection psdp.Direction
	Crypto        *srtp.Config
}

// receivePT is the payload type of the video the peer sends.
func (c *VideoConfig) receivePT() uint8 {
	if c.ReceivePayloadType != 0 {
		return c.ReceivePayloadType
	}
	return c.PayloadType
}

// PeerSends reports whether the peer sends us video.
func (c *VideoConfig) PeerSends() bool {
	return c.PeerDirection == psdp.DirectionSendRecv || c.PeerDirection == psdp.DirectionSendOnly
}

// PeerReceives reports whether the peer wants video from us.
func (c *VideoConfig) PeerReceives() bool {
	return c.PeerDirection == psdp.DirectionSendRecv || c.PeerDirection == psdp.DirectionRecvOnly
}

// isMainVideo reports whether m is a camera ("main") video stream, as opposed to presentation (RFC 4796).
func isMainVideo(m *psdp.MediaDescription) bool {
	if m.MediaName.Media != "video" {
		return false
	}
	content, ok := m.Attribute("content")
	return !ok || strings.Contains(content, "main")
}

// isRTPProto reports whether the transport is RTP/AVP, RTP/SAVP, RTP/AVPF or RTP/SAVPF.
func isRTPProto(protos []string) (ok, secure bool) {
	if len(protos) != 2 || protos[0] != "RTP" {
		return false, false
	}
	switch protos[1] {
	case "AVP", "AVPF":
		return true, false
	case "SAVP", "SAVPF":
		return true, true
	}
	return false, false
}

type h264Format struct {
	pt     uint8
	params H264Params
}

// videoMedia is the parsed peer side of an m=video line.
type videoMedia struct {
	formats   []h264Format        // in m-line order, H.264 only
	fb        map[string][]string // payload type or "*" -> feedback types
	rtcpMux   bool
	rtcpPort  int
	rtcpAddr  netip.Addr
	bitrate   uint64
	crypto    []srtp.Profile
	direction psdp.Direction
	secure    bool
}

func parseVideoMedia(sess *psdp.SessionDescription, m *psdp.MediaDescription) (*videoMedia, error) {
	ok, secure := isRTPProto(m.MediaName.Protos)
	if !ok {
		return nil, fmt.Errorf("unsupported video transport %q", strings.Join(m.MediaName.Protos, "/"))
	}
	v := &videoMedia{fb: make(map[string][]string), secure: secure, direction: psdp.DirectionSendRecv}

	names := make(map[string]string) // pt -> encoding name
	fmtps := make(map[string]string)
	for _, a := range m.Attributes {
		switch a.Key {
		case "rtpmap":
			pt, enc, _ := strings.Cut(a.Value, " ")
			name, rate, _ := strings.Cut(enc, "/")
			if rate == strconv.Itoa(h264ClockRate) {
				names[pt] = strings.ToUpper(strings.TrimSpace(name))
			}
		case "fmtp":
			pt, params, _ := strings.Cut(a.Value, " ")
			fmtps[pt] = params
		case "rtcp-fb":
			pt, typ, _ := strings.Cut(a.Value, " ")
			v.fb[pt] = append(v.fb[pt], strings.ToLower(strings.TrimSpace(typ)))
		case "rtcp-mux":
			v.rtcpMux = true
		case "rtcp":
			// RFC 3605: a=rtcp:<port> [IN IP4 <addr>]
			f := strings.Fields(a.Value)
			if len(f) > 0 {
				v.rtcpPort, _ = strconv.Atoi(f[0])
			}
			if len(f) == 4 {
				v.rtcpAddr, _ = netip.ParseAddr(f[3])
			}
		case "sendrecv", "sendonly", "recvonly", "inactive":
			v.direction, _ = psdp.NewDirection(a.Key)
		}
	}
	for _, f := range m.MediaName.Formats {
		svc := names[f] == "H264-SVC"
		if names[f] != "H264" && !svc {
			continue
		}
		pt, err := strconv.Atoi(f)
		if err != nil || pt < 0 || pt > 127 {
			continue
		}
		params := parseH264Fmtp(fmtps[f])
		params.SVC = svc
		v.formats = append(v.formats, h264Format{pt: uint8(pt), params: params})
	}
	v.bitrate = mediaBitrate(sess, m)

	// Reuse the media-sdk parser for a=crypto (RFC 4568).
	md, err := sdp.ParseMediaWith(msdk.GlobalCodecs(), m)
	if err != nil {
		return nil, err
	}
	v.crypto = md.CryptoProfiles
	return v, nil
}

// mediaBitrate returns the m-line bandwidth in bits/s: b=TIAS (RFC 3890), else b=AS.
func mediaBitrate(sess *psdp.SessionDescription, m *psdp.MediaDescription) uint64 {
	var as uint64
	for _, b := range m.Bandwidth {
		switch strings.ToUpper(b.Type) {
		case "TIAS":
			return b.Bandwidth
		case "AS":
			as = b.Bandwidth * 1000
		}
	}
	return as
}

func (v *videoMedia) feedbackFor(pt uint8) VideoFeedback {
	var fb VideoFeedback
	for _, key := range []string{"*", strconv.Itoa(int(pt))} {
		for _, typ := range v.fb[key] {
			switch typ {
			case "nack pli":
				fb.PLI = true
			case "ccm fir":
				fb.FIR = true
			case "nack":
				fb.NACK = true
			case "ccm tmmbr":
				fb.TMMBR = true
			}
		}
	}
	return fb
}

// selectH264 picks the payload type to use from the peer's formats, by our preference.
// Packetization mode 1 goes first (Cisco and Poly offer both; only mode 1 can take forwarded room
// video); mode 2 is not supported. Then the profile's place in prefs; a profile not in prefs is not
// accepted. Then the peer's own order.
// H264-SVC is taken only with H264ProfileSVC in prefs, and below every plain H.264 format: we use
// only its base layer, so plain H.264 is never worse. Multi-session SVC (mst-mode) is not taken.
func selectH264(formats []h264Format, prefs []H264Profile) (h264Format, bool) {
	if len(prefs) == 0 {
		prefs = defaultVideoCodecs
	}
	score := func(f h264Format) int {
		if f.params.SVC {
			if !slices.Contains(prefs, H264ProfileSVC) || f.params.MSTMode != "" {
				return -1
			}
			switch f.params.PacketizationMode {
			case 1:
				return 1
			case 0:
				return 0
			}
			return -1
		}
		rank := slices.Index(prefs, f.params.ProfileClass())
		if rank < 0 {
			return -1
		}
		s := len(prefs) - rank + 2 // 3..len(prefs)+2: above any SVC format
		switch f.params.PacketizationMode {
		case 1:
			s += 2 * len(prefs)
		case 0:
		default:
			return -1
		}
		return s
	}
	best, bestScore := h264Format{}, -1
	for _, f := range formats {
		if sc := score(f); sc > bestScore {
			best, bestScore = f, sc
		}
	}
	return best, bestScore >= 0
}

// offeredFormats are the formats of our offer, most preferred first: one packetization mode 1 format
// per accepted profile, then Constrained Baseline in mode 0 for endpoints without mode 1.
func offeredFormats(opts *VideoOptions) []h264Format {
	lim := opts.limits()
	var out []h264Format
	for _, p := range opts.codecs() {
		pt := uint8(videoPTMode1)
		switch p {
		case H264ProfileHigh:
			pt = videoPTHighMode1
		case H264ProfileMain:
			pt = videoPTMainMode1
		case H264ProfileSVC:
			continue // last, below
		}
		out = append(out, h264Format{pt: pt, params: H264Params{ProfileLevelID: profileLevelID(p, lim.Level), PacketizationMode: 1}})
	}
	if slices.Contains(opts.codecs(), H264ProfileBaseline) {
		out = append(out, h264Format{pt: videoPTMode0, params: H264Params{ProfileLevelID: profileLevelID(H264ProfileBaseline, lim.Level), PacketizationMode: 0}})
	}
	if slices.Contains(opts.codecs(), H264ProfileSVC) {
		// We receive the SVC stream's base layer (decoded as High at most) and send plain AVC on
		// it, which every SVC decoder takes (RFC 6190 §1.1: an AVC stream is a valid SVC base layer).
		out = append(out, h264Format{pt: videoPTSVCMode1, params: H264Params{ProfileLevelID: profileLevelID(H264ProfileSVC, lim.Level), PacketizationMode: 1, SVC: true}})
	}
	return out
}

func (v *videoMedia) destinations(sess *psdp.SessionDescription, m *psdp.MediaDescription) (rtpDst, rtcpDst netip.AddrPort, err error) {
	rtpDst, err = sdp.GetAudioDest(sess, m) // works for any m-line: media-level c=, then session-level
	if err != nil {
		return
	}
	switch {
	case v.rtcpMux:
		rtcpDst = rtpDst
	case v.rtcpPort != 0:
		addr := rtpDst.Addr()
		if v.rtcpAddr.IsValid() {
			addr = v.rtcpAddr
		}
		rtcpDst = netip.AddrPortFrom(addr, uint16(v.rtcpPort))
	default:
		rtcpDst = netip.AddrPortFrom(rtpDst.Addr(), rtpDst.Port()+1)
	}
	return
}

func answerDirection(peer psdp.Direction) psdp.Direction {
	switch peer {
	case psdp.DirectionSendOnly:
		return psdp.DirectionRecvOnly
	case psdp.DirectionRecvOnly:
		return psdp.DirectionSendOnly
	case psdp.DirectionInactive:
		return psdp.DirectionInactive
	}
	return psdp.DirectionSendRecv
}

func cryptoAttributes(profiles []srtp.Profile) []psdp.Attribute {
	out := make([]psdp.Attribute, 0, len(profiles))
	for _, p := range profiles {
		key := base64.StdEncoding.EncodeToString(slices.Concat(p.Key, p.Salt))
		out = append(out, psdp.Attribute{Key: "crypto", Value: fmt.Sprintf("%d %s inline:%s", p.Index, p.Profile, key)})
	}
	return out
}

func bandwidthLines(kbps int) []psdp.Bandwidth {
	return []psdp.Bandwidth{
		{Type: "AS", Bandwidth: uint64(kbps)},
		{Type: "TIAS", Bandwidth: uint64(kbps) * 1000},
	}
}

func h264Attributes(pt uint8, name, params string, fb VideoFeedback) []psdp.Attribute {
	spt := strconv.Itoa(int(pt))
	attrs := []psdp.Attribute{
		{Key: "rtpmap", Value: spt + " " + name + "/90000"},
		{Key: "fmtp", Value: spt + " " + params},
	}
	if fb.FIR {
		attrs = append(attrs, psdp.Attribute{Key: "rtcp-fb", Value: spt + " ccm fir"})
	}
	if fb.PLI {
		attrs = append(attrs, psdp.Attribute{Key: "rtcp-fb", Value: spt + " nack pli"})
	}
	if fb.TMMBR {
		attrs = append(attrs, psdp.Attribute{Key: "rtcp-fb", Value: spt + " ccm tmmbr"})
	}
	return attrs
}

// ourFeedback is the RTCP feedback we support: we act on PLI, FIR and TMMBR, and can send PLI and FIR.
// Generic NACK is not offered: we do not retransmit.
var ourFeedback = VideoFeedback{PLI: true, FIR: true, TMMBR: true}

// buildVideoOffer builds our m=video for an offer.
func buildVideoOffer(port int, opts *VideoOptions, crypto []srtp.Profile) *psdp.MediaDescription {
	proto := "AVP"
	if len(crypto) != 0 {
		proto = "SAVP"
	}
	lim := opts.limits()
	var (
		attrs   []psdp.Attribute
		formats []string
	)
	for _, f := range offeredFormats(opts) {
		params := fmt.Sprintf("profile-level-id=%s;level-asymmetry-allowed=1;max-mbps=%d;max-fs=%d;packetization-mode=%d",
			f.params.ProfileLevelID, lim.MaxMBPS, lim.MaxFS, f.params.PacketizationMode)
		attrs = append(attrs, h264Attributes(f.pt, f.params.encodingName(), params, ourFeedback)...)
		formats = append(formats, strconv.Itoa(int(f.pt)))
	}
	attrs = append(attrs, psdp.Attribute{Key: "rtcp-mux"})
	attrs = append(attrs, cryptoAttributes(crypto)...)
	attrs = append(attrs,
		psdp.Attribute{Key: "content", Value: "main"},
		psdp.Attribute{Key: "sendrecv"},
	)
	return &psdp.MediaDescription{
		MediaName: psdp.MediaName{
			Media:   "video",
			Port:    psdp.RangedPort{Value: port},
			Protos:  []string{"RTP", proto},
			Formats: formats,
		},
		Bandwidth:  bandwidthLines(opts.bitrateKbps()),
		Attributes: attrs,
	}
}

// answerVideo answers the peer's offered m=video. It returns nil (reject with port 0) and an error
// when there is no usable codec, transport or crypto.
func answerVideo(sess *psdp.SessionDescription, m *psdp.MediaDescription, port int, opts *VideoOptions, enc sdp.Encryption, localCrypto []srtp.Profile) (*psdp.MediaDescription, *VideoConfig, error) {
	v, err := parseVideoMedia(sess, m)
	if err != nil {
		return nil, nil, err
	}
	f, ok := selectH264(v.formats, opts.codecs())
	if !ok {
		return nil, nil, errNoCommonVideoCodec
	}

	var (
		sconf *srtp.Config
		sprof *srtp.Profile
	)
	if len(v.crypto) != 0 && enc != sdp.EncryptionNone {
		sconf, sprof, err = sdp.SelectCrypto(v.crypto, localCrypto, true)
		if err != nil {
			return nil, nil, err
		}
	}
	if sprof == nil && (v.secure || enc == sdp.EncryptionRequire) {
		return nil, nil, sdp.ErrNoCommonCrypto
	}

	rtpDst, rtcpDst, err := v.destinations(sess, m)
	if err != nil {
		return nil, nil, err
	}
	peerFB := v.feedbackFor(f.pt)
	fb := VideoFeedback{
		PLI:   peerFB.PLI && ourFeedback.PLI,
		FIR:   peerFB.FIR && ourFeedback.FIR,
		TMMBR: peerFB.TMMBR && ourFeedback.TMMBR,
	}

	// RFC 6184 §8.2.2: the answer keeps the offered profile. Without level-asymmetry-allowed the
	// level must not exceed the offer's, so we echo profile-level-id as offered.
	params := fmt.Sprintf("profile-level-id=%s;packetization-mode=%d", f.params.ProfileLevelID, f.params.PacketizationMode)
	if f.params.LevelAsymmetry {
		params += ";level-asymmetry-allowed=1"
	}
	// Receive limits hold in an answer too (RFC 6184 §8.2.2): with max_resolution 720p a peer that
	// offered 1080p sends 720p.
	lim := opts.limits()
	params += fmt.Sprintf(";max-mbps=%d;max-fs=%d", lim.MaxMBPS, lim.MaxFS)
	attrs := h264Attributes(f.pt, f.params.encodingName(), params, fb)
	if v.rtcpMux {
		attrs = append(attrs, psdp.Attribute{Key: "rtcp-mux"})
	}
	if sprof != nil {
		attrs = append(attrs, cryptoAttributes([]srtp.Profile{*sprof})...)
	}
	if content, ok := m.Attribute("content"); ok {
		attrs = append(attrs, psdp.Attribute{Key: "content", Value: content})
	}
	attrs = append(attrs, psdp.Attribute{Key: answerDirection(v.direction).String()})

	answer := &psdp.MediaDescription{
		MediaName: psdp.MediaName{
			Media:   "video",
			Port:    psdp.RangedPort{Value: port},
			Protos:  slices.Clone(m.MediaName.Protos),
			Formats: []string{strconv.Itoa(int(f.pt))},
		},
		Bandwidth:  bandwidthLines(opts.bitrateKbps()),
		Attributes: attrs,
	}
	conf := &VideoConfig{
		PayloadType:   f.pt,
		Params:        f.params,
		Feedback:      fb,
		RTCPMux:       v.rtcpMux,
		Remote:        rtpDst,
		RemoteRTCP:    rtcpDst,
		PeerBitrate:   v.bitrate,
		PeerDirection: v.direction,
		Crypto:        sconf,
	}
	return answer, conf, nil
}

// applyVideoAnswer reads the peer's answer to our m=video. It returns nil, nil if the peer rejected video.
func applyVideoAnswer(sess *psdp.SessionDescription, m *psdp.MediaDescription, opts *VideoOptions, enc sdp.Encryption, localCrypto []srtp.Profile) (*VideoConfig, error) {
	if m.MediaName.Media != "video" || m.MediaName.Port.Value == 0 {
		return nil, nil
	}
	v, err := parseVideoMedia(sess, m)
	if err != nil {
		return nil, err
	}
	// The answer should keep our payload types (RFC 3264 §6.1, a SHOULD); prefer those.
	offered := offeredFormats(opts)
	ours := func(pt uint8) bool {
		return slices.ContainsFunc(offered, func(o h264Format) bool { return o.pt == pt })
	}
	var formats []h264Format
	for _, f := range v.formats {
		if ours(f.pt) {
			formats = append(formats, f)
		}
	}
	f, ok := selectH264(formats, opts.codecs())
	var altPT uint8
	if !ok {
		// Some answerers (Zoom's room connector) renumber H.264. Send with their number, and read
		// both theirs and the one we offered for the same profile and packetization mode.
		f, ok = selectH264(v.formats, opts.codecs())
		if !ok {
			return nil, fmt.Errorf("%w (answer formats %v)", errNoCommonVideoCodec, m.MediaName.Formats)
		}
		altPT = videoPTMode1
		for _, o := range offered {
			if o.params.SVC == f.params.SVC && o.params.PacketizationMode == f.params.PacketizationMode &&
				(f.params.SVC || o.params.ProfileClass() == f.params.ProfileClass()) {
				altPT = o.pt
				break
			}
		}
		if f.params.PacketizationMode == 0 && !f.params.SVC {
			altPT = videoPTMode0
		}
	}
	var sconf *srtp.Config
	if len(v.crypto) != 0 && enc != sdp.EncryptionNone {
		sconf, _, err = sdp.SelectCrypto(localCrypto, v.crypto, false)
		if err != nil {
			return nil, err
		}
	}
	if sconf == nil && enc == sdp.EncryptionRequire {
		return nil, sdp.ErrNoCommonCrypto
	}
	rtpDst, rtcpDst, err := v.destinations(sess, m)
	if err != nil {
		return nil, err
	}
	peerFB := v.feedbackFor(f.pt)
	return &VideoConfig{
		PayloadType: f.pt,
		Params:      f.params,
		Feedback: VideoFeedback{
			PLI:   peerFB.PLI,
			FIR:   peerFB.FIR,
			TMMBR: peerFB.TMMBR,
		},
		RTCPMux:       v.rtcpMux,
		Remote:        rtpDst,
		RemoteRTCP:    rtcpDst,
		PeerBitrate:   v.bitrate,
		PeerDirection: v.direction,
		Crypto:        sconf,

		AltReceivePayloadType: altPT,
	}, nil
}
