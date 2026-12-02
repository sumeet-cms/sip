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
	"encoding/binary"
	"slices"

	"github.com/pion/rtp"
)

// H.264 NAL unit types (RFC 6184 §5.4, ITU-T H.264 Table 7-1).
const (
	nalSlice  = 1
	nalIDR    = 5
	nalSEI    = 6
	nalSPS    = 7
	nalPPS    = 8
	nalAUD    = 9
	nalSTAPA  = 24
	nalFUA    = 28
	nalTypeOf = 0x1f
)

// h264Info describes what an RTP packet of an H.264 stream carries.
type h264Info struct {
	idrStart bool   // first packet of an IDR picture
	sps, pps []byte // parameter sets carried in this packet, if any
}

// inspectH264 looks at the NAL units in one RTP payload (packetization mode 0 or 1).
func inspectH264(payload []byte) h264Info {
	var info h264Info
	if len(payload) < 1 {
		return info
	}
	nal := payload[0] & nalTypeOf
	switch {
	case nal >= nalSlice && nal <= 23:
		info.note(nal, payload)
	case nal == nalSTAPA:
		// STAP-A: 1 byte header, then (16-bit size, NAL unit)*.
		b := payload[1:]
		for len(b) > 2 {
			size := int(binary.BigEndian.Uint16(b))
			b = b[2:]
			if size == 0 || size > len(b) {
				break
			}
			info.note(b[0]&nalTypeOf, b[:size])
			b = b[size:]
		}
	case nal == nalFUA:
		// FU-A: indicator, header (S|E|R|type), fragment.
		if len(payload) >= 2 && payload[1]&0x80 != 0 && payload[1]&nalTypeOf == nalIDR {
			info.idrStart = true
		}
	}
	return info
}

func (i *h264Info) note(typ byte, nal []byte) {
	switch typ {
	case nalIDR:
		i.idrStart = true
	case nalSPS:
		i.sps = nal
	case nalPPS:
		i.pps = nal
	}
}

// h264Passthrough prepares a SIP endpoint's H.264 RTP stream for forwarding without transcoding.
//
// WebRTC decoders need SPS and PPS before every IDR. Some SIP endpoints send them only once,
// or only in sprop-parameter-sets (RFC 6184 §8.1). The passthrough caches the latest parameter sets
// and injects them as a STAP-A packet ahead of an IDR that arrives without them, shifting the
// sequence numbers of later packets to make room.
//
// Packetization mode 0 packets (single NAL units) are valid mode 1 packets, so they pass unchanged.
type h264Passthrough struct {
	sps, pps []byte
	// paramsTS is the RTP timestamp of the last access unit that carried SPS and PPS.
	paramsTS     uint32
	haveParamsTS bool
	seqOffset    uint16
	injected     uint64

	// The room sees one stream however many the far end sends: when it starts a new one (a new
	// SSRC, with its own sequence numbers and timestamps, as Webex does after its first seconds),
	// numbering carries on from the last packet forwarded. Otherwise the jump makes the room drop
	// every packet of the new stream.
	ssrc     uint32
	started  bool
	tsOffset uint32
	lastSeq  uint16 // the last sequence number and timestamp forwarded
	lastTS   uint32
	haveLast bool
	restarts uint64
}

// successor returns a passthrough for a replacement stream: its first packet is numbered on from
// the last packet p forwarded, as for a new stream from the far end.
func (p *h264Passthrough) successor() *h264Passthrough {
	return &h264Passthrough{
		sps:      slices.Clone(p.sps),
		pps:      slices.Clone(p.pps),
		started:  p.haveLast,
		lastSeq:  p.lastSeq,
		lastTS:   p.lastTS,
		haveLast: p.haveLast,
	}
}

// streamGapTS is the timestamp step between the last frame of a stream and the first of the next:
// one frame at 30 fps on the 90 kHz video clock.
const streamGapTS = 3000

func newH264Passthrough(sprop [][]byte) *h264Passthrough {
	p := &h264Passthrough{}
	for _, ps := range sprop {
		if len(ps) == 0 {
			continue
		}
		switch ps[0] & nalTypeOf {
		case nalSPS:
			p.sps = slices.Clone(ps)
		case nalPPS:
			p.pps = slices.Clone(ps)
		}
	}
	return p
}

// maxForwardPayload is the largest RTP payload the room accepts: LiveKit's Go SDK refuses any
// packet with more (its LimitSizeInterceptor, 1200 bytes), dropping it without a word. SIP
// endpoints often send up to their path MTU (a Zoom room connector about 1200-1215 bytes), so their
// larger packets, much of every keyframe, would be lost and the picture never decode.
const maxForwardPayload = 1200

// process returns the packets to forward for one incoming packet: the packet itself, preceded by
// an injected parameter-set packet when an IDR arrives without them, and split into FU-A fragments
// when its payload is larger than the room accepts. Sequence numbers after added packets are
// shifted to make room. The returned packets alias h, and payload when it is not split.
func (p *h264Passthrough) process(h *rtp.Header, payload []byte, out []rtp.Packet) []rtp.Packet {
	if !p.started {
		p.started = true
		p.ssrc = h.SSRC
	} else if h.SSRC != p.ssrc {
		p.ssrc = h.SSRC
		p.seqOffset = p.lastSeq + 1 - h.SequenceNumber
		p.tsOffset = p.lastTS + streamGapTS - h.Timestamp
		p.haveParamsTS = false
		p.restarts++
	}
	info := inspectH264(payload)
	if info.sps != nil {
		p.sps = append(p.sps[:0], info.sps...)
	}
	if info.pps != nil {
		p.pps = append(p.pps[:0], info.pps...)
	}
	if info.sps != nil || info.pps != nil {
		p.paramsTS = h.Timestamp
		p.haveParamsTS = true
	}

	out = out[:0]
	if info.idrStart && len(p.sps) != 0 && len(p.pps) != 0 && !(p.haveParamsTS && p.paramsTS == h.Timestamp) {
		params := rtp.Packet{Header: *h, Payload: p.stapA()}
		params.Marker = false
		params.Extension = false
		params.Extensions = nil
		out = append(out, params)
		p.injected++
		p.paramsTS = h.Timestamp
		p.haveParamsTS = true
	}
	for i, frag := range splitH264(payload, maxForwardPayload) {
		pkt := rtp.Packet{Header: *h, Payload: frag}
		if i > 0 {
			// Only the original packet carries header extensions and, at its end, the marker.
			pkt.Extension = false
			pkt.Extensions = nil
		}
		out = append(out, pkt)
	}
	if n := len(out); n > 1 {
		for i := range out[:n-1] {
			out[i].Marker = false
		}
		out[n-1].Marker = h.Marker
	}
	for i := range out {
		out[i].SequenceNumber = h.SequenceNumber + p.seqOffset + uint16(i)
		out[i].Timestamp = h.Timestamp + p.tsOffset
	}
	p.seqOffset += uint16(len(out) - 1)
	if n := len(out); n > 0 && (!p.haveLast || out[n-1].SequenceNumber-p.lastSeq < 0x8000) {
		// Only forward progress: a late packet of this stream must not pull the numbering back.
		p.lastSeq = out[n-1].SequenceNumber
		p.lastTS = out[n-1].Timestamp
		p.haveLast = true
	}
	return out
}

// splitH264 returns payload as it is when it fits in max bytes, else as FU-A fragments that do
// (RFC 6184 §5.8): a single NAL unit is fragmented, an FU-A fragment is split further, and an
// aggregate (STAP-A) is unpacked into its NAL units, each sent alone or fragmented. Anything else
// is returned as it is.
func splitH264(payload []byte, max int) [][]byte {
	if len(payload) <= max || len(payload) < 2 {
		return [][]byte{payload}
	}
	typ := payload[0] & nalTypeOf
	switch {
	case typ >= 1 && typ <= 23:
		return fragmentNAL(payload, max)
	case typ == nalFUA:
		ind, hdr := payload[0], payload[1]
		return fuFragments(ind, hdr&nalTypeOf, hdr&0x80 != 0, hdr&0x40 != 0, payload[2:], max)
	case typ == nalSTAPA:
		var frags [][]byte
		b := payload[1:]
		for len(b) > 2 {
			size := int(binary.BigEndian.Uint16(b))
			b = b[2:]
			if size == 0 || size > len(b) {
				return [][]byte{payload} // malformed: leave it to the receiver
			}
			frags = append(frags, splitH264(b[:size], max)...)
			b = b[size:]
		}
		return frags
	}
	return [][]byte{payload}
}

// fragmentNAL sends one NAL unit as FU-A fragments.
func fragmentNAL(nal []byte, max int) [][]byte {
	ind := nal[0]&0xe0 | nalFUA // F and NRI of the NAL unit
	return fuFragments(ind, nal[0]&nalTypeOf, true, true, nal[1:], max)
}

// fuFragments cuts data into FU-A fragments of at most max bytes each. start and end say whether
// data begins and ends the NAL unit: only the first fragment may carry S, only the last E.
func fuFragments(ind, typ byte, start, end bool, data []byte, max int) [][]byte {
	chunk := max - 2
	n := (len(data) + chunk - 1) / chunk
	if n == 0 {
		n = 1
	}
	frags := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		lo, hi := i*chunk, min((i+1)*chunk, len(data))
		hdr := typ
		if start && i == 0 {
			hdr |= 0x80
		}
		if end && i == n-1 {
			hdr |= 0x40
		}
		f := make([]byte, 0, 2+hi-lo)
		f = append(f, ind, hdr)
		frags = append(frags, append(f, data[lo:hi]...))
	}
	return frags
}

// stapA packs the cached SPS and PPS into one STAP-A payload (RFC 6184 §5.7.1).
func (p *h264Passthrough) stapA() []byte {
	// NRI of the aggregate is the highest NRI of its units.
	nri := max(p.sps[0]&0x60, p.pps[0]&0x60)
	b := make([]byte, 0, 1+2+len(p.sps)+2+len(p.pps))
	b = append(b, nri|nalSTAPA)
	b = binary.BigEndian.AppendUint16(b, uint16(len(p.sps)))
	b = append(b, p.sps...)
	b = binary.BigEndian.AppendUint16(b, uint16(len(p.pps)))
	b = append(b, p.pps...)
	return b
}
