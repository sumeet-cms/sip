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

	"github.com/pion/rtp"
)

// H.264 SVC NAL unit types (H.264 Annex G, RFC 6190 §1.1.3).
const (
	nalPrefix    = 14 // prefix NAL unit: the SVC extension header of the base layer slice after it
	nalSubsetSPS = 15 // subset sequence parameter set, for the enhancement layers
	nalSliceExt  = 20 // coded slice extension: an enhancement layer slice
	nalNIMTAP    = 29 // RFC 6190 NI-MTAP, multi-session transmission only
	nalPACSI     = 30 // RFC 6190 payload content scalability information
)

// svcNAL reports whether a NAL unit type belongs only to SVC, so an AVC decoder must not get it.
func svcNAL(typ byte) bool {
	switch typ {
	case nalPrefix, nalSubsetSPS, nalSliceExt, nalNIMTAP, nalPACSI:
		return true
	}
	return false
}

// svcFilter turns an RFC 6190 H.264 SVC RTP stream (single session, packetization mode 0 or 1)
// into its AVC base layer, an RFC 6184 stream every H.264 decoder takes. It drops the SVC NAL units,
// in single NAL unit packets, STAP-A aggregates and FU-A fragments (each of which names its NAL
// unit's type), and renumbers the packets it keeps so the room sees no gap.
//
// An access unit's last packet, the one with the RTP marker, is often an enhancement layer's: the
// filter holds back the last packet it keeps until it knows whether the access unit goes on, and
// gives it the marker when the marked packet is dropped.
type svcFilter struct {
	held     rtp.Packet
	haveHeld bool
	bufs     [2][]byte // the held payload, and the one before it, which may still be in use
	cur      int
	dropped  uint16 // packets dropped so far: subtracted from the sequence numbers
	ssrc     uint32
	scratch  []byte
}

func newSVCFilter() *svcFilter {
	return &svcFilter{}
}

// push takes the next packet of the stream and appends the packets ready to go on to out.
// The packets appended are valid until the next push.
func (f *svcFilter) push(pkt *rtp.Packet, out []rtp.Packet) []rtp.Packet {
	if pkt.SSRC != f.ssrc {
		out = f.flush(out)
		f.ssrc = pkt.SSRC
		f.dropped = 0
	}
	payload, keep := f.filter(pkt.Payload)
	if !keep {
		f.dropped++
		if pkt.Marker && f.haveHeld && f.held.Timestamp == pkt.Timestamp {
			f.held.Marker = true
		}
		if pkt.Marker {
			out = f.flush(out)
		}
		return out
	}
	if f.haveHeld && f.held.Timestamp != pkt.Timestamp {
		// A new access unit: the held packet was the last of its own.
		f.held.Marker = true
	}
	out = f.flush(out)

	f.cur ^= 1
	f.bufs[f.cur] = append(f.bufs[f.cur][:0], payload...)
	// Clone: header extensions point into the read buffer, which the next packet overwrites.
	f.held = rtp.Packet{Header: pkt.Header.Clone(), Payload: f.bufs[f.cur]}
	f.held.SequenceNumber -= f.dropped
	f.haveHeld = true
	if pkt.Marker {
		out = f.flush(out)
	}
	return out
}

// flush appends the held packet, if any, to out.
func (f *svcFilter) flush(out []rtp.Packet) []rtp.Packet {
	if !f.haveHeld {
		return out
	}
	f.haveHeld = false
	return append(out, f.held)
}

// filter returns the payload with the SVC NAL units removed, and false when nothing is left.
func (f *svcFilter) filter(payload []byte) ([]byte, bool) {
	if len(payload) < 1 {
		return nil, false
	}
	switch typ := payload[0] & nalTypeOf; {
	case typ == nalSTAPA:
		return f.filterSTAPA(payload)
	case typ == nalFUA:
		if len(payload) < 2 {
			return nil, false
		}
		return payload, !svcNAL(payload[1] & nalTypeOf)
	default:
		return payload, !svcNAL(typ)
	}
}

// filterSTAPA drops the SVC NAL units of a STAP-A (RFC 6184 §5.7.1). One unit left is sent as a
// single NAL unit packet.
func (f *svcFilter) filterSTAPA(payload []byte) ([]byte, bool) {
	var (
		kept  [][]byte
		total int
		svc   bool
	)
	b := payload[1:]
	for len(b) > 2 {
		size := int(binary.BigEndian.Uint16(b))
		b = b[2:]
		if size == 0 || size > len(b) {
			break
		}
		nal := b[:size]
		b = b[size:]
		if svcNAL(nal[0] & nalTypeOf) {
			svc = true
			continue
		}
		kept = append(kept, nal)
		total += 2 + size
	}
	switch {
	case !svc:
		return payload, true
	case len(kept) == 0:
		return nil, false
	case len(kept) == 1:
		return kept[0], true
	}
	var nri byte
	for _, nal := range kept {
		nri = max(nri, nal[0]&0x60)
	}
	f.scratch = append(f.scratch[:0], payload[0]&0x80|nri|nalSTAPA)
	for _, nal := range kept {
		f.scratch = binary.BigEndian.AppendUint16(f.scratch, uint16(len(nal)))
		f.scratch = append(f.scratch, nal...)
	}
	return f.scratch, true
}
