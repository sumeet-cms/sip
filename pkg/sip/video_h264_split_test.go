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
	"testing"

	"github.com/pion/rtp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nalsOf reassembles the NAL units an RTP H.264 stream carries, as a receiver would.
func nalsOf(t *testing.T, pkts []rtp.Packet) [][]byte {
	t.Helper()
	var nals [][]byte
	var fu []byte
	for _, p := range pkts {
		b := p.Payload
		require.LessOrEqual(t, len(b), maxForwardPayload, "no payload larger than the room accepts")
		switch typ := b[0] & nalTypeOf; {
		case typ >= 1 && typ <= 23:
			nals = append(nals, b)
		case typ == nalSTAPA:
			for r := b[1:]; len(r) > 2; {
				n := int(binary.BigEndian.Uint16(r))
				nals = append(nals, r[2:2+n])
				r = r[2+n:]
			}
		case typ == nalFUA:
			if b[1]&0x80 != 0 {
				fu = []byte{b[0]&0xe0 | b[1]&nalTypeOf}
			}
			require.NotNil(t, fu, "FU-A continuation without a start")
			fu = append(fu, b[2:]...)
			if b[1]&0x40 != 0 {
				nals = append(nals, fu)
				fu = nil
			}
		}
	}
	require.Nil(t, fu, "every fragmented NAL unit ends")
	return nals
}

func nal(header byte, size int) []byte {
	b := make([]byte, size)
	b[0] = header
	for i := 1; i < size; i++ {
		b[i] = byte(i * 7)
	}
	return b
}

func TestH264PassthroughSplitsOversizedPackets(t *testing.T) {
	p := newH264Passthrough(nil)
	hdr := func(seq uint16, marker bool) *rtp.Header {
		h := &rtp.Header{Version: 2, SequenceNumber: seq, Timestamp: 9000, Marker: marker}
		require.NoError(t, h.SetExtension(1, []byte{1}))
		return h
	}

	// A small packet passes as it is.
	small := nal(0x41, 1200)
	out := p.process(hdr(10, false), small, nil)
	require.Len(t, out, 1)
	assert.Equal(t, small, out[0].Payload)
	assert.Equal(t, uint16(10), out[0].SequenceNumber)

	// A 1213-byte single NAL unit (what a Zoom room sends) becomes two FU-A fragments.
	big := nal(0x41, 1213)
	out = p.process(hdr(11, true), big, out)
	require.Len(t, out, 2)
	assert.Equal(t, [][]byte{big}, nalsOf(t, out))
	assert.Equal(t, []uint16{11, 12}, []uint16{out[0].SequenceNumber, out[1].SequenceNumber})
	assert.False(t, out[0].Marker)
	assert.True(t, out[1].Marker, "the marker stays on the last packet of the frame")
	assert.True(t, out[0].Extension)
	assert.False(t, out[1].Extension, "extensions are not repeated")

	// The packets after it shift by one.
	out = p.process(hdr(12, false), small, out)
	assert.Equal(t, uint16(13), out[0].SequenceNumber)
}

func TestH264PassthroughSplitsFUAFragments(t *testing.T) {
	p := newH264Passthrough(nil)
	idr := nal(0x65, 3000)
	// The endpoint's own FU-A fragmentation, with fragments a little too big.
	var in []rtp.Packet
	data := idr[1:]
	for i, seq := 0, uint16(500); len(data) > 0; i, seq = i+1, seq+1 {
		n := min(1210, len(data))
		h := byte(nalIDR)
		if i == 0 {
			h |= 0x80
		}
		if n == len(data) {
			h |= 0x40
		}
		in = append(in, rtp.Packet{Header: rtp.Header{SequenceNumber: seq, Timestamp: 1, Marker: n == len(data)},
			Payload: append([]byte{0x7c, h}, data[:n]...)})
		data = data[n:]
	}
	var all []rtp.Packet
	for i := range in {
		all = append(all, p.process(&in[i].Header, in[i].Payload, nil)...)
	}
	assert.Equal(t, [][]byte{idr}, nalsOf(t, all))
	for i := 1; i < len(all); i++ {
		assert.Equal(t, all[i-1].SequenceNumber+1, all[i].SequenceNumber, "consecutive sequence numbers")
	}
	for i, pkt := range all {
		assert.Equal(t, i == len(all)-1, pkt.Marker)
	}
}

func TestH264PassthroughUnpacksOversizedSTAPA(t *testing.T) {
	sps, pps, sei := nal(0x67, 20), nal(0x68, 8), nal(0x06, 1190)
	stap := []byte{nalSTAPA}
	for _, n := range [][]byte{sps, pps, sei} {
		stap = binary.BigEndian.AppendUint16(stap, uint16(len(n)))
		stap = append(stap, n...)
	}
	out := newH264Passthrough(nil).process(&rtp.Header{SequenceNumber: 1, Marker: true}, stap, nil)
	assert.Equal(t, [][]byte{sps, pps, sei}, nalsOf(t, out))
	assert.True(t, out[len(out)-1].Marker)
}

func TestH264PassthroughNewStream(t *testing.T) {
	p := newH264Passthrough(nil)
	var out []rtp.Packet
	// Webex's first stream...
	h := rtp.Header{PayloadType: 96, SSRC: 0xce23ed67, SequenceNumber: 43119, Timestamp: 4283267173, Marker: true}
	out = p.process(&h, nal(0x41, 100), out)
	require.Len(t, out, 1)
	assert.Equal(t, uint16(43119), out[0].SequenceNumber, "the first stream passes unchanged")
	assert.Equal(t, uint32(4283267173), out[0].Timestamp)
	h.SequenceNumber, h.Timestamp = 43120, 4283270173
	out = p.process(&h, nal(0x41, 100), out)
	lastSeq, lastTS := out[0].SequenceNumber, out[0].Timestamp

	// ...then its real one, numbered from scratch: the room's stream carries on.
	h = rtp.Header{PayloadType: 96, SSRC: 0x4c361efb, SequenceNumber: 9832, Timestamp: 3681200661, Marker: true}
	out = p.process(&h, nal(0x41, 100), out)
	require.Len(t, out, 1)
	assert.Equal(t, lastSeq+1, out[0].SequenceNumber)
	assert.Equal(t, lastTS+streamGapTS, out[0].Timestamp)
	h.SequenceNumber, h.Timestamp = 9833, 3681203661
	out = p.process(&h, nal(0x41, 100), out)
	assert.Equal(t, lastSeq+2, out[0].SequenceNumber)
	assert.Equal(t, lastTS+streamGapTS+3000, out[0].Timestamp)

	// A late packet of the new stream keeps its place without pulling the numbering back.
	h.SequenceNumber, h.Timestamp = 9831, 3681197661
	out = p.process(&h, nal(0x41, 100), out)
	assert.Equal(t, lastSeq, out[0].SequenceNumber)
	h.SequenceNumber, h.Timestamp = 9834, 3681206661
	out = p.process(&h, nal(0x41, 1500), out)
	require.Greater(t, len(out), 1, "split")
	assert.Equal(t, lastSeq+3, out[0].SequenceNumber)
	for _, o := range out {
		assert.Equal(t, lastTS+streamGapTS+6000, o.Timestamp)
	}
	assert.Equal(t, uint64(1), p.restarts)
}
