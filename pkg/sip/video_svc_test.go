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
	"slices"
	"testing"

	"github.com/pion/rtp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type svcTestPkt struct {
	seq     uint16
	ts      uint32
	marker  bool
	payload []byte
}

// runSVC pushes the packets through one filter and returns everything it lets through, copied.
func runSVC(f *svcFilter, in []svcTestPkt) []rtp.Packet {
	var all []rtp.Packet
	for _, p := range in {
		pkt := rtp.Packet{Header: rtp.Header{Version: 2, SSRC: 1234, SequenceNumber: p.seq, Timestamp: p.ts, Marker: p.marker}, Payload: slices.Clone(p.payload)}
		for _, o := range f.push(&pkt, nil) {
			o.Payload = slices.Clone(o.Payload)
			all = append(all, o)
		}
	}
	return all
}

func stap(nals ...[]byte) []byte {
	b := []byte{0x78} // NRI 3, STAP-A
	for _, n := range nals {
		b = append(b, byte(len(n)>>8), byte(len(n)))
		b = append(b, n...)
	}
	return b
}

var (
	svcSPS       = []byte{0x67, 0x42, 0xe0, 0x1f, 0xaa}
	svcPPS       = []byte{0x68, 0xce, 0x3c, 0x80}
	svcSubsetSPS = []byte{0x6f, 0x53, 0x00, 0x28, 0xbb}
	svcPrefix    = []byte{0x6e, 0xc0, 0x80, 0x0f}       // type 14
	svcIDR       = []byte{0x65, 0x88, 0x84, 0x00, 0x01} // type 5
	svcSlice     = []byte{0x41, 0x9a, 0x00}             // type 1
	svcExt       = []byte{0x74, 0x80, 0x01, 0x02, 0x03} // type 20
	svcPACSI     = []byte{0x7e, 0x80, 0x00, 0x00, 0x00} // type 30
)

func TestSVCFilterAccessUnit(t *testing.T) {
	out := runSVC(newSVCFilter(), []svcTestPkt{
		// A keyframe: parameter sets with the subset SPS and PACSI, prefix and base IDR, then an
		// enhancement slice in three FU-A fragments, the last with the marker.
		{seq: 10, ts: 3000, payload: stap(svcPACSI, svcSPS, svcSubsetSPS, svcPPS)},
		{seq: 11, ts: 3000, payload: svcPrefix},
		{seq: 12, ts: 3000, payload: svcIDR},
		{seq: 13, ts: 3000, payload: []byte{0x7c, 0x80 | nalSliceExt, 1}},
		{seq: 14, ts: 3000, payload: []byte{0x7c, nalSliceExt, 2}},
		{seq: 15, ts: 3000, marker: true, payload: []byte{0x7c, 0x40 | nalSliceExt, 3}},
		// The next picture: prefix, base slice, enhancement slice in a STAP-A with a prefix.
		{seq: 16, ts: 6000, payload: svcPrefix},
		{seq: 17, ts: 6000, payload: svcSlice},
		{seq: 18, ts: 6000, marker: true, payload: stap(svcPrefix, svcExt)},
	})
	require.Len(t, out, 3)

	assert.Equal(t, stap(svcSPS, svcPPS), out[0].Payload, "the STAP-A keeps SPS and PPS")
	assert.Equal(t, uint16(10), out[0].SequenceNumber)
	assert.False(t, out[0].Marker)

	assert.Equal(t, svcIDR, out[1].Payload)
	assert.Equal(t, uint16(11), out[1].SequenceNumber, "no gap for the dropped prefix")
	assert.True(t, out[1].Marker, "the dropped last packet's marker moves to the base layer's")
	info := inspectH264(out[1].Payload)
	assert.True(t, info.idrStart, "the keyframe is still seen")

	assert.Equal(t, svcSlice, out[2].Payload)
	assert.Equal(t, uint16(12), out[2].SequenceNumber)
	assert.Equal(t, uint32(6000), out[2].Timestamp)
	assert.True(t, out[2].Marker)
}

func TestSVCFilterAVCPassesUnchanged(t *testing.T) {
	in := []svcTestPkt{
		{seq: 1, ts: 0, payload: stap(svcSPS, svcPPS)},
		{seq: 2, ts: 0, payload: []byte{0x7c, 0x85, 1}},
		{seq: 3, ts: 0, marker: true, payload: []byte{0x7c, 0x45, 2}},
		{seq: 4, ts: 3000, marker: true, payload: svcSlice},
	}
	out := runSVC(newSVCFilter(), in)
	require.Len(t, out, len(in))
	for i, p := range in {
		assert.Equal(t, p.payload, out[i].Payload)
		assert.Equal(t, p.seq, out[i].SequenceNumber)
		assert.Equal(t, p.marker, out[i].Marker)
	}
}

func TestSVCFilterMissingMarker(t *testing.T) {
	// No marker at all (lost, or a sender that never sets it): a new timestamp ends the access unit.
	out := runSVC(newSVCFilter(), []svcTestPkt{
		{seq: 1, ts: 0, payload: svcIDR},
		{seq: 2, ts: 0, payload: svcExt},
		{seq: 3, ts: 3000, payload: svcSlice},
		{seq: 4, ts: 3000, payload: svcExt},
	})
	require.Len(t, out, 1, "the last kept packet is held until its access unit ends")
	assert.True(t, out[0].Marker)
	assert.Equal(t, svcIDR, out[0].Payload)
}

func TestSVCFilterSTAPSingle(t *testing.T) {
	out := runSVC(newSVCFilter(), []svcTestPkt{
		{seq: 1, ts: 0, marker: true, payload: stap(svcPrefix, svcSlice)},
	})
	require.Len(t, out, 1)
	assert.Equal(t, svcSlice, out[0].Payload, "one unit left: a single NAL unit packet")
}

func TestSVCFilterNewSSRC(t *testing.T) {
	f := newSVCFilter()
	runSVC(f, []svcTestPkt{
		{seq: 1, ts: 0, payload: svcPrefix},
		{seq: 2, ts: 0, marker: true, payload: svcIDR},
	})
	pkt := rtp.Packet{Header: rtp.Header{SSRC: 99, SequenceNumber: 500, Timestamp: 1, Marker: true}, Payload: svcIDR}
	out := f.push(&pkt, nil)
	require.Len(t, out, 1)
	assert.Equal(t, uint16(500), out[0].SequenceNumber, "a new stream starts its own numbering")
}
