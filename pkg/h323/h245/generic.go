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

package h245

import (
	"fmt"

	"github.com/livekit/sip/pkg/h323/per"
)

// Generic messages (GenericMessage in genericRequest/Response/Command/Indication) and H.239,
// the presentation (content) role of H.323 video: its capabilities and its token messages.
// Values follow H.239 (09/2005) and h323plus (h323caps.cxx).

// Generic message types: extension alternatives of each message kind.
const (
	ReqGeneric  = reqRoot + 4
	RespGeneric = respRoot + 5
	CmdGeneric  = cmdRoot + 5
	IndGeneric  = indRoot + 9
)

var (
	// OIDH239Control is the H.239 control capability (a genericControlCapability).
	OIDH239Control = per.ParseOID("0.0.8.239.1.1")
	// OIDH239ExtendedVideo is the H.239 extended video capability: the role of a video stream.
	OIDH239ExtendedVideo = per.ParseOID("0.0.8.239.1.2")
	// OIDH239Message identifies H.239 generic messages.
	OIDH239Message = per.ParseOID("0.0.8.239.2")
)

// H.239 sub-messages.
const (
	H239FlowControlReleaseRequest  = 1
	H239FlowControlReleaseResponse = 2
	H239TokenRequest               = 3
	H239TokenResponse              = 4
	H239TokenRelease               = 5
	H239TokenIndicateOwner         = 6
)

// H.239 generic parameters.
const (
	H239ParamBitRate          = 41
	H239ParamChannelID        = 42
	H239ParamSymmetryBreaking = 43
	H239ParamTerminalLabel    = 44
	H239ParamAcknowledge      = 126
	H239ParamReject           = 127
	// h239ParamRole is the role label of an extended video capability (a booleanArray).
	h239ParamRole = 1
)

// Video roles (the role label's bits).
const (
	RolePresentation = 1
	RoleLive         = 2
)

// GenericMessage is a GenericMessage: an identifier, a sub-message and numeric parameters. A
// logical (NULL) parameter has the value 1.
type GenericMessage struct {
	OID        per.OID // nil for a non-standard identifier
	SubMessage int     // -1 when absent
	Params     map[int]uint32
}

// IsH239 reports whether g is an H.239 message.
func (g *GenericMessage) IsH239() bool { return g != nil && g.OID.Equal(OIDH239Message) }

// Has reports whether parameter id is present.
func (g *GenericMessage) Has(id int) bool {
	_, ok := g.Params[id]
	return ok
}

func (g *GenericMessage) String() string {
	return fmt.Sprintf("generic %s/%d %v", g.OID, g.SubMessage, g.Params)
}

func decodeGenericMessage(r *per.Reader) *GenericMessage {
	ext := r.Bit()
	opt := r.Preamble(2)
	g := &GenericMessage{SubMessage: -1, Params: make(map[int]uint32)}
	idx, cext := r.Choice(4, true)
	switch {
	case cext:
		r.OpenType()
	case idx == 0:
		g.OID = r.OID()
	case idx == 1:
		skipNonStandard(r)
	case idx == 2:
		r.OctetString(16, 16)
	default:
		r.IA5String(1, 64, "")
	}
	if opt[0] {
		g.SubMessage = int(r.Constrained(0, 127))
	}
	if opt[1] {
		decodeGenericParams(r, g.Params)
	}
	if ext {
		r.SkipExtensions()
	}
	return g
}

// encodeGenericMessage writes a standard GenericMessage with params in the given order.
func encodeGenericMessage(w *per.Writer, oid per.OID, sub int, params []genericParam) {
	w.Bit(false)
	w.Bit(sub >= 0)
	w.Bit(len(params) > 0)
	w.Choice(0, 4, true)
	w.OID(oid)
	if sub >= 0 {
		w.Constrained(int64(sub), 0, 127)
	}
	if len(params) > 0 {
		w.Length(len(params))
		for _, p := range params {
			p.encode(w)
		}
	}
}

// EncodeGeneric encodes a generic message of the given kind (genericRequest, genericResponse,
// genericCommand or genericIndication) with numeric parameters in increasing order.
func EncodeGeneric(kind Kind, oid per.OID, sub int, params []GenericParam) []byte {
	ps := make([]genericParam, len(params))
	for i, p := range params {
		ps[i] = genericParam{id: p.ID, value: p.Value, kind: p.kind()}
	}
	idx := [...]int{ReqGeneric - reqRoot, RespGeneric - respRoot, CmdGeneric - cmdRoot, IndGeneric - indRoot}[kind]
	return per.Encode(func(w *per.Writer) {
		w.Choice(int(kind), 4, true)
		w.ChoiceExt(idx, per.Encode(func(w *per.Writer) { encodeGenericMessage(w, oid, sub, ps) }))
	})
}

// GenericParam is a parameter to encode: Logical for a NULL value, else an unsignedMin.
type GenericParam struct {
	ID      int
	Value   uint32
	Logical bool
}

func (p GenericParam) kind() int {
	if p.Logical {
		return paramLogical
	}
	return paramUnsignedMin
}

// EncodeH239TokenResponse answers a presentationTokenRequest (genericResponse).
func EncodeH239TokenResponse(terminalLabel, channel uint16, ack bool) []byte {
	verdict := H239ParamReject
	if ack {
		verdict = H239ParamAcknowledge
	}
	return EncodeGeneric(Response, OIDH239Message, H239TokenResponse, []GenericParam{
		{ID: verdict, Logical: true},
		{ID: H239ParamTerminalLabel, Value: uint32(terminalLabel)},
		{ID: H239ParamChannelID, Value: uint32(channel)},
	})
}

// EncodeH239FlowControlReleaseResponse answers a flowControlReleaseRequest (genericResponse).
func EncodeH239FlowControlReleaseResponse(channel uint16, ack bool) []byte {
	verdict := H239ParamReject
	if ack {
		verdict = H239ParamAcknowledge
	}
	return EncodeGeneric(Response, OIDH239Message, H239FlowControlReleaseResponse, []GenericParam{
		{ID: verdict, Logical: true},
		{ID: H239ParamChannelID, Value: uint32(channel)},
	})
}

// encodeGenericCapability writes a GenericCapability with a standard identifier and collapsing
// parameters.
func encodeGenericCapability(w *per.Writer, oid per.OID, collapsing []genericParam) {
	w.Bit(false)
	w.Bit(false)               // maxBitRate
	w.Bit(len(collapsing) > 0) // collapsing
	w.Bit(false)               // nonCollapsing
	w.Bit(false)               // nonCollapsingRaw
	w.Bit(false)               // transport
	w.Choice(0, 4, true)
	w.OID(oid)
	if len(collapsing) > 0 {
		w.Length(len(collapsing))
		for _, p := range collapsing {
			p.encode(w)
		}
	}
}

// decodeExtendedVideo decodes an ExtendedVideoCapability: the first H.264 among its video
// capabilities, and the H.239 role.
func decodeExtendedVideo(r *per.Reader) Video {
	v := Video{Kind: "extended"}
	ext := r.Bit()
	opt := r.Preamble(1)
	n := r.Length()
	for i := 0; i < n && r.Err() == nil; i++ {
		inner, err := decodeVideo(r)
		if err != nil {
			r.Fail(err)
			return v
		}
		if v.H264 == nil && inner.H264 != nil {
			v.H264 = inner.H264
		}
	}
	if opt[0] {
		n := r.Length()
		for i := 0; i < n && r.Err() == nil; i++ {
			oid, _, params := decodeGenericCapability(r)
			if oid.Equal(OIDH239ExtendedVideo) {
				v.Role = int(params[h239ParamRole])
			}
		}
	}
	if ext {
		r.SkipExtensions()
	}
	return v
}

// encodeExtendedVideo writes an extendedVideoCapability alternative of VideoCapability: H.264
// with an H.239 role.
func encodeExtendedVideo(w *per.Writer, h H264, role int) {
	w.ChoiceExt(1, per.Encode(func(w *per.Writer) {
		w.Bit(false)
		w.Bit(true) // videoCapabilityExtension
		w.Length(1)
		h.encode(w)
		w.Length(1)
		encodeGenericCapability(w, OIDH239ExtendedVideo, []genericParam{{id: h239ParamRole, value: uint32(role), kind: paramBooleanArray}})
	}))
}
