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
	"net/netip"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/sip/pkg/h323/per"
)

func TestTCSWithContent(t *testing.T) {
	main := H264{Profiles: H264ProfileBaseline | H264ProfileHigh, Level: 85, MaxBitRate: 2048000}
	content := H264{Profiles: H264ProfileBaseline, Level: 71, MaxBitRate: 1536000}
	in := &TerminalCapabilitySet{SeqNum: 4, Audio: []Audio{{G722_64k, 20}}, TelephoneEventPT: 101, UserInput: true,
		Video: []H264{main}, Content: &content}
	m := one(t, EncodeTCS(in))
	require.False(t, m.TCS.Partial)
	require.True(t, m.TCS.UserInput)
	require.Equal(t, []H264{main}, m.TCS.Video, "presentation video is not main video")
	require.True(t, m.TCS.H239Control)
	require.Len(t, m.TCS.ContentVideo, 1)
	require.Equal(t, content.Profiles, m.TCS.ContentVideo[0].Profiles)
	require.Equal(t, content.Level, m.TCS.ContentVideo[0].Level)
	require.Equal(t, content.MaxBitRate, m.TCS.ContentVideo[0].MaxBitRate)

	// Without content, nothing of H.239.
	m = one(t, EncodeTCS(&TerminalCapabilitySet{SeqNum: 5, Audio: []Audio{{G722_64k, 20}}, Video: []H264{main}}))
	require.False(t, m.TCS.H239Control)
	require.Empty(t, m.TCS.ContentVideo)
}

func TestContentOLC(t *testing.T) {
	h := H264{Profiles: H264ProfileHigh, Level: 71, MaxBitRate: 1024000}
	in := &OpenLogicalChannel{
		Channel: 7,
		Forward: DataType{Video: &Video{H264: &h, Kind: "extended", Role: RolePresentation}},
		ForwardParams: &ChannelParams{
			SessionID:           32,
			MediaControlChannel: netip.MustParseAddrPort("10.0.0.5:5011"),
			DynamicPayloadType:  109,
			MediaPacketization:  H264Packetization(1, -1),
		},
	}
	m := one(t, EncodeOLC(in))
	require.NotNil(t, m.OLC)
	v := m.OLC.Forward.Video
	require.True(t, v.Presentation())
	require.Equal(t, RolePresentation, v.Role)
	require.Equal(t, h.Profiles, v.H264.Profiles)
	require.Equal(t, h.Level, v.H264.Level)
	require.Equal(t, 32, m.OLC.ForwardParams.SessionID)
	require.Equal(t, 109, m.OLC.ForwardParams.DynamicPayloadType)

	in.Forward.Video.Role = RoleLive
	m = one(t, EncodeOLC(in))
	require.False(t, m.OLC.Forward.Video.Presentation())
	require.Equal(t, "extended", m.OLC.Forward.Video.Kind)
}

func TestH239Messages(t *testing.T) {
	req := EncodeGeneric(Request, OIDH239Message, H239TokenRequest, []GenericParam{
		{ID: H239ParamTerminalLabel, Value: 0},
		{ID: H239ParamChannelID, Value: 7},
		{ID: H239ParamSymmetryBreaking, Value: 77},
	})
	// By hand (X.691 aligned): request (ext 0, index 00), then RequestMessage extension 4
	// (ext 1, small number 0 000100), padding; response: index 01, extension 5 (0 000101).
	require.Equal(t, []byte{0x10, 0x80}, req[:2])
	require.Equal(t, []byte{0x30, 0xa0}, EncodeH239TokenResponse(0, 7, true)[:2])
	m := one(t, req)
	require.Equal(t, Request, m.Kind)
	require.Equal(t, ReqGeneric, m.Type)
	require.True(t, m.Generic.IsH239())
	require.Equal(t, H239TokenRequest, m.Generic.SubMessage)
	require.EqualValues(t, 7, m.Generic.Params[H239ParamChannelID])
	require.EqualValues(t, 77, m.Generic.Params[H239ParamSymmetryBreaking])
	require.True(t, m.Generic.Has(H239ParamTerminalLabel))
	fnu, ok := EncodeFunctionNotUnderstood(m)
	require.True(t, ok, "a generic request can still be quoted")
	require.NotEmpty(t, fnu)

	m = one(t, EncodeH239TokenResponse(0, 7, true))
	require.Equal(t, Response, m.Kind)
	require.Equal(t, RespGeneric, m.Type)
	require.Equal(t, H239TokenResponse, m.Generic.SubMessage)
	require.True(t, m.Generic.Has(H239ParamAcknowledge))
	require.False(t, m.Generic.Has(H239ParamReject))
	require.EqualValues(t, 7, m.Generic.Params[H239ParamChannelID])

	m = one(t, EncodeH239TokenResponse(0, 7, false))
	require.True(t, m.Generic.Has(H239ParamReject))

	m = one(t, EncodeH239FlowControlReleaseResponse(7, true))
	require.Equal(t, H239FlowControlReleaseResponse, m.Generic.SubMessage)
	require.True(t, m.Generic.Has(H239ParamAcknowledge))

	rel := EncodeGeneric(Command, OIDH239Message, H239TokenRelease, []GenericParam{{ID: H239ParamTerminalLabel}, {ID: H239ParamChannelID, Value: 7}})
	ind := EncodeGeneric(Indication, OIDH239Message, H239TokenIndicateOwner, []GenericParam{{ID: H239ParamTerminalLabel}, {ID: H239ParamChannelID, Value: 7}})
	// Generic messages are fully decoded: another message can follow them in one buffer.
	ms, err := Decode(append(append(rel, ind...), EncodeTCSAck(9)...))
	require.NoError(t, err)
	require.Len(t, ms, 3)
	require.Equal(t, CmdGeneric, ms[0].Type)
	require.Equal(t, H239TokenRelease, ms[0].Generic.SubMessage)
	require.Equal(t, IndGeneric, ms[1].Type)
	require.Equal(t, H239TokenIndicateOwner, ms[1].Generic.SubMessage)
	require.Equal(t, RespTCSAck, ms[2].Type)

	// Another generic message identifier is decoded, not H.239.
	m = one(t, EncodeGeneric(Request, per.ParseOID("0.0.8.460.18.0"), 1, nil))
	require.False(t, m.Generic.IsH239())
}
