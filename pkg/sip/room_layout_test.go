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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/livekit/sip/pkg/config"
)

func layoutPerson(sid, identity string, state livekit.ParticipantInfo_State) *livekit.ParticipantInfo {
	return &livekit.ParticipantInfo{Sid: sid, Identity: identity, State: state, Kind: livekit.ParticipantInfo_STANDARD}
}

// layoutTarget is what the selector wants on screen, and the number of people besides the call.
func layoutTarget(vo *roomVideoOut) (string, int) {
	vo.mu.Lock()
	defer vo.mu.Unlock()
	return vo.target, len(vo.people)
}

// TestRoomLayoutFollowsJoinsAndLeaves drives the SDK's participant updates through the room
// callbacks, as LiveKit sends them during a call: a 3rd person joining an answered 1:1 call
// selects the grid, and leaving selects the speaker's camera again.
func TestRoomLayoutFollowsJoinsAndLeaves(t *testing.T) {
	r := NewRoom(logger.NewTestLogger(t), &RoomStats{})
	t.Cleanup(func() { _ = r.Close() })
	sdk := lksdk.NewRoom(r.newRoomCallback(&config.Config{}, RoomConfig{}))
	sdk.SetLogger(newRoomOverrideLogger(r.log))
	r.room.Store(sdk)
	r.ready.Break()

	alice := layoutPerson("PA_alice", "alice", livekit.ParticipantInfo_ACTIVE)
	alice.Tracks = []*livekit.TrackInfo{{
		Sid: "TR_alice_cam", Type: livekit.TrackType_VIDEO, Source: livekit.TrackSource_CAMERA, MimeType: "video/h264",
	}}
	sdk.OnRoomJoined(testRoomInfo(), testLocalInfo("PA_sip_1"), []*livekit.ParticipantInfo{alice}, &livekit.ServerInfo{}, nil)
	r.Subscribe() // the call is answered

	comp := &fakeComposite{}
	r.SetVideoOutput(&fakeVideoOut{}, videoOutSettings{Tier: tier720p, Composite: comp.start, GridWhenGroup: true})
	vo := r.videoOut.Load()
	require.NotNil(t, vo)
	// This SDK room has no connection, so its publications cannot subscribe: the selector keeps
	// retrying. Give the camera a publication that can.
	vo.mu.Lock()
	vo.tracks["TR_alice_cam"].pub = camera("TR_alice_cam")
	vo.mu.Unlock()
	require.Eventually(t, func() bool { return pending(vo) == "TR_alice_cam" }, 3*time.Second, 10*time.Millisecond,
		"1:1: the other person's camera")
	_, people := layoutTarget(vo)
	require.Equal(t, 1, people)

	// Bob joins.
	sdk.OnParticipantUpdate([]*livekit.ParticipantInfo{layoutPerson("PA_bob", "bob", livekit.ParticipantInfo_ACTIVE)})
	require.Eventually(t, func() bool {
		target, people := layoutTarget(vo)
		return target == compositeSourceID && people == 2
	}, 2*time.Second, 10*time.Millisecond, "3 people: the grid")
	require.Eventually(t, func() bool { return pending(vo) == compositeSourceID }, time.Second, 10*time.Millisecond)

	// Bob leaves.
	sdk.OnParticipantUpdate([]*livekit.ParticipantInfo{layoutPerson("PA_bob", "bob", livekit.ParticipantInfo_DISCONNECTED)})
	require.Eventually(t, func() bool {
		target, people := layoutTarget(vo)
		return target == "TR_alice_cam" && people == 1
	}, 2*time.Second, 10*time.Millisecond, "1:1 again: the camera")
}
