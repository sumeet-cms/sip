package sip

import (
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	psdp "github.com/pion/sdp/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/livekit/media-sdk/sdp"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/sip/pkg/bfcp"
	"github.com/livekit/sip/pkg/config"
)

// Shaped like a Poly Group Series / Studio X offer: BFCP over TCP, c-s, its own conference,
// user and floor IDs, both BFCP versions.
const polyContentOffer = `v=0
o=- 1 1 IN IP4 127.0.0.1
s=-
c=IN IP4 127.0.0.1
t=0 0
m=audio 5004 RTP/AVP 8
a=rtpmap:8 PCMA/8000
a=sendrecv
m=video 5006 RTP/AVP 109
a=rtpmap:109 H264/90000
a=fmtp:109 profile-level-id=428016;packetization-mode=1
a=rtcp-fb:* ccm fir
a=content:main
a=label:1
a=sendrecv
m=application 5070 TCP/BFCP *
a=floorctrl:c-s
a=confid:4
a=userid:7
a=floorid:1 mstrm:3
a=setup:actpass
a=connection:new
a=bfcpver:1 2
m=video 5008 RTP/AVP 109
a=rtpmap:109 H264/90000
a=fmtp:109 profile-level-id=428016;packetization-mode=1
a=rtcp-fb:* ccm fir
a=content:slides
a=label:3
a=sendrecv
`

func newContentTestPort(t *testing.T, udp, tcp bool) *mediaPort {
	return newTestPort(t, logger.NewTestLogger(t), newTestConn(1), &MediaOptions{
		IP:    newIP("127.0.0.1"),
		Video: &VideoOptions{MaxBitrateKbps: 1500, Content: &ContentOptions{MaxBitrateKbps: 1000, UDP: udp, TCP: tcp}},
	}, RoomSampleRate)
}

func attr(m *psdp.MediaDescription, key string) string {
	v, _ := m.Attribute(key)
	return v
}

func TestContentAnswerCiscoUDP(t *testing.T) {
	m := newContentTestPort(t, true, true)
	require.NotNil(t, m.Content())
	var floor atomic.Int32 // 1 granted, -1 released
	m.Content().OnFloor(func(g bool) {
		if g {
			floor.Store(1)
		} else {
			floor.Store(-1)
		}
	})

	answerData, err := m.GenerateAnswer(crlfSDP(ciscoVideoOffer))
	require.NoError(t, err)
	ans := parseSDP(t, answerData)
	require.Len(t, ans.MediaDescriptions, 4)
	video, slides, app := ans.MediaDescriptions[1], ans.MediaDescriptions[2], ans.MediaDescriptions[3]

	assert.Equal(t, m.video.Port(), video.MediaName.Port.Value, "main video unchanged")
	assert.Equal(t, "main", attr(video, "content"))

	assert.Equal(t, m.Content().Video().Port(), slides.MediaName.Port.Value)
	assert.Equal(t, []string{"126"}, slides.MediaName.Formats)
	assert.Equal(t, "slides", attr(slides, "content"))
	assert.Equal(t, "12", attr(slides, "label"))
	_, recvonly := slides.Attribute("recvonly")
	assert.True(t, recvonly, "we only receive the presentation")
	_, sendrecv := slides.Attribute("sendrecv")
	assert.False(t, sendrecv)
	assert.Contains(t, string(answerData), "b=TIAS:1000000", "content bitrate")

	require.NotZero(t, app.MediaName.Port.Value)
	assert.Equal(t, []string{"UDP", "BFCP"}, app.MediaName.Protos)
	assert.Equal(t, "s-only", attr(app, "floorctrl"))
	assert.Equal(t, "2 mstrm:12", attr(app, "floorid"))
	assert.Equal(t, "2", attr(app, "userid"))
	confID, err := strconv.ParseUint(attr(app, "confid"), 10, 32)
	require.NoError(t, err)
	assert.NotZero(t, confID)
	_, hasSetup := app.Attribute("setup")
	assert.False(t, hasSetup, "no a=setup over UDP")

	require.True(t, m.Content().Video().started())
	assert.Equal(t, "127.0.0.1:5008", m.Content().Video().Config().Remote.String())

	// The endpoint asks for the floor: granted.
	c, err := net.Dial("udp4", "127.0.0.1:"+strconv.Itoa(app.MediaName.Port.Value))
	require.NoError(t, err)
	defer c.Close()
	req := &bfcp.Message{Version: 2, Primitive: bfcp.FloorRequest, ConferenceID: uint32(confID), TransactionID: 1, UserID: 2,
		Attrs: []bfcp.Attribute{bfcp.U16Attr(bfcp.AttrFloorID, 2)}}
	_, err = c.Write(req.Marshal())
	require.NoError(t, err)
	buf := make([]byte, 1500)
	require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	n, err := c.Read(buf)
	require.NoError(t, err)
	resp, err := bfcp.Parse(buf[:n])
	require.NoError(t, err)
	require.Equal(t, bfcp.FloorRequestStatus, resp.Primitive)
	require.Eventually(t, func() bool { return floor.Load() == 1 }, time.Second, 5*time.Millisecond)

	// A re-INVITE keeping the streams keeps the BFCP port and the floor.
	again, err := m.GenerateAnswer(crlfSDP(ciscoVideoOffer))
	require.NoError(t, err)
	assert.Equal(t, app.MediaName.Port.Value, parseSDP(t, again).MediaDescriptions[3].MediaName.Port.Value)
	assert.Equal(t, int32(1), floor.Load())

	// A re-INVITE removing the presentation releases the floor.
	removed := strings.Replace(ciscoVideoOffer, "m=video 5008 ", "m=video 0 ", 1)
	removed = strings.Replace(removed, "m=application 5070 ", "m=application 0 ", 1)
	_, err = m.GenerateAnswer(crlfSDP(removed))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return floor.Load() == -1 }, time.Second, 5*time.Millisecond)
}

func TestContentAnswerPolyTCP(t *testing.T) {
	m := newContentTestPort(t, true, true)
	var granted atomic.Bool
	m.Content().OnFloor(granted.Store)

	answerData, err := m.GenerateAnswer(crlfSDP(polyContentOffer))
	require.NoError(t, err)
	ans := parseSDP(t, answerData)
	require.Len(t, ans.MediaDescriptions, 4)
	app, slides := ans.MediaDescriptions[2], ans.MediaDescriptions[3]

	assert.Equal(t, "3", attr(slides, "label"))
	require.NotZero(t, slides.MediaName.Port.Value)

	require.NotZero(t, app.MediaName.Port.Value)
	assert.Equal(t, []string{"TCP", "BFCP"}, app.MediaName.Protos)
	assert.Equal(t, "passive", attr(app, "setup"))
	assert.Equal(t, "new", attr(app, "connection"))
	assert.Equal(t, "4", attr(app, "confid"), "the endpoint's conference ID kept")
	assert.Equal(t, "7", attr(app, "userid"))
	assert.Equal(t, "1 mstrm:3", attr(app, "floorid"))
	assert.Equal(t, "1", attr(app, "bfcpver"), "version 1 over TCP")

	c, err := net.Dial("tcp4", "127.0.0.1:"+strconv.Itoa(app.MediaName.Port.Value))
	require.NoError(t, err)
	req := &bfcp.Message{Version: 1, Primitive: bfcp.FloorRequest, ConferenceID: 4, TransactionID: 1, UserID: 7,
		Attrs: []bfcp.Attribute{bfcp.U16Attr(bfcp.AttrFloorID, 1)}}
	_, err = c.Write(req.Marshal())
	require.NoError(t, err)
	hdr := make([]byte, bfcp.HeaderLen)
	require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, err = io.ReadFull(c, hdr)
	require.NoError(t, err)
	require.Equal(t, byte(bfcp.FloorRequestStatus), hdr[1])
	require.Eventually(t, granted.Load, time.Second, 5*time.Millisecond)

	// The endpoint drops the connection: the floor is released.
	require.NoError(t, c.Close())
	require.Eventually(t, func() bool { return !granted.Load() }, time.Second, 5*time.Millisecond)
}

func TestContentDeclined(t *testing.T) {
	t.Run("transport not allowed", func(t *testing.T) {
		m := newContentTestPort(t, false, true) // TCP only; Cisco offers UDP
		answerData, err := m.GenerateAnswer(crlfSDP(ciscoVideoOffer))
		require.NoError(t, err)
		ans := parseSDP(t, answerData)
		assert.NotZero(t, ans.MediaDescriptions[1].MediaName.Port.Value, "main video kept")
		assert.Zero(t, ans.MediaDescriptions[2].MediaName.Port.Value)
		assert.Zero(t, ans.MediaDescriptions[3].MediaName.Port.Value)
		assert.False(t, m.Content().Video().started())
	})
	t.Run("floor names another stream", func(t *testing.T) {
		m := newContentTestPort(t, true, true)
		offer := strings.Replace(ciscoVideoOffer, "a=floorid:2 mstrm:12", "a=floorid:2 mstrm:99", 1)
		answerData, err := m.GenerateAnswer(crlfSDP(offer))
		require.NoError(t, err)
		ans := parseSDP(t, answerData)
		assert.Zero(t, ans.MediaDescriptions[2].MediaName.Port.Value)
		assert.Zero(t, ans.MediaDescriptions[3].MediaName.Port.Value)
	})
	t.Run("endpoint is server only", func(t *testing.T) {
		m := newContentTestPort(t, true, true)
		offer := strings.Replace(ciscoVideoOffer, "a=floorctrl:c-s", "a=floorctrl:s-only", 1)
		answerData, err := m.GenerateAnswer(crlfSDP(offer))
		require.NoError(t, err)
		ans := parseSDP(t, answerData)
		assert.Zero(t, ans.MediaDescriptions[2].MediaName.Port.Value)
		assert.Zero(t, ans.MediaDescriptions[3].MediaName.Port.Value)
	})
	t.Run("off for the call", func(t *testing.T) {
		m := newVideoTestPort(t, sdp.EncryptionNone)
		assert.Nil(t, m.Content())
		answerData, err := m.GenerateAnswer(crlfSDP(ciscoVideoOffer))
		require.NoError(t, err)
		ans := parseSDP(t, answerData)
		assert.Zero(t, ans.MediaDescriptions[2].MediaName.Port.Value)
		assert.Zero(t, ans.MediaDescriptions[3].MediaName.Port.Value)
	})
}

func TestWithContent(t *testing.T) {
	conf := &config.Config{}
	conf.Video.Enabled = true
	require.NoError(t, conf.Video.Content.ApplyDefaultsForTest())

	assert.Nil(t, withContent(videoOptions(conf, nil), conf, true).Content, "off in the config")
	conf.Video.Content.Enabled = true
	assert.Nil(t, withContent(videoOptions(conf, nil), conf, false).Content, "account without content_sharing")
	o := withContent(videoOptions(conf, nil), conf, true)
	require.NotNil(t, o.Content)
	assert.True(t, o.Content.UDP)
	assert.True(t, o.Content.TCP)
	assert.Equal(t, 1536, o.Content.MaxBitrateKbps)
	assert.Nil(t, withContent(nil, conf, true), "audio-only call")

	conf.Video.Content.Transports = []string{"tcp"}
	o = withContent(videoOptions(conf, nil), conf, true)
	assert.False(t, o.Content.UDP)
	assert.True(t, o.Content.TCP)
}
