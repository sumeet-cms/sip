package bfcp

import (
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMessageRoundTrip(t *testing.T) {
	m := &Message{
		Version:       2,
		Responder:     true,
		Primitive:     FloorRequestStatus,
		ConferenceID:  0x01020304,
		TransactionID: 7,
		UserID:        2,
		Attrs:         []Attribute{FloorRequestInformation(9, StatusGranted, 3)},
	}
	b := m.Marshal()
	require.Equal(t, 0, len(b)%4)
	require.Equal(t, len(b), MessageLen(b))
	require.Equal(t, byte(2<<5|0x10), b[0])

	got, err := Parse(b)
	require.NoError(t, err)
	require.Equal(t, m.Primitive, got.Primitive)
	require.Equal(t, m.ConferenceID, got.ConferenceID)
	require.Equal(t, m.TransactionID, got.TransactionID)
	require.Equal(t, m.UserID, got.UserID)
	require.True(t, got.Responder)
	a, ok := got.Attr(AttrFloorRequestInformation)
	require.True(t, ok)
	frq, st, ok := a.RequestStatusOf()
	require.True(t, ok)
	require.Equal(t, uint16(9), frq)
	require.Equal(t, StatusGranted, st)
	// FLOOR-REQUEST-INFORMATION: 2 header + 2 ID + OVERALL-REQUEST-STATUS (8) + FLOOR-REQUEST-STATUS (8).
	require.Len(t, a.Body, 2+8+8)
}

// A FloorRequest as Poly and Cisco endpoints send it: version 1, FLOOR-ID 2, over TCP.
func TestParseFloorRequest(t *testing.T) {
	b := []byte{
		0x20, 0x01, 0x00, 0x01, // version 1, FloorRequest, 1 word of payload
		0x00, 0x00, 0x00, 0x01, // conference 1
		0x00, 0x05, 0x00, 0x02, // transaction 5, user 2
		0x05, 0x04, 0x00, 0x02, // FLOOR-ID (M) = 2
	}
	m, err := Parse(b)
	require.NoError(t, err)
	require.Equal(t, uint8(1), m.Version)
	require.Equal(t, FloorRequest, m.Primitive)
	require.Equal(t, []uint16{2}, m.FloorIDs())

	_, err = Parse(b[:len(b)-1])
	require.Error(t, err)
	b[0] = 0x60 // version 3
	_, err = Parse(b)
	require.ErrorIs(t, err, errVersion)
}

func request(ver uint8, p Primitive, conf uint32, tx uint16, attrs ...Attribute) []byte {
	return (&Message{Version: ver, Primitive: p, ConferenceID: conf, TransactionID: tx, UserID: 2, Attrs: attrs}).Marshal()
}

type events struct{ granted, released atomic.Int32 }

func newTestServer(ev *events) *Server {
	return NewServer(Config{
		ConferenceID: 1, UserID: 2, FloorID: 2,
		RemoteIP:   netip.MustParseAddr("127.0.0.1"),
		OnGranted:  func() { ev.granted.Add(1) },
		OnReleased: func() { ev.released.Add(1) },
	})
}

func readUDP(t *testing.T, c net.Conn) *Message {
	t.Helper()
	buf := make([]byte, 1500)
	require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	n, err := c.Read(buf)
	require.NoError(t, err)
	m, err := Parse(buf[:n])
	require.NoError(t, err)
	return m
}

func statusOf(t *testing.T, m *Message) (uint16, Status) {
	t.Helper()
	a, ok := m.Attr(AttrFloorRequestInformation)
	require.True(t, ok, "no FLOOR-REQUEST-INFORMATION in %v", m.Primitive)
	id, st, ok := a.RequestStatusOf()
	require.True(t, ok)
	return id, st
}

func TestServerUDP(t *testing.T) {
	var ev events
	s := newTestServer(&ev)
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer pc.Close()
	go s.ServeUDP(pc)

	c, err := net.Dial("udp4", pc.LocalAddr().String())
	require.NoError(t, err)
	defer c.Close()

	// Hello
	_, err = c.Write(request(2, Hello, 1, 1))
	require.NoError(t, err)
	m := readUDP(t, c)
	require.Equal(t, HelloAck, m.Primitive)
	require.True(t, m.Responder)
	require.Equal(t, uint16(1), m.TransactionID)

	// Subscribe to the floor.
	_, err = c.Write(request(2, FloorQuery, 1, 2, U16Attr(AttrFloorID, 2)))
	require.NoError(t, err)
	m = readUDP(t, c)
	require.Equal(t, FloorStatus, m.Primitive)
	require.Equal(t, []uint16{2}, m.FloorIDs())

	// Request the floor: granted at once, then a FloorStatus notification we ack.
	req := request(2, FloorRequest, 1, 3, U16Attr(AttrFloorID, 2))
	_, err = c.Write(req)
	require.NoError(t, err)
	m = readUDP(t, c)
	require.Equal(t, FloorRequestStatus, m.Primitive)
	frq, st := statusOf(t, m)
	require.Equal(t, StatusGranted, st)
	n := readUDP(t, c)
	require.Equal(t, FloorStatus, n.Primitive)
	require.False(t, n.Responder)
	require.NotZero(t, n.TransactionID)
	_, err = c.Write(request(2, FloorStatusAck, 1, n.TransactionID))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return ev.granted.Load() == 1 }, time.Second, 5*time.Millisecond)

	// A retransmitted request gets the same answer and is not handled again.
	_, err = c.Write(req)
	require.NoError(t, err)
	m = readUDP(t, c)
	require.Equal(t, FloorRequestStatus, m.Primitive)
	require.Equal(t, uint16(3), m.TransactionID)
	require.Equal(t, int32(1), ev.granted.Load())

	// Release.
	_, err = c.Write(request(2, FloorRelease, 1, 4, U16Attr(AttrFloorRequestID, frq)))
	require.NoError(t, err)
	m = readUDP(t, c)
	require.Equal(t, FloorRequestStatus, m.Primitive)
	_, st = statusOf(t, m)
	require.Equal(t, StatusReleased, st)
	n = readUDP(t, c) // the subscribed FloorStatus: the floor is free
	require.Equal(t, FloorStatus, n.Primitive)
	_, ok := n.Attr(AttrFloorRequestInformation)
	require.False(t, ok)
	_, err = c.Write(request(2, FloorStatusAck, 1, n.TransactionID))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return ev.released.Load() == 1 }, time.Second, 5*time.Millisecond)
	require.False(t, s.Granted())

	// Wrong floor, wrong conference.
	_, err = c.Write(request(2, FloorRequest, 1, 5, U16Attr(AttrFloorID, 9)))
	require.NoError(t, err)
	m = readUDP(t, c)
	require.Equal(t, Error, m.Primitive)
	a, _ := m.Attr(AttrErrorCode)
	require.Equal(t, byte(ErrInvalidFloorID), a.Body[0])
	_, err = c.Write(request(2, FloorRequest, 77, 6, U16Attr(AttrFloorID, 2)))
	require.NoError(t, err)
	m = readUDP(t, c)
	a, _ = m.Attr(AttrErrorCode)
	require.Equal(t, byte(ErrConferenceDoesNotExist), a.Body[0])
}

func TestServerUDPRetransmitsUnacked(t *testing.T) {
	old := T1
	T1 = 20 * time.Millisecond
	defer func() { T1 = old }()

	var ev events
	s := newTestServer(&ev)
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer pc.Close()
	go s.ServeUDP(pc)
	c, err := net.Dial("udp4", pc.LocalAddr().String())
	require.NoError(t, err)
	defer c.Close()

	_, _ = c.Write(request(2, FloorQuery, 1, 1, U16Attr(AttrFloorID, 2)))
	readUDP(t, c)
	_, _ = c.Write(request(2, FloorRequest, 1, 2, U16Attr(AttrFloorID, 2)))
	readUDP(t, c)          // FloorRequestStatus
	first := readUDP(t, c) // FloorStatus
	again := readUDP(t, c) // its retransmission
	require.Equal(t, FloorStatus, again.Primitive)
	require.Equal(t, first.TransactionID, again.TransactionID)
}

func TestServerTCP(t *testing.T) {
	var ev events
	s := newTestServer(&ev)
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	go s.ServeTCP(l)

	c, err := net.Dial("tcp4", l.Addr().String())
	require.NoError(t, err)
	read := func() *Message {
		t.Helper()
		require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
		hdr := make([]byte, HeaderLen)
		_, err := io.ReadFull(c, hdr)
		require.NoError(t, err)
		b := make([]byte, MessageLen(hdr))
		copy(b, hdr)
		_, err = io.ReadFull(c, b[HeaderLen:])
		require.NoError(t, err)
		m, err := Parse(b)
		require.NoError(t, err)
		return m
	}

	// Two messages in one segment.
	_, err = c.Write(append(request(1, Hello, 1, 1), request(1, FloorRequest, 1, 2, U16Attr(AttrFloorID, 2))...))
	require.NoError(t, err)
	require.Equal(t, HelloAck, read().Primitive)
	m := read()
	require.Equal(t, FloorRequestStatus, m.Primitive)
	require.False(t, m.Responder, "no R bit in version 1")
	_, st := statusOf(t, m)
	require.Equal(t, StatusGranted, st)
	require.Eventually(t, func() bool { return ev.granted.Load() == 1 }, time.Second, 5*time.Millisecond)

	// Dropping the connection releases the floor.
	require.NoError(t, c.Close())
	require.Eventually(t, func() bool { return ev.released.Load() == 1 }, time.Second, 5*time.Millisecond)
	require.False(t, s.Granted())
}

func TestServerCloseRevokes(t *testing.T) {
	var ev events
	s := newTestServer(&ev)
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	go s.ServeTCP(l)
	c, err := net.Dial("tcp4", l.Addr().String())
	require.NoError(t, err)
	defer c.Close()

	_, err = c.Write(request(1, FloorRequest, 1, 1, U16Attr(AttrFloorID, 2)))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return ev.granted.Load() == 1 }, time.Second, 5*time.Millisecond)
	buf := make([]byte, 256)
	_, _ = c.Read(buf) // the grant

	s.Close()
	require.Equal(t, int32(1), ev.released.Load())
	require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	n, err := c.Read(buf)
	require.NoError(t, err)
	m, err := Parse(buf[:n])
	require.NoError(t, err)
	require.Equal(t, FloorRequestStatus, m.Primitive)
	require.Zero(t, m.TransactionID)
	_, st := statusOf(t, m)
	require.Equal(t, StatusRevoked, st)
}
