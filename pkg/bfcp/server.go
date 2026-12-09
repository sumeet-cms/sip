package bfcp

import (
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/livekit/protocol/logger"
)

// UDP timers (RFC 8855 §8): T1 is the first retransmission interval of a message we send and
// expect an answer to, doubled for each retransmission; a response is kept T2 to answer
// retransmitted requests without handling them twice.
var (
	T1             = 500 * time.Millisecond
	T2             = 10 * time.Second
	maxRetransmits = 3
)

// Config describes the one floor of a call and the client allowed to ask for it.
type Config struct {
	Log logger.Logger
	// ConferenceID and UserID are the values we gave the endpoint (a=confid, a=userid). A message
	// for another conference is refused; the user ID is not checked, as endpoints differ.
	ConferenceID uint32
	UserID       uint16
	// FloorID is the presentation floor (a=floorid).
	FloorID uint16
	// RemoteIP, when valid, is the only address UDP messages are taken from.
	RemoteIP netip.Addr
	// OnGranted is called when the floor is granted, OnReleased when it is no longer: released,
	// revoked, or its transport closed. They are called in turn, from the server's goroutine.
	OnGranted  func()
	OnReleased func()
}

// Server is the floor control server of one call: it grants its single floor to whoever asks.
type Server struct {
	conf Config
	log  logger.Logger

	mu         sync.Mutex
	out        transport // where server-initiated messages go; nil before the first message
	version    uint8     // the version the client last used
	granted    bool
	frqID      uint16 // the floor request ID of the current (or last) request
	nextFrqID  uint16
	nextTxID   uint16
	subscribed bool                  // the client asked for FloorStatus (FloorQuery)
	pending    map[uint16]*pendingTx // server-initiated UDP transactions awaiting an ack
	cache      map[uint16]cachedResp // UDP responses, by transaction ID
	closed     bool

	cbmu sync.Mutex // serializes callbacks
}

type pendingTx struct {
	msg   []byte
	timer *time.Timer
	tries int
}

type cachedResp struct {
	msg []byte
	at  time.Time
}

// transport sends messages to the client.
type transport interface {
	send(b []byte) error
	reliable() bool
}

// NewServer returns a server for one floor; serve it with ServeUDP or ServeTCP.
func NewServer(conf Config) *Server {
	if conf.Log == nil {
		conf.Log = logger.GetLogger()
	}
	return &Server{
		conf:      conf,
		log:       conf.Log.WithComponent("bfcp"),
		nextFrqID: 1,
		nextTxID:  1,
		pending:   make(map[uint16]*pendingTx),
		cache:     make(map[uint16]cachedResp),
	}
}

// Granted reports whether the floor is currently granted.
func (s *Server) Granted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.granted
}

// Close revokes a granted floor (telling the client, best effort) and stops the server. The
// caller closes the connections it passed to Serve.
func (s *Server) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	wasGranted := s.granted
	if s.granted && s.out != nil {
		s.granted = false
		// One unsolicited FloorRequestStatus, without waiting for its ack.
		msg := s.serverMessageLocked(FloorRequestStatus, FloorRequestInformation(s.frqID, StatusRevoked, s.conf.FloorID))
		_ = s.out.send(msg)
	}
	s.granted = false
	for id, p := range s.pending {
		p.timer.Stop()
		delete(s.pending, id)
	}
	s.mu.Unlock()
	if wasGranted {
		s.released()
	}
}

// ServeUDP reads BFCP over UDP from conn until it is closed.
func (s *Server) ServeUDP(conn net.PacketConn) {
	buf := make([]byte, MaxMessageLen)
	for {
		n, addr, err := conn.ReadFrom(buf)
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				s.log.Debugw("udp read failed", "error", err)
			}
			return
		}
		ua, ok := addr.(*net.UDPAddr)
		if !ok {
			continue
		}
		if s.conf.RemoteIP.IsValid() && ua.AddrPort().Addr().Unmap() != s.conf.RemoteIP.Unmap() {
			s.log.Debugw("dropping message from another address", "from", addr)
			continue
		}
		s.handle(&udpTransport{conn: conn, addr: ua}, append([]byte(nil), buf[:n]...))
	}
}

// ServeTCP accepts BFCP connections on l until it is closed. A new connection replaces the
// previous one (an endpoint reconnecting); closing the connection releases the floor.
func (s *Server) ServeTCP(l net.Listener) {
	var prev net.Conn
	defer func() {
		if prev != nil {
			_ = prev.Close()
		}
	}()
	for {
		c, err := l.Accept()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				s.log.Debugw("tcp accept failed", "error", err)
			}
			return
		}
		if s.conf.RemoteIP.IsValid() {
			if ta, ok := c.RemoteAddr().(*net.TCPAddr); ok && ta.AddrPort().Addr().Unmap() != s.conf.RemoteIP.Unmap() {
				s.log.Infow("refusing a connection from another address", "from", c.RemoteAddr())
				_ = c.Close()
				continue
			}
		}
		if prev != nil {
			_ = prev.Close()
		}
		prev = c
		go s.serveConn(c)
	}
}

func (s *Server) serveConn(c net.Conn) {
	t := &tcpTransport{conn: c}
	defer func() {
		_ = c.Close()
		s.mu.Lock()
		current := s.out == transport(t)
		wasGranted := current && s.granted
		if current {
			s.out = nil
			s.granted = false
			s.subscribed = false
		}
		s.mu.Unlock()
		if wasGranted {
			s.log.Infow("connection closed: floor released")
			s.released()
		}
	}()
	hdr := make([]byte, HeaderLen)
	for {
		if _, err := io.ReadFull(c, hdr); err != nil {
			return
		}
		n := MessageLen(hdr)
		if hdr[0]&0x08 != 0 {
			n += 4 // fragment offset and length
		}
		if n > MaxMessageLen {
			s.log.Infow("message too long: closing", "length", n)
			return
		}
		msg := make([]byte, n)
		copy(msg, hdr)
		if _, err := io.ReadFull(c, msg[HeaderLen:]); err != nil {
			return
		}
		s.handle(t, msg)
	}
}

// handle processes one message from the client.
func (s *Server) handle(t transport, b []byte) {
	m, err := Parse(b)
	if m == nil {
		return // shorter than a header: nothing to answer
	}
	if errors.Is(err, errVersion) {
		s.respondError(t, m, ErrUnsupportedVersion)
		return
	}
	if err != nil {
		s.log.Infow("cannot parse message", "error", err, "primitive", m.Primitive)
		s.respondError(t, m, ErrUnableToParse)
		return
	}
	if m.Fragmented {
		s.log.Infow("fragmented message not supported", "primitive", m.Primitive)
		return
	}

	var (
		resp     []byte
		granted  bool
		released bool
	)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.out = t
	s.version = m.Version
	s.expireCacheLocked()

	switch m.Primitive {
	case FloorRequestStatusAck, FloorStatusAck, GoodbyeAck:
		if p, ok := s.pending[m.TransactionID]; ok {
			p.timer.Stop()
			delete(s.pending, m.TransactionID)
		}
		s.mu.Unlock()
		return
	case Error:
		if p, ok := s.pending[m.TransactionID]; ok {
			p.timer.Stop()
			delete(s.pending, m.TransactionID)
		}
		s.mu.Unlock()
		if a, ok := m.Attr(AttrErrorCode); ok && len(a.Body) > 0 {
			s.log.Infow("client reported an error", "code", a.Body[0])
		}
		return
	}

	// A request from the client: answer a retransmission from the cache (UDP).
	if !t.reliable() && m.TransactionID != 0 {
		if c, ok := s.cache[m.TransactionID]; ok {
			s.mu.Unlock()
			_ = t.send(c.msg)
			return
		}
	}
	if m.ConferenceID != s.conf.ConferenceID {
		resp = s.errorLocked(m, ErrConferenceDoesNotExist)
	} else if a, ok := unknownMandatory(m); ok {
		resp = s.errorLocked(m, ErrUnknownMandatoryAttribute, byte(a)<<1)
	} else {
		switch m.Primitive {
		case Hello:
			resp = s.responseLocked(m, HelloAck,
				SupportedPrimitivesAttr(FloorRequest, FloorRelease, FloorRequestQuery, FloorRequestStatus,
					FloorQuery, FloorStatus, Hello, HelloAck, Error, FloorRequestStatusAck, FloorStatusAck,
					Goodbye, GoodbyeAck),
				SupportedAttributesAttr(AttrBeneficiaryID, AttrFloorID, AttrFloorRequestID, AttrPriority,
					AttrRequestStatus, AttrErrorCode, AttrErrorInfo, AttrParticipantProvidedInfo,
					AttrStatusInfo, AttrSupportedAttributes, AttrSupportedPrimitives, AttrUserDisplayName,
					AttrUserURI, AttrBeneficiaryInformation, AttrFloorRequestInformation,
					AttrRequestedByInformation, AttrFloorRequestStatus, AttrOverallRequestStatus))
		case FloorRequest:
			resp, granted = s.floorRequestLocked(m)
		case FloorRelease:
			resp, released = s.floorReleaseLocked(m)
		case FloorRequestQuery:
			id, ok := m.FloorRequestID()
			if !ok || id != s.frqID || s.frqID == 0 {
				resp = s.errorLocked(m, ErrFloorRequestIDDoesNotExist)
			} else {
				resp = s.responseLocked(m, FloorRequestStatus, FloorRequestInformation(s.frqID, s.statusLocked(), s.conf.FloorID))
			}
		case FloorQuery:
			resp = s.floorQueryLocked(m)
		case Goodbye:
			resp = s.responseLocked(m, GoodbyeAck)
			released = s.granted
			s.granted = false
			s.subscribed = false
		default:
			resp = s.errorLocked(m, ErrUnknownPrimitive)
		}
	}
	if !t.reliable() && m.TransactionID != 0 {
		s.cache[m.TransactionID] = cachedResp{msg: resp, at: time.Now()}
	}
	var notify []byte
	if (granted || released) && s.subscribed {
		notify = s.floorStatusNotificationLocked()
	}
	s.mu.Unlock()

	if err := t.send(resp); err != nil {
		s.log.Debugw("send failed", "error", err)
	}
	if notify != nil {
		s.sendServerMessage(notify)
	}
	if granted {
		s.log.Infow("floor granted", "floorID", s.conf.FloorID)
		s.cbmu.Lock()
		if s.conf.OnGranted != nil {
			s.conf.OnGranted()
		}
		s.cbmu.Unlock()
	}
	if released {
		s.log.Infow("floor released", "floorID", s.conf.FloorID)
		s.released()
	}
}

func (s *Server) released() {
	s.cbmu.Lock()
	defer s.cbmu.Unlock()
	if s.conf.OnReleased != nil {
		s.conf.OnReleased()
	}
}

// unknownMandatory returns the first attribute with the M bit that we don't understand.
func unknownMandatory(m *Message) (AttrType, bool) {
	for _, a := range m.Attrs {
		if a.Mandatory && !knownAttr(a.Type) {
			return a.Type, true
		}
	}
	return 0, false
}

func (s *Server) statusLocked() Status {
	if s.granted {
		return StatusGranted
	}
	return StatusReleased
}

func (s *Server) floorRequestLocked(m *Message) ([]byte, bool) {
	floors := m.FloorIDs()
	if len(floors) == 0 {
		return s.errorLocked(m, ErrUnableToParse), false
	}
	for _, f := range floors {
		if f != s.conf.FloorID {
			return s.errorLocked(m, ErrInvalidFloorID, u16(f)...), false
		}
	}
	if _, ok := m.Attr(AttrBeneficiaryID); ok {
		// Third-party requests are for chairs; there are none here.
		return s.errorLocked(m, ErrUnauthorizedOperation), false
	}
	if s.granted {
		// Asked again while granted (a lost answer, over TCP): it still holds the floor.
		return s.responseLocked(m, FloorRequestStatus, FloorRequestInformation(s.frqID, StatusGranted, s.conf.FloorID)), false
	}
	s.frqID = s.nextFrqID
	s.nextFrqID++
	if s.nextFrqID == 0 {
		s.nextFrqID = 1
	}
	s.granted = true
	return s.responseLocked(m, FloorRequestStatus, FloorRequestInformation(s.frqID, StatusGranted, s.conf.FloorID)), true
}

func (s *Server) floorReleaseLocked(m *Message) ([]byte, bool) {
	id, ok := m.FloorRequestID()
	if !ok {
		return s.errorLocked(m, ErrUnableToParse), false
	}
	if id != s.frqID || s.frqID == 0 {
		return s.errorLocked(m, ErrFloorRequestIDDoesNotExist), false
	}
	was := s.granted
	s.granted = false
	return s.responseLocked(m, FloorRequestStatus, FloorRequestInformation(id, StatusReleased, s.conf.FloorID)), was
}

func (s *Server) floorQueryLocked(m *Message) []byte {
	floors := m.FloorIDs()
	for _, f := range floors {
		if f != s.conf.FloorID {
			return s.errorLocked(m, ErrInvalidFloorID, u16(f)...)
		}
	}
	// An empty FloorQuery cancels the subscription (RFC 8855 §13.5).
	s.subscribed = len(floors) > 0
	if !s.subscribed {
		return s.responseLocked(m, FloorStatus)
	}
	return s.responseLocked(m, FloorStatus, s.floorStatusAttrsLocked()...)
}

// floorStatusAttrsLocked describes the floor: FLOOR-ID, then the granted request, if any.
func (s *Server) floorStatusAttrsLocked() []Attribute {
	attrs := []Attribute{U16Attr(AttrFloorID, s.conf.FloorID)}
	if s.granted {
		attrs = append(attrs, FloorRequestInformation(s.frqID, StatusGranted, s.conf.FloorID))
	}
	return attrs
}

func (s *Server) floorStatusNotificationLocked() []byte {
	return s.serverMessageLocked(FloorStatus, s.floorStatusAttrsLocked()...)
}

// responseLocked answers m, in its transaction.
func (s *Server) responseLocked(m *Message, p Primitive, attrs ...Attribute) []byte {
	r := &Message{
		Version:       m.Version,
		Responder:     m.Version >= 2,
		Primitive:     p,
		ConferenceID:  s.conf.ConferenceID,
		TransactionID: m.TransactionID,
		UserID:        m.UserID,
		Attrs:         attrs,
	}
	return r.Marshal()
}

func (s *Server) errorLocked(m *Message, code ErrorCode, details ...byte) []byte {
	s.log.Infow("refusing request", "primitive", m.Primitive, "code", code)
	r := &Message{
		Version:       m.Version,
		Responder:     m.Version >= 2,
		Primitive:     Error,
		ConferenceID:  m.ConferenceID,
		TransactionID: m.TransactionID,
		UserID:        m.UserID,
		Attrs:         []Attribute{ErrorCodeAttr(code, details...)},
	}
	return r.Marshal()
}

func (s *Server) respondError(t transport, m *Message, code ErrorCode) {
	if m.Version != 1 && m.Version != 2 {
		m.Version = 1
		if !t.reliable() {
			m.Version = 2
		}
	}
	s.mu.Lock()
	b := s.errorLocked(m, code)
	s.mu.Unlock()
	_ = t.send(b)
}

// serverMessageLocked builds a message we start: transaction ID 0 over TCP; over UDP a new one,
// which the client acks (RFC 8855 §8).
func (s *Server) serverMessageLocked(p Primitive, attrs ...Attribute) []byte {
	var tx uint16
	if s.out != nil && !s.out.reliable() {
		tx = s.nextTxID
		s.nextTxID++
		if s.nextTxID == 0 {
			s.nextTxID = 1
		}
	}
	ver := s.version
	if ver == 0 {
		ver = 1
	}
	m := &Message{
		Version:       ver,
		Primitive:     p,
		ConferenceID:  s.conf.ConferenceID,
		TransactionID: tx,
		UserID:        s.conf.UserID,
		Attrs:         attrs,
	}
	return m.Marshal()
}

// sendServerMessage sends a message we started, retransmitting it over UDP until acked.
func (s *Server) sendServerMessage(b []byte) {
	s.mu.Lock()
	t := s.out
	if t == nil || s.closed {
		s.mu.Unlock()
		return
	}
	if !t.reliable() {
		tx := uint16(b[8])<<8 | uint16(b[9])
		p := &pendingTx{msg: b}
		p.timer = time.AfterFunc(T1, func() { s.retransmit(tx, T1) })
		s.pending[tx] = p
	}
	s.mu.Unlock()
	_ = t.send(b)
}

func (s *Server) retransmit(tx uint16, interval time.Duration) {
	s.mu.Lock()
	p, ok := s.pending[tx]
	if !ok || s.out == nil || s.closed {
		s.mu.Unlock()
		return
	}
	if p.tries >= maxRetransmits {
		delete(s.pending, tx)
		s.mu.Unlock()
		s.log.Infow("client did not acknowledge a message", "transactionID", tx)
		return
	}
	p.tries++
	interval *= 2
	p.timer = time.AfterFunc(interval, func() { s.retransmit(tx, interval) })
	t := s.out
	s.mu.Unlock()
	_ = t.send(p.msg)
}

func (s *Server) expireCacheLocked() {
	now := time.Now()
	for id, c := range s.cache {
		if now.Sub(c.at) > T2 {
			delete(s.cache, id)
		}
	}
}

type udpTransport struct {
	conn net.PacketConn
	addr net.Addr
}

func (u *udpTransport) send(b []byte) error {
	_, err := u.conn.WriteTo(b, u.addr)
	return err
}

func (u *udpTransport) reliable() bool { return false }

type tcpTransport struct {
	mu   sync.Mutex
	conn net.Conn
}

func (t *tcpTransport) send(b []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	_ = t.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err := t.conn.Write(b)
	return err
}

func (t *tcpTransport) reliable() bool { return true }
