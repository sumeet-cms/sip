package sip

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	psdp "github.com/pion/sdp/v3"

	"github.com/livekit/media-sdk/sdp"
	"github.com/livekit/media-sdk/srtp"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/sip/pkg/bfcp"
)

// Content sharing (presentation) from SIP endpoints, RFC 4796 and RFC 8856 (BFCP in SDP):
//
//	m=video 5004 RTP/AVP 96      a=content:slides  a=label:3
//	m=application 5070 UDP/BFCP * a=floorctrl:c-s   a=floorid:2 mstrm:3  a=confid:1  a=userid:2
//
// We accept the slides stream receive-only and become the floor control server (s-only) of its
// floor. When the endpoint asks for the floor (its Share button), it is granted and the stream is
// published to the room as a screen share, until the floor is released.

var (
	errNoContentPair = errors.New("no presentation stream with its BFCP floor")
	errBFCPTransport = errors.New("unsupported BFCP transport")
	errBFCPRole      = errors.New("the endpoint cannot be a BFCP client")
	errBFCPSetup     = errors.New("the endpoint wants us to open the BFCP connection")
)

// slidesLabel reports whether m is a presentation stream (a=content:slides) and returns its
// a=label, which may be empty.
func slidesLabel(m *psdp.MediaDescription) (string, bool) {
	if m.MediaName.Media != "video" || m.MediaName.Port.Value == 0 {
		return "", false
	}
	content, ok := m.Attribute("content")
	if !ok || !slices.Contains(strings.Fields(strings.ReplaceAll(content, ",", " ")), "slides") {
		return "", false
	}
	label, _ := m.Attribute("label")
	return strings.TrimSpace(label), true
}

// bfcpOffer is an offered BFCP m-line (RFC 8856).
type bfcpOffer struct {
	udp       bool // UDP/BFCP; else TCP/BFCP
	floorctrl []string
	confID    uint32
	hasConfID bool
	userID    uint16
	hasUserID bool
	floors    map[uint16][]string // floor ID -> the labels of its streams
	setup     string
	versions  []int // a=bfcpver; empty when absent
	remote    netip.Addr
}

// parseBFCPOffer reads an offered m=application BFCP line. TLS transports are refused.
func parseBFCPOffer(sess *psdp.SessionDescription, m *psdp.MediaDescription) (*bfcpOffer, error) {
	if m.MediaName.Media != "application" || m.MediaName.Port.Value == 0 {
		return nil, errBFCPTransport
	}
	o := &bfcpOffer{floors: make(map[uint16][]string)}
	switch strings.ToUpper(strings.Join(m.MediaName.Protos, "/")) {
	case "UDP/BFCP":
		o.udp = true
	case "TCP/BFCP":
	default:
		return nil, errBFCPTransport
	}
	for _, a := range m.Attributes {
		v := strings.TrimSpace(a.Value)
		switch strings.ToLower(a.Key) {
		case "floorctrl":
			o.floorctrl = append(o.floorctrl, strings.Fields(strings.ToLower(v))...)
		case "confid":
			if n, err := strconv.ParseUint(v, 10, 32); err == nil {
				o.confID, o.hasConfID = uint32(n), true
			}
		case "userid":
			if n, err := strconv.ParseUint(v, 10, 16); err == nil {
				o.userID, o.hasUserID = uint16(n), true
			}
		case "floorid":
			// "2 mstrm:3", or "2 m-stream:3" (RFC 4583); several streams may follow.
			f := strings.Fields(v)
			if len(f) == 0 {
				continue
			}
			id, err := strconv.ParseUint(f[0], 10, 16)
			if err != nil {
				continue
			}
			labels := o.floors[uint16(id)]
			for _, s := range f[1:] {
				if l, ok := strings.CutPrefix(s, "mstrm:"); ok {
					labels = append(labels, l)
				} else if l, ok := strings.CutPrefix(s, "m-stream:"); ok {
					labels = append(labels, l)
				}
			}
			o.floors[uint16(id)] = labels
		case "setup":
			o.setup = strings.ToLower(v)
		case "bfcpver":
			for _, s := range strings.Fields(v) {
				if n, err := strconv.Atoi(s); err == nil {
					o.versions = append(o.versions, n)
				}
			}
		}
	}
	// We are the server: the endpoint must be able to act as a client.
	if len(o.floorctrl) == 0 {
		o.floorctrl = []string{"c-only"} // RFC 8856 §5: the default
	}
	if !slices.Contains(o.floorctrl, "c-only") && !slices.Contains(o.floorctrl, "c-s") {
		return nil, errBFCPRole
	}
	if !o.udp && o.setup == "passive" {
		return nil, errBFCPSetup
	}
	if addr, err := mediaAddr(sess, m); err == nil {
		o.remote = addr
	}
	return o, nil
}

// mediaAddr is the c= address of a media line, or of the session.
func mediaAddr(sess *psdp.SessionDescription, m *psdp.MediaDescription) (netip.Addr, error) {
	c := m.ConnectionInformation
	if c == nil {
		c = sess.ConnectionInformation
	}
	if c == nil || c.Address == nil {
		return netip.Addr{}, errors.New("no connection address")
	}
	return netip.ParseAddr(c.Address.Address)
}

// contentPair is a presentation stream and the BFCP line of its floor, in an offer.
type contentPair struct {
	slides, bfcp int // m-line indexes
	label        string
	floorID      uint16
	offer        *bfcpOffer
}

// findContentPair finds the first presentation stream whose floor an acceptable BFCP line
// controls. A BFCP line naming no stream controls the only presentation stream, if there is one.
func findContentPair(log logger.Logger, sess *psdp.SessionDescription, udp, tcp bool) (contentPair, error) {
	type slide struct {
		idx   int
		label string
	}
	var slides []slide
	for i, m := range sess.MediaDescriptions {
		if l, ok := slidesLabel(m); ok {
			slides = append(slides, slide{i, l})
		}
	}
	if len(slides) == 0 {
		return contentPair{}, errNoContentPair
	}
	var lastErr error = errNoContentPair
	for i, m := range sess.MediaDescriptions {
		if m.MediaName.Media != "application" || m.MediaName.Port.Value == 0 || !slices.Contains(m.MediaName.Protos, "BFCP") {
			continue
		}
		o, err := parseBFCPOffer(sess, m)
		if err == nil && ((o.udp && !udp) || (!o.udp && !tcp)) {
			err = errBFCPTransport
		}
		if err != nil {
			log.Infow("not accepting BFCP line", "reason", err, "proto", strings.Join(m.MediaName.Protos, "/"))
			lastErr = err
			continue
		}
		ids := make([]uint16, 0, len(o.floors))
		for id := range o.floors {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, s := range slides {
			for _, id := range ids {
				labels := o.floors[id]
				if (s.label != "" && slices.Contains(labels, s.label)) || (len(labels) == 0 && len(slides) == 1) {
					return contentPair{slides: s.idx, bfcp: i, label: s.label, floorID: id, offer: o}, nil
				}
			}
		}
		if len(o.floors) == 0 && len(slides) == 1 {
			// No a=floorid at all: our own floor 1 for the only presentation stream.
			return contentPair{slides: slides[0].idx, bfcp: i, label: slides[0].label, floorID: 1, offer: o}, nil
		}
	}
	return contentPair{}, lastErr
}

// answerSlides answers the presentation stream: receive only, its content and label echoed.
func answerSlides(sess *psdp.SessionDescription, m *psdp.MediaDescription, port int, opts *VideoOptions, enc sdp.Encryption, localCrypto []srtp.Profile, label string) (*psdp.MediaDescription, *VideoConfig, error) {
	answer, conf, err := answerVideo(sess, m, port, opts, enc, localCrypto)
	if err != nil {
		return nil, nil, err
	}
	dir := psdp.DirectionInactive
	if conf.PeerSends() {
		dir = psdp.DirectionRecvOnly
		conf.PeerDirection = psdp.DirectionSendOnly // we never send on this stream
	} else {
		conf.PeerDirection = psdp.DirectionInactive
	}
	attrs := answer.Attributes[:0]
	for _, a := range answer.Attributes {
		switch a.Key {
		case "sendrecv", "sendonly", "recvonly", "inactive":
			continue
		}
		attrs = append(attrs, a)
	}
	if label != "" {
		attrs = append(attrs, psdp.Attribute{Key: "label", Value: label})
	}
	answer.Attributes = append(attrs, psdp.Attribute{Key: dir.String()})
	return answer, conf, nil
}

// bfcpSession is what we answered on a BFCP line, and the server behind it.
type bfcpSession struct {
	udp     bool
	port    int
	confID  uint32
	userID  uint16
	floorID uint16
	label   string
	version int // a=bfcpver we answered, 0 for none

	server *bfcp.Server
	pconn  net.PacketConn
	ln     net.Listener
	remote netip.Addr
	served bool
}

func (b *bfcpSession) close() {
	if b.server != nil {
		b.server.Close()
	}
	if b.pconn != nil {
		_ = b.pconn.Close()
	}
	if b.ln != nil {
		_ = b.ln.Close()
	}
}

// answer is our m=application line for the session (RFC 8856 §7).
func (b *bfcpSession) answer() *psdp.MediaDescription {
	proto := []string{"TCP", "BFCP"}
	if b.udp {
		proto = []string{"UDP", "BFCP"}
	}
	floor := strconv.Itoa(int(b.floorID))
	if b.label != "" {
		floor += " mstrm:" + b.label
	}
	attrs := []psdp.Attribute{
		{Key: "floorctrl", Value: "s-only"},
		{Key: "confid", Value: strconv.FormatUint(uint64(b.confID), 10)},
		{Key: "userid", Value: strconv.Itoa(int(b.userID))},
		{Key: "floorid", Value: floor},
	}
	if !b.udp {
		attrs = append(attrs,
			psdp.Attribute{Key: "setup", Value: "passive"},
			psdp.Attribute{Key: "connection", Value: "new"},
		)
	}
	if b.version != 0 {
		attrs = append(attrs, psdp.Attribute{Key: "bfcpver", Value: strconv.Itoa(b.version)})
	}
	return &psdp.MediaDescription{
		MediaName: psdp.MediaName{
			Media:   "application",
			Port:    psdp.RangedPort{Value: b.port},
			Protos:  proto,
			Formats: []string{"*"},
		},
		Attributes: attrs,
	}
}

// bfcpVersion picks the BFCP version to answer: 2 over UDP, 1 over TCP (RFC 8855 §5.1), or the
// highest offered we speak. 0 when the offer had no a=bfcpver.
func bfcpVersion(o *bfcpOffer) int {
	if len(o.versions) == 0 {
		return 0
	}
	want := 1
	if o.udp {
		want = 2
	}
	if slices.Contains(o.versions, want) {
		return want
	}
	best := 0
	for _, v := range o.versions {
		if (v == 1 || v == 2) && v > best {
			best = v
		}
	}
	return best
}

// contentPort is a call's presentation stream (receive only) and its floor control server.
type contentPort struct {
	log   logger.Logger
	opts  *ContentOptions
	video *videoPort
	ports struct{ start, end int }

	mu      sync.Mutex
	bfcp    *bfcpSession // the running or last answered session; nil if none
	staged  *bfcpSession // answered in an SDP answer not yet applied
	granted bool
	onFloor func(granted bool)
	closed  bool
}

// newContentPort allocates the presentation stream's RTP ports. BFCP ports are taken when the
// offer says which transport it uses.
func newContentPort(log logger.Logger, opts *MediaOptions) (*contentPort, error) {
	vopts := *opts.Video
	vopts.Content = nil
	vopts.Adaptation = false
	vopts.MaxBitrateKbps = opts.Video.Content.MaxBitrateKbps
	mopts := *opts
	mopts.Video = &vopts
	vp, err := newVideoPort(log.WithValues("stream", "content"), &mopts)
	if err != nil {
		return nil, err
	}
	c := &contentPort{
		log:   log.WithComponent("content"),
		opts:  opts.Video.Content,
		video: vp,
	}
	c.ports.start, c.ports.end = opts.Ports.Start, opts.Ports.End
	return c, nil
}

// contentAnswer is the content part of an SDP answer, prepared before the answer is built.
type contentAnswer struct {
	pair   contentPair
	slides *psdp.MediaDescription
	bfcp   *psdp.MediaDescription
	conf   *VideoConfig
}

// prepare answers the offer's presentation stream and BFCP line, or returns nil to decline both.
func (c *contentPort) prepare(sess *psdp.SessionDescription, enc sdp.Encryption) *contentAnswer {
	pair, err := findContentPair(c.log, sess, c.opts.UDP, c.opts.TCP)
	if err != nil {
		if !errors.Is(err, errNoContentPair) {
			c.log.Infow("declining content sharing", "reason", err)
		}
		return nil
	}
	slides, conf, err := answerSlides(sess, sess.MediaDescriptions[pair.slides], c.video.Port(), c.video.opts, enc, c.video.localCrypto, pair.label)
	if err != nil {
		c.log.Infow("declining content sharing: unusable presentation stream", "reason", err)
		return nil
	}
	b, err := c.session(pair)
	if err != nil {
		c.log.Warnw("declining content sharing: cannot open a BFCP port", err)
		return nil
	}
	return &contentAnswer{pair: pair, slides: slides, bfcp: b.answer(), conf: conf}
}

// session returns the BFCP session for an offer: the running one if the offer keeps its
// transport (a re-INVITE), else a new one, with its port open but not yet served.
func (c *contentPort) session(pair contentPair) (*bfcpSession, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("closed")
	}
	o := pair.offer
	if cur := c.bfcp; cur != nil && cur.udp == o.udp {
		// The running server keeps its conference, user and floor IDs: as the server we chose
		// them, and the endpoint takes what we answer.
		cur.label = pair.label
		return cur, nil
	}
	if c.staged != nil {
		c.staged.close()
		c.staged = nil
	}
	b := &bfcpSession{
		udp:     o.udp,
		floorID: pair.floorID,
		label:   pair.label,
		version: bfcpVersion(o),
		remote:  o.remote,
		confID:  o.confID,
		userID:  o.userID,
	}
	// Endpoints offering c-s put their own conference and user IDs in the offer; keeping them
	// is what they expect when we answer s-only.
	if !o.hasConfID || b.confID == 0 {
		b.confID = 1 + rand.Uint32N(1<<31-1)
	}
	if !o.hasUserID || b.userID == 0 {
		b.userID = 2
	}
	var err error
	if o.udp {
		b.pconn, err = listenUDPRange(c.ports.start, c.ports.end)
		if err == nil {
			b.port = b.pconn.LocalAddr().(*net.UDPAddr).Port
		}
	} else {
		b.ln, err = listenTCPRange(c.ports.start, c.ports.end)
		if err == nil {
			b.port = b.ln.Addr().(*net.TCPAddr).Port
		}
	}
	if err != nil {
		return nil, err
	}
	c.staged = b
	return b, nil
}

// apply runs what an answer negotiated, once the answer is final. A nil answer stops content.
func (c *contentPort) apply(a *contentAnswer) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	var stop *bfcpSession
	var start *bfcpSession
	switch {
	case a == nil:
		stop, c.bfcp = c.bfcp, nil
		if c.staged != nil {
			c.staged.close()
			c.staged = nil
		}
	case c.staged != nil:
		stop, c.bfcp, c.staged = c.bfcp, c.staged, nil
		start = c.bfcp
	case c.bfcp != nil && !c.bfcp.served:
		start = c.bfcp
	}
	if start != nil {
		start.served = true
		start.server = bfcp.NewServer(bfcp.Config{
			Log:          c.log,
			ConferenceID: start.confID,
			UserID:       start.userID,
			FloorID:      start.floorID,
			RemoteIP:     start.remote,
			OnGranted:    func() { c.setFloor(true) },
			OnReleased:   func() { c.setFloor(false) },
		})
		if start.udp {
			go start.server.ServeUDP(start.pconn)
		} else {
			go start.server.ServeTCP(start.ln)
		}
		c.log.Infow("content sharing negotiated", "bfcp", map[bool]string{true: "udp", false: "tcp"}[start.udp],
			"port", start.port, "floorID", start.floorID, "label", start.label, "confID", start.confID)
	}
	c.mu.Unlock()

	if stop != nil {
		stop.close() // releases a granted floor through setFloor
	}
	if a == nil {
		if c.video.started() {
			c.video.update(nil)
		}
		return
	}
	if c.video.started() {
		c.video.update(a.conf)
	} else if err := c.video.start(a.conf); err != nil {
		c.log.Warnw("cannot start the presentation stream", err)
	}
}

// setFloor records the floor's state and tells the call.
func (c *contentPort) setFloor(granted bool) {
	c.mu.Lock()
	if c.granted == granted {
		c.mu.Unlock()
		return
	}
	c.granted = granted
	fn := c.onFloor
	c.mu.Unlock()
	if fn != nil {
		fn(granted)
	}
}

// OnFloor sets what to call when the endpoint starts (true) or stops (false) sharing. It is
// called at once if the endpoint is already sharing.
func (c *contentPort) OnFloor(fn func(granted bool)) {
	c.mu.Lock()
	c.onFloor = fn
	granted := c.granted
	c.mu.Unlock()
	if fn != nil && granted {
		fn(true)
	}
}

// Video is the presentation stream.
func (c *contentPort) Video() *videoPort { return c.video }

// startDirect starts the presentation stream from a configuration negotiated by another
// protocol (H.323, H.239), or applies it to the running stream.
func (c *contentPort) startDirect(conf *VideoConfig) error {
	if c.video.started() {
		c.video.update(conf)
		return nil
	}
	return c.video.start(conf)
}

// SetFloor sets whether the endpoint shares, when floor control is another protocol's (H.239).
func (c *contentPort) SetFloor(granted bool) { c.setFloor(granted) }

func (c *contentPort) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	b, staged := c.bfcp, c.staged
	c.bfcp, c.staged = nil, nil
	c.onFloor = nil
	c.mu.Unlock()
	if b != nil {
		b.close()
	}
	if staged != nil {
		staged.close()
	}
	c.video.Close()
}

// listenUDPRange binds a UDP port in the media port range.
func listenUDPRange(portMin, portMax int) (net.PacketConn, error) {
	return bindPortRange(portMin, portMax, func(port int) (net.PacketConn, error) {
		return net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: port})
	})
}

// listenTCPRange binds a TCP port in the media port range (TCP and UDP ports are separate).
func listenTCPRange(portMin, portMax int) (net.Listener, error) {
	return bindPortRange(portMin, portMax, func(port int) (net.Listener, error) {
		return net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4zero, Port: port})
	})
}

func bindPortRange[T any](portMin, portMax int, listen func(port int) (T, error)) (T, error) {
	var zero T
	if portMin <= 0 {
		portMin = 1
	}
	if portMax <= 0 || portMax > 0xFFFF {
		portMax = 0xFFFF
	}
	if portMin > portMax {
		return zero, fmt.Errorf("empty port range %d-%d", portMin, portMax)
	}
	n := portMax - portMin + 1
	port := portMin + rand.IntN(n)
	for range min(n, 200) {
		c, err := listen(port)
		if err == nil {
			return c, nil
		}
		if !errors.Is(err, syscall.EADDRINUSE) {
			return zero, err
		}
		if port++; port > portMax {
			port = portMin
		}
	}
	return zero, fmt.Errorf("no free port in %d-%d", portMin, portMax)
}

// contentMedia is a media port that may carry content sharing (*mediaPort).
type contentMedia interface {
	Content() *contentPort
}

// callContent publishes a call's presentation into the room as a screen share while the
// endpoint holds the floor: published when the floor is granted, unpublished when released.
type callContent struct {
	mu      sync.Mutex
	log     logger.Logger
	port    *contentPort
	pub     videoPublisher
	w       VideoWriter
	want    bool // the endpoint holds the floor
	running bool // a goroutine is bringing the publication in line with want
	closed  bool
}

// connect starts following the floor once the call's media is connected to the room.
func (cc *callContent) connect(log logger.Logger, media MediaPort, room RoomInterface) {
	m, ok := media.(contentMedia)
	if !ok || m.Content() == nil {
		return
	}
	pub, ok := room.(videoPublisher)
	if !ok {
		return
	}
	cc.mu.Lock()
	if cc.closed || cc.port != nil {
		cc.mu.Unlock()
		return
	}
	cc.log, cc.port, cc.pub = log.WithComponent("content"), m.Content(), pub
	port := cc.port
	cc.mu.Unlock()
	port.OnFloor(cc.onFloor)
}

func (cc *callContent) onFloor(granted bool) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.want = granted
	if !cc.running && cc.port != nil {
		cc.running = true
		go cc.run()
	}
}

// run publishes or unpublishes until the publication matches the floor. Publishing waits on
// the SFU, so it is kept off the BFCP server's goroutine.
func (cc *callContent) run() {
	for {
		cc.mu.Lock()
		want, have := cc.want && !cc.closed, cc.w != nil
		if want == have {
			cc.running = false
			cc.mu.Unlock()
			return
		}
		port, pub, log := cc.port, cc.pub, cc.log
		cc.mu.Unlock()

		v := port.Video()
		if want {
			if !v.started() {
				log.Infow("floor granted before the presentation stream started: not publishing")
				cc.mu.Lock()
				cc.want = false
				cc.mu.Unlock()
				continue
			}
			w, err := pub.NewVideoTrack(livekit.TrackSource_SCREEN_SHARE, v.RequestKeyframe)
			if err != nil {
				log.Warnw("cannot publish the endpoint's presentation", err)
				cc.mu.Lock()
				cc.want = false // until the endpoint asks for the floor again
				cc.mu.Unlock()
				continue
			}
			cc.mu.Lock()
			cc.w = w
			cc.mu.Unlock()
			if old := v.WriteInboundVideoTo(w); old != nil { // asks for a keyframe
				_ = old.Close()
			}
			log.Infow("endpoint started sharing content")
		} else {
			cc.mu.Lock()
			w := cc.w
			cc.w = nil
			cc.mu.Unlock()
			v.WriteInboundVideoTo(nil)
			if w != nil {
				_ = w.Close()
			}
			log.Infow("endpoint stopped sharing content")
		}
	}
}

// close unpublishes the presentation, if shared; the call is ending.
func (cc *callContent) close() {
	cc.mu.Lock()
	cc.closed = true
	port := cc.port
	w := cc.w
	cc.w = nil
	cc.mu.Unlock()
	if port != nil {
		port.OnFloor(nil)
		port.Video().WriteInboundVideoTo(nil)
	}
	if w != nil {
		_ = w.Close()
	}
}
