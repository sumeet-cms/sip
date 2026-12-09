// Package bfcp is a Binary Floor Control Protocol server (RFC 8855, which obsoletes RFC 4582),
// enough for SIP content sharing: one floor per call, the presentation stream, granted to the
// endpoint when it asks for it. It runs over TCP (RFC 8855 version 1) and UDP (version 2, with
// the retransmissions of RFC 8855 §6.2). TLS/DTLS and message fragmentation are not supported.
package bfcp

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Primitive is a BFCP message type (RFC 8855 §5.1).
type Primitive uint8

const (
	FloorRequest          Primitive = 1
	FloorRelease          Primitive = 2
	FloorRequestQuery     Primitive = 3
	FloorRequestStatus    Primitive = 4
	UserQuery             Primitive = 5
	UserStatus            Primitive = 6
	FloorQuery            Primitive = 7
	FloorStatus           Primitive = 8
	ChairAction           Primitive = 9
	ChairActionAck        Primitive = 10
	Hello                 Primitive = 11
	HelloAck              Primitive = 12
	Error                 Primitive = 13
	FloorRequestStatusAck Primitive = 14
	FloorStatusAck        Primitive = 15
	Goodbye               Primitive = 16
	GoodbyeAck            Primitive = 17
)

var primitiveNames = map[Primitive]string{
	FloorRequest: "FloorRequest", FloorRelease: "FloorRelease", FloorRequestQuery: "FloorRequestQuery",
	FloorRequestStatus: "FloorRequestStatus", UserQuery: "UserQuery", UserStatus: "UserStatus",
	FloorQuery: "FloorQuery", FloorStatus: "FloorStatus", ChairAction: "ChairAction",
	ChairActionAck: "ChairActionAck", Hello: "Hello", HelloAck: "HelloAck", Error: "Error",
	FloorRequestStatusAck: "FloorRequestStatusAck", FloorStatusAck: "FloorStatusAck",
	Goodbye: "Goodbye", GoodbyeAck: "GoodbyeAck",
}

func (p Primitive) String() string {
	if s, ok := primitiveNames[p]; ok {
		return s
	}
	return fmt.Sprintf("Primitive(%d)", uint8(p))
}

// AttrType is a BFCP attribute type (RFC 8855 §5.2).
type AttrType uint8

const (
	AttrBeneficiaryID           AttrType = 1
	AttrFloorID                 AttrType = 2
	AttrFloorRequestID          AttrType = 3
	AttrPriority                AttrType = 4
	AttrRequestStatus           AttrType = 5
	AttrErrorCode               AttrType = 6
	AttrErrorInfo               AttrType = 7
	AttrParticipantProvidedInfo AttrType = 8
	AttrStatusInfo              AttrType = 9
	AttrSupportedAttributes     AttrType = 10
	AttrSupportedPrimitives     AttrType = 11
	AttrUserDisplayName         AttrType = 12
	AttrUserURI                 AttrType = 13
	AttrBeneficiaryInformation  AttrType = 14
	AttrFloorRequestInformation AttrType = 15
	AttrRequestedByInformation  AttrType = 16
	AttrFloorRequestStatus      AttrType = 17
	AttrOverallRequestStatus    AttrType = 18
)

// knownAttr reports whether we understand an attribute (for the M bit, RFC 8855 §5.2).
func knownAttr(t AttrType) bool { return t >= AttrBeneficiaryID && t <= AttrOverallRequestStatus }

// Status is a floor request's state (REQUEST-STATUS, RFC 8855 §5.2.5).
type Status uint8

const (
	StatusPending   Status = 1
	StatusAccepted  Status = 2
	StatusGranted   Status = 3
	StatusDenied    Status = 4
	StatusCancelled Status = 5
	StatusReleased  Status = 6
	StatusRevoked   Status = 7
)

// ErrorCode is the code of an Error message (RFC 8855 §5.2.6).
type ErrorCode uint8

const (
	ErrConferenceDoesNotExist     ErrorCode = 1
	ErrUserDoesNotExist           ErrorCode = 2
	ErrUnknownPrimitive           ErrorCode = 3
	ErrUnknownMandatoryAttribute  ErrorCode = 4
	ErrUnauthorizedOperation      ErrorCode = 5
	ErrInvalidFloorID             ErrorCode = 6
	ErrFloorRequestIDDoesNotExist ErrorCode = 7
	ErrMaxFloorRequests           ErrorCode = 8
	ErrUseTLS                     ErrorCode = 9
	ErrUnableToParse              ErrorCode = 10
	ErrUseDTLS                    ErrorCode = 11
	ErrUnsupportedVersion         ErrorCode = 12
	ErrIncorrectLength            ErrorCode = 13
	ErrGeneric                    ErrorCode = 14
)

const (
	// HeaderLen is the common header without fragmentation fields.
	HeaderLen = 12
	// MaxMessageLen bounds the messages we read; ours are well under 100 bytes.
	MaxMessageLen = 65535
)

// Attribute is one top-level attribute, undecoded: Body is its contents after the 2-byte
// type/length header, without padding.
type Attribute struct {
	Type      AttrType
	Mandatory bool
	Body      []byte
}

// Message is a BFCP message.
type Message struct {
	Version       uint8 // 1 over TCP, 2 over UDP
	Responder     bool  // R: a response to a transaction the peer started (version 2)
	Fragmented    bool  // F: the message is a fragment (unsupported; read only)
	Primitive     Primitive
	ConferenceID  uint32
	TransactionID uint16
	UserID        uint16
	Attrs         []Attribute
}

var (
	errShort   = errors.New("bfcp: message too short")
	errLength  = errors.New("bfcp: payload length does not match the message")
	errVersion = errors.New("bfcp: unsupported version")
)

// MessageLen returns the length of the message whose header starts b, from its payload length.
// b must hold at least 4 bytes.
func MessageLen(b []byte) int {
	return HeaderLen + 4*int(binary.BigEndian.Uint16(b[2:4]))
}

// Parse decodes one message, which must fill b exactly.
func Parse(b []byte) (*Message, error) {
	if len(b) < HeaderLen {
		return nil, errShort
	}
	m := &Message{
		Version:       b[0] >> 5,
		Responder:     b[0]&0x10 != 0,
		Fragmented:    b[0]&0x08 != 0,
		Primitive:     Primitive(b[1]),
		ConferenceID:  binary.BigEndian.Uint32(b[4:8]),
		TransactionID: binary.BigEndian.Uint16(b[8:10]),
		UserID:        binary.BigEndian.Uint16(b[10:12]),
	}
	if m.Version != 1 && m.Version != 2 {
		return m, errVersion
	}
	if MessageLen(b) != len(b) {
		return m, errLength
	}
	if m.Fragmented {
		return m, nil // the payload is a fragment: not decoded
	}
	attrs, err := parseAttrs(b[HeaderLen:])
	if err != nil {
		return m, err
	}
	m.Attrs = attrs
	return m, nil
}

// parseAttrs decodes a sequence of attributes, each padded to 4 bytes.
func parseAttrs(b []byte) ([]Attribute, error) {
	var out []Attribute
	for len(b) > 0 {
		if len(b) < 2 {
			return nil, errShort
		}
		n := int(b[1])
		if n < 2 || n > len(b) {
			return nil, errLength
		}
		out = append(out, Attribute{Type: AttrType(b[0] >> 1), Mandatory: b[0]&1 != 0, Body: b[2:n]})
		n = pad4(n)
		if n > len(b) {
			n = len(b) // some peers leave out the last attribute's padding
		}
		b = b[n:]
	}
	return out, nil
}

func pad4(n int) int { return (n + 3) &^ 3 }

// Attr returns the first attribute of type t.
func (m *Message) Attr(t AttrType) (Attribute, bool) {
	for _, a := range m.Attrs {
		if a.Type == t {
			return a, true
		}
	}
	return Attribute{}, false
}

// U16 returns a 16-bit attribute value (FLOOR-ID, FLOOR-REQUEST-ID, BENEFICIARY-ID).
func (a Attribute) U16() (uint16, bool) {
	if len(a.Body) < 2 {
		return 0, false
	}
	return binary.BigEndian.Uint16(a.Body), true
}

// FloorIDs returns every FLOOR-ID of the message.
func (m *Message) FloorIDs() []uint16 {
	var ids []uint16
	for _, a := range m.Attrs {
		if a.Type == AttrFloorID {
			if v, ok := a.U16(); ok {
				ids = append(ids, v)
			}
		}
	}
	return ids
}

// FloorRequestID returns the FLOOR-REQUEST-ID of the message.
func (m *Message) FloorRequestID() (uint16, bool) {
	a, ok := m.Attr(AttrFloorRequestID)
	if !ok {
		return 0, false
	}
	return a.U16()
}

// RequestStatusOf returns the request status inside a FLOOR-REQUEST-INFORMATION attribute
// (its OVERALL-REQUEST-STATUS), for tests and logs.
func (a Attribute) RequestStatusOf() (frqID uint16, st Status, ok bool) {
	if a.Type != AttrFloorRequestInformation || len(a.Body) < 2 {
		return 0, 0, false
	}
	frqID = binary.BigEndian.Uint16(a.Body)
	nested, err := parseAttrs(a.Body[2:])
	if err != nil {
		return frqID, 0, false
	}
	for _, n := range nested {
		if n.Type != AttrOverallRequestStatus || len(n.Body) < 2 {
			continue
		}
		inner, err := parseAttrs(n.Body[2:])
		if err != nil {
			return frqID, 0, false
		}
		for _, rs := range inner {
			if rs.Type == AttrRequestStatus && len(rs.Body) >= 1 {
				return frqID, Status(rs.Body[0]), true
			}
		}
	}
	return frqID, 0, false
}

// Marshal encodes the message. Attributes are written as given (Body without padding).
func (m *Message) Marshal() []byte {
	b := make([]byte, HeaderLen, 64)
	for _, a := range m.Attrs {
		b = appendAttr(b, a.Type, a.Mandatory, a.Body)
	}
	b[0] = m.Version << 5
	if m.Responder {
		b[0] |= 0x10
	}
	b[1] = byte(m.Primitive)
	binary.BigEndian.PutUint16(b[2:4], uint16((len(b)-HeaderLen)/4))
	binary.BigEndian.PutUint32(b[4:8], m.ConferenceID)
	binary.BigEndian.PutUint16(b[8:10], m.TransactionID)
	binary.BigEndian.PutUint16(b[10:12], m.UserID)
	return b
}

// appendAttr appends one attribute with its header and padding.
func appendAttr(b []byte, t AttrType, mandatory bool, body []byte) []byte {
	h := byte(t) << 1
	if mandatory {
		h |= 1
	}
	n := 2 + len(body)
	b = append(b, h, byte(n))
	b = append(b, body...)
	for i := n; i < pad4(n); i++ {
		b = append(b, 0)
	}
	return b
}

func u16(v uint16) []byte { return binary.BigEndian.AppendUint16(nil, v) }

// U16Attr is a FLOOR-ID, FLOOR-REQUEST-ID or BENEFICIARY-ID attribute.
func U16Attr(t AttrType, v uint16) Attribute {
	return Attribute{Type: t, Mandatory: true, Body: u16(v)}
}

// requestStatusBody is the body of REQUEST-STATUS: status and queue position.
func requestStatusBody(st Status) []byte { return []byte{byte(st), 0} }

// FloorRequestInformation builds a FLOOR-REQUEST-INFORMATION attribute (RFC 8855 §5.2.15)
// for a request on floors, all in state st.
func FloorRequestInformation(frqID uint16, st Status, floors ...uint16) Attribute {
	body := u16(frqID)
	// OVERALL-REQUEST-STATUS: Floor Request ID, then REQUEST-STATUS.
	ors := appendAttr(u16(frqID), AttrRequestStatus, true, requestStatusBody(st))
	body = appendAttr(body, AttrOverallRequestStatus, true, ors)
	for _, f := range floors {
		// FLOOR-REQUEST-STATUS: Floor ID, then REQUEST-STATUS.
		frs := appendAttr(u16(f), AttrRequestStatus, true, requestStatusBody(st))
		body = appendAttr(body, AttrFloorRequestStatus, true, frs)
	}
	return Attribute{Type: AttrFloorRequestInformation, Mandatory: true, Body: body}
}

// ErrorCodeAttr builds an ERROR-CODE attribute.
func ErrorCodeAttr(code ErrorCode, details ...byte) Attribute {
	return Attribute{Type: AttrErrorCode, Mandatory: true, Body: append([]byte{byte(code)}, details...)}
}

// SupportedPrimitivesAttr lists the primitives we take.
func SupportedPrimitivesAttr(ps ...Primitive) Attribute {
	body := make([]byte, len(ps))
	for i, p := range ps {
		body[i] = byte(p)
	}
	return Attribute{Type: AttrSupportedPrimitives, Mandatory: true, Body: body}
}

// SupportedAttributesAttr lists the attributes we understand (7-bit type, low bit reserved).
func SupportedAttributesAttr(ts ...AttrType) Attribute {
	body := make([]byte, len(ts))
	for i, t := range ts {
		body[i] = byte(t) << 1
	}
	return Attribute{Type: AttrSupportedAttributes, Mandatory: true, Body: body}
}
