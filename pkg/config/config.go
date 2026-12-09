// Copyright 2023 LiveKit, Inc.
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

package config

import (
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"

	"github.com/livekit/mediatransportutil/pkg/rtcconfig"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/logger/medialogutils"
	"github.com/livekit/protocol/logger/zaputil"
	"github.com/livekit/protocol/redis"
	"github.com/livekit/protocol/rpc"
	"github.com/livekit/protocol/utils/guid"
	"github.com/livekit/psrpc"
	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/livekit/sip/pkg/errors"
)

const (
	DefaultSIPPort    int = 5060
	DefaultSIPPortTLS int = 5061
)

var (
	DefaultRTPPortRange = rtcconfig.PortRange{Start: 10000, End: 20000}
)

const (
	// After a call closes we keep its RTP port bound and draining so a freshly
	// allocated call can't inherit a port a peer is still sending stale media to.
	DefaultRTPDrainingIdleTimeout = 30 * time.Second // release once no packets arrive for this long
	DefaultRTPDrainingDuration    = 10 * time.Minute // hard cap on how long a port stays draining
)

type TLSCert struct {
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
}

type TLSConfig struct {
	Port       int       `yaml:"port"`        // announced SIP signaling port
	ListenPort int       `yaml:"port_listen"` // SIP signaling port to listen on
	Certs      []TLSCert `yaml:"certs"`
	KeyLog     string    `yaml:"key_log"`

	MinVersion string `yaml:"min_version"` // min TLS version, accepts: "tls1.0", "tls1.1", "tls1.2", "tls1.3"
	MaxVersion string `yaml:"max_version"` // max TLS version, accepts: "tls1.0", "tls1.1", "tls1.2", "tls1.3"

	// CipherSuites is an optional list of cipher suite names.
	// If not provided, Go's secure defaults are used.
	// Note: Only applies to TLS 1.0-1.2; TLS 1.3 cipher suites are not configurable.
	CipherSuites []string `yaml:"cipher_suites"`

	// WarnOnly disables enforcement of MinVersion, MaxVersion and CipherSuites.
	// Instead, a warning is logged for each handshake that negotiates a version or cipher suite outside of them.
	// Useful to check which connections would be affected before enforcing a stricter policy.
	WarnOnly bool `yaml:"warn_only"`

	// ALPNProtocols is an optional list of ALPN protocol names for TLS negotiation.
	// If not provided, defaults to ["sip"]. Set to an empty list to disable ALPN.
	// Some providers (e.g. Meta) reject the "sip" ALPN and require it to be disabled.
	ALPNProtocols []string `yaml:"alpn"`
}

type TCPConfig struct {
	DialPort rtcconfig.PortRange `yaml:"dial_port"`
}

type Config struct {
	Redis     *redis.RedisConfig `yaml:"redis"`      // required
	ApiKey    string             `yaml:"api_key"`    // required (env LIVEKIT_API_KEY)
	ApiSecret string             `yaml:"api_secret"` // required (env LIVEKIT_API_SECRET)
	WsUrl     string             `yaml:"ws_url"`     // required (env LIVEKIT_WS_URL)

	PSRPC rpc.PSRPCConfig `yaml:"psrpc,omitempty"`

	HealthPort           int                 `yaml:"health_port"`
	PrometheusPort       int                 `yaml:"prometheus_port"`
	PProfPort            int                 `yaml:"pprof_port"`
	SIPPort              int                 `yaml:"sip_port"`        // announced SIP signaling port
	SIPPortListen        int                 `yaml:"sip_port_listen"` // SIP signaling port to listen on
	SIPHostname          string              `yaml:"sip_hostname"`
	OutboundRouteHeaders []string            `yaml:"outbound_route_headers"` // Route headers prepended to outbound requests, e.g. "<sip:proxy:5060;transport=tcp;lr>"
	SIPRingingInterval   time.Duration       `yaml:"sip_ringing_interval"`   // from 1 sec up to 60 (default '1s')
	TCP                  *TCPConfig          `yaml:"tcp"`
	TLS                  *TLSConfig          `yaml:"tls"`
	RTPPort              rtcconfig.PortRange `yaml:"rtp_port"`
	Logging              logger.Config       `yaml:"logging"`
	ClusterID            string              `yaml:"cluster_id"` // cluster this instance belongs to
	MaxCpuUtilization    float64             `yaml:"max_cpu_utilization"`
	MaxActiveCalls       int                 `yaml:"max_active_calls"` // if set, used for affinity-based routing
	SIPTrunkIds          []string            `yaml:"sip_trunk_ids"`    // if set, only accept calls for these trunk IDs

	UseExternalIP bool   `yaml:"use_external_ip"`
	LocalNet      string `yaml:"local_net"` // local IP net to use, e.g. 192.168.0.0/24
	NAT1To1IP     string `yaml:"nat_1_to_1_ip"`
	ListenIP      string `yaml:"listen_ip"`

	UDPMaxPayload int `yaml:"udp_max_payload"`
	// if different from signaling IP
	MediaUseExternalIP bool   `yaml:"media_use_external_ip"`
	MediaNAT1To1IP     string `yaml:"media_nat_1_to_1_ip"`

	MediaTimeout        time.Duration `yaml:"media_timeout"`
	MediaTimeoutInitial time.Duration `yaml:"media_timeout_initial"`
	SymmetricRTP        bool          `yaml:"symmetric_rtp"`
	// RTPDrainingIdleTimeout / RTPDrainingDuration control how long a closed call's RTP
	// port is kept bound and draining before it can be reallocated. Set to a negative
	// value to disable. Zero uses the defaults.
	RTPDrainingIdleTimeout time.Duration   `yaml:"rtp_draining_idle_timeout"`
	RTPDrainingDuration    time.Duration   `yaml:"rtp_draining_duration"`
	IgnoreLocalAddrInSDP   bool            `yaml:"ignore_local_addr_in_sdp"` // enable symmetric RTP if local IP is specified in SDP
	Codecs                 map[string]bool `yaml:"codecs"`

	// HideInboundPort controls how SIP endpoint responds to unverified inbound requests.
	// Setting it to true makes SIP server silently drop INVITE requests if it gets a negative Auth or Dispatch response.
	// Doing so hides our SIP endpoint from (a low effort) port scanners.
	HideInboundPort bool `yaml:"hide_inbound_port"`
	// DefaultCalledNumber routes an inbound call that dials no number (only our host, e.g.
	// "sip:ap1sip-dev.daakia.co.in", or an H.323 call to the domain) as a call to this number, so
	// the dispatch rules for that number apply, e.g. a shared dial-in number that asks for the
	// meeting ID. Empty: such calls keep an empty number.
	DefaultCalledNumber string `yaml:"default_called_number"`
	// EchoTest is a number anyone can dial (SIP or H.323, registered or not) to test their
	// connectivity: their audio and video are sent back to them.
	EchoTest EchoTestConfig `yaml:"echo_test"`
	// DisableRejectedInviteCache turns off the per-server cache that replays
	// a final INVITE rejection (keyed by Call-ID + From-tag) for retries
	// reusing the same identifiers.
	DisableRejectedInviteCache bool `yaml:"disable_rejected_invite_cache"`
	// AddRecordRoute forces SIP to add Record-Route headers to the responses.
	AddRecordRoute bool `yaml:"add_record_route"`

	// AudioDTMF forces SIP to generate audio DTMF tones in addition to digital.
	AudioDTMF              bool    `yaml:"audio_dtmf"`
	EnableJitterBuffer     bool    `yaml:"enable_jitter_buffer"`
	EnableJitterBufferProb float64 `yaml:"enable_jitter_buffer_prob"`

	// internal
	ServiceName string `yaml:"-"`
	NodeID      string // Do not provide, will be overwritten
	JaegerURL   string `yaml:"jaeger_url"` // for tracing
	// LoggerTee duplicates the log stream InitLogger builds. Set it before
	// Init; the zero value is a no-op.
	LoggerTee zaputil.Tee `yaml:"-"`

	// Video configures SIP video. It is off by default; the "sip.video" feature flag overrides it per call.
	Video VideoConfig `yaml:"video"`

	// Registrar makes the service a SIP registrar: endpoints register as extensions and call each
	// other through LiveKit rooms. It is off by default.
	Registrar RegistrarConfig `yaml:"registrar"`

	// Experimental, these option might go away without notice.
	Experimental struct {
		// InboundWaitACK forces SIP to wait for an ACK to 200 OK before proceeding with the call.
		InboundWaitACK bool `yaml:"inbound_wait_ack"`
		// AnswerImmediately answers every inbound call that needs no PIN as soon as it has joined the
		// room, instead of ringing until the room has a track to subscribe to. A dispatch rule can ask
		// for this per call with the participant attribute "daakia.answer_immediately": "true".
		AnswerImmediately bool `yaml:"answer_immediately"`
	} `yaml:"experimental"`
}

// VideoConfig configures SIP video calls.
type VideoConfig struct {
	// Enabled offers and accepts H.264 video on SIP calls.
	Enabled bool `yaml:"enabled"`
	// MaxBitrateKbps is the most video bitrate we ask SIP endpoints to send (b=AS / b=TIAS), and send
	// them at most. Default 4096, or 2048 with max_resolution 720p.
	MaxBitrateKbps int `yaml:"max_bitrate_kbps"`
	// Layout is what SIP endpoints see of the room:
	//   "auto" (default): "speaker" in a 1:1 call (2 people in the room, whether SIP/H.323 endpoints
	//   or WebRTC users), "grid" while 3 or more people are in it. Agents, egress and ingress don't
	//   count. Needs the composite image; otherwise it is "speaker".
	//   "speaker": the active speaker's camera, forwarded without transcoding.
	//   "grid": every camera composed into one picture (needs a build with the gst tag).
	// Unknown values mean "speaker".
	// Endpoints limited to H.264 packetization mode 0 cannot take forwarded video: they get the grid
	// in every layout, when available.
	Layout string `yaml:"layout"`
	// Composite configures the grid picture.
	Composite VideoCompositeConfig `yaml:"composite"`

	// Codecs is the video formats we accept, most preferred first: "h264-high", "h264-main" and
	// "h264-baseline" (Constrained Baseline). Default all three in that order. It orders our offer and
	// picks among the formats a peer offers; packetization mode 1 still goes first, since only it can
	// take forwarded room video.
	// "h264-svc" (off by default) also accepts H.264 SVC (RFC 6190 H264-SVC, H.241 Annex G), as Poly
	// endpoints in SVC mode send it. Only the AVC base layer is used; enhancement layers are dropped.
	// It is chosen only when the peer offers no plain H.264, wherever it is in the list.
	Codecs []string `yaml:"codecs"`
	// MaxResolution is the largest picture we accept from endpoints and send them: "1080p" (default)
	// or "720p". The grid is also bounded by composite.width/height.
	MaxResolution string `yaml:"max_resolution"`
	// Adaptation adapts each endpoint's video to its network: bitrate first, then resolution, from
	// packet loss, TMMBR/REMB and H.245 flow control. Default true.
	Adaptation *bool `yaml:"adaptation"`
	// Content configures content sharing (presentation) from SIP endpoints.
	Content VideoContentConfig `yaml:"content"`
}

// VideoContentConfig configures content sharing: an endpoint's presentation (a second,
// a=content:slides video stream, under BFCP floor control, RFC 4582/8855/8856) published into
// the meeting as a screen share. Only registered endpoints whose account has content_sharing
// get it; for everyone else the presentation stream is declined, as when this is off.
type VideoContentConfig struct {
	// Enabled turns content sharing on, for the accounts that have it. Default false.
	Enabled bool `yaml:"enabled"`
	// Transports is the BFCP transports we accept: "udp" and "tcp". Default both. Poly
	// endpoints prefer UDP; Cisco ones TCP.
	Transports []string `yaml:"transports"`
	// MaxBitrateKbps is the most content bitrate we ask endpoints to send. Default 1536.
	MaxBitrateKbps int `yaml:"max_bitrate_kbps"`
}

// BFCP transports for VideoContentConfig.Transports.
const (
	BFCPTransportUDP = "udp"
	BFCPTransportTCP = "tcp"
)

func (c *VideoContentConfig) applyDefaults() error {
	seen := make(map[string]bool)
	for i, t := range c.Transports {
		t = strings.ToLower(strings.TrimSpace(t))
		switch t {
		case BFCPTransportUDP, BFCPTransportTCP:
		default:
			return fmt.Errorf("video.content.transports: unknown transport %q (want udp or tcp)", t)
		}
		if seen[t] {
			return fmt.Errorf("video.content.transports: %q listed twice", t)
		}
		seen[t] = true
		c.Transports[i] = t
	}
	if len(c.Transports) == 0 {
		c.Transports = []string{BFCPTransportUDP, BFCPTransportTCP}
	}
	if c.MaxBitrateKbps < 0 {
		return fmt.Errorf("video.content.max_bitrate_kbps: %d is negative", c.MaxBitrateKbps)
	}
	if c.MaxBitrateKbps == 0 {
		c.MaxBitrateKbps = 1536
	}
	return nil
}

// Video codec names for VideoConfig.Codecs.
const (
	VideoCodecH264High     = "h264-high"
	VideoCodecH264Main     = "h264-main"
	VideoCodecH264Baseline = "h264-baseline"
	VideoCodecH264SVC      = "h264-svc"
)

// Video resolutions for VideoConfig.MaxResolution.
const (
	VideoResolution1080p = "1080p"
	VideoResolution720p  = "720p"
)

// AdaptationEnabled reports whether per-endpoint adaptation is on (the default).
func (v *VideoConfig) AdaptationEnabled() bool {
	return v.Adaptation == nil || *v.Adaptation
}

func (v *VideoConfig) applyDefaults() error {
	seen := make(map[string]bool)
	for i, c := range v.Codecs {
		c = strings.ToLower(strings.TrimSpace(c))
		switch c {
		case VideoCodecH264High, VideoCodecH264Main, VideoCodecH264Baseline, VideoCodecH264SVC:
		case "h265", "hevc":
			return fmt.Errorf("video.codecs: %q is not yet supported", c)
		default:
			return fmt.Errorf("video.codecs: unknown codec %q (want h264-high, h264-main, h264-baseline or h264-svc)", c)
		}
		if seen[c] {
			return fmt.Errorf("video.codecs: %q listed twice", c)
		}
		seen[c] = true
		v.Codecs[i] = c
	}
	if len(v.Codecs) == 0 {
		v.Codecs = []string{VideoCodecH264High, VideoCodecH264Main, VideoCodecH264Baseline}
	}
	switch v.MaxResolution = strings.ToLower(strings.TrimSpace(v.MaxResolution)); v.MaxResolution {
	case "":
		v.MaxResolution = VideoResolution1080p
	case VideoResolution1080p, VideoResolution720p:
	default:
		return fmt.Errorf("video.max_resolution: %q is not 1080p or 720p", v.MaxResolution)
	}
	if v.Composite.Max1080pOutputs == 0 {
		v.Composite.Max1080pOutputs = 2
	}
	return v.Content.applyDefaults()
}

// VideoCompositeConfig configures composed (grid) video.
type VideoCompositeConfig struct {
	Width  int `yaml:"width"`  // default 1280
	Height int `yaml:"height"` // default 720
	FPS    int `yaml:"fps"`    // default 15
	// HWAccel is "auto" (default), "vaapi", "nvenc" or "none".
	HWAccel string `yaml:"hw_accel"`
	// MaxTiles is the most tiles in the grid (default 9, at least 2). With more participants,
	// the last tile shows "+N" and the most recent speakers get the others.
	MaxTiles int `yaml:"max_tiles"`
	// Max1080pOutputs is the most 1080p grid encodes a node runs at once (default 2; negative for
	// none). Endpoints beyond it get the grid at 720p. It only matters with a 1920x1080 canvas.
	Max1080pOutputs int `yaml:"max_1080p_outputs"`
}

// EchoTestConfig configures the echo test number.
type EchoTestConfig struct {
	// Number is the number to dial, e.g. "99999@<our host>". Default "99999"; "off" disables it.
	Number string `yaml:"number"`
	// Delay is how long after the caller their audio and video come back. Default 1s.
	Delay time.Duration `yaml:"delay"`
	// MaxDuration ends an echo test call. Default 2m.
	MaxDuration time.Duration `yaml:"max_duration"`
	// MaxCalls is the most echo test calls at once on this node; more are answered busy. Default 10.
	MaxCalls int `yaml:"max_calls"`
}

// EchoTestOff disables the echo test number.
const EchoTestOff = "off"

func (e *EchoTestConfig) applyDefaults() {
	if e.Number == "" {
		e.Number = "99999"
	}
	if e.Delay <= 0 {
		e.Delay = time.Second
	}
	if e.MaxDuration <= 0 {
		e.MaxDuration = 2 * time.Minute
	}
	if e.MaxCalls <= 0 {
		e.MaxCalls = 10
	}
}

// Enabled reports whether the echo test number answers.
func (e *EchoTestConfig) Enabled() bool {
	return e.Number != "" && e.Number != EchoTestOff
}

// RegistrarConfig configures the SIP registrar.
type RegistrarConfig struct {
	Enabled bool `yaml:"enabled"`
	// Domain is the registrar's SIP domain: the digest realm and the host part of every AOR.
	Domain string `yaml:"domain"`
	// Aliases are other hosts (IPs, names) that address the same domain.
	Aliases []string `yaml:"aliases"`

	DefaultExpires int `yaml:"default_expires"` // seconds, default 3600
	MinExpires     int `yaml:"min_expires"`     // default 60; shorter gets 423 Interval Too Brief
	MaxExpires     int `yaml:"max_expires"`     // default 3600
	// NATMaxExpires caps registrations whose source differs from their Contact, so the device
	// refreshes often enough to keep its NAT binding open. Default 120.
	NATMaxExpires int `yaml:"nat_max_expires"`
	MaxContacts   int `yaml:"max_contacts"` // per AOR, default 5
	// KnownExtensionTTL is how long an extension is remembered after its last registration.
	// Calling a remembered extension with no device online answers 480 Temporarily Unavailable,
	// instead of routing the number as a meeting ID. Default 720h (30 days).
	KnownExtensionTTL time.Duration `yaml:"known_extension_ttl"`

	// RoomPrefix names the room of an extension call: prefix + caller extension. Default "ext-".
	RoomPrefix     string        `yaml:"room_prefix"`
	RingingTimeout time.Duration `yaml:"ringing_timeout"` // default 45s

	Auth       RegistrarAuthConfig `yaml:"auth"`
	NonceTTL   time.Duration       `yaml:"nonce_ttl"` // default 5m
	FailedAuth FailedAuthConfig    `yaml:"failed_auth"`

	// H323 makes the service an H.323 gatekeeper too: H.323 endpoints register extensions of the
	// same domain, sharing accounts and the binding store with SIP.
	H323 GatekeeperConfig `yaml:"h323"`

	// RegisteredSourceIP, if set, is the source address LiveKit's trunk matching and dispatch
	// rules see for a call to a meeting (not an extension) from an endpoint registered here,
	// SIP or H.323, in place of the endpoint's own address. Registered phones then reach
	// meetings from wherever they are, through one inbound trunk that allows this address
	// (e.g. 127.0.0.2), instead of every network a phone may be on. The real address is still
	// used for the call itself and logged.
	RegisteredSourceIP string `yaml:"registered_source_ip"`
}

// GatekeeperConfig configures the H.323 gatekeeper (H.225.0 RAS) and H.323 calls.
type GatekeeperConfig struct {
	Enabled bool `yaml:"enabled"`
	// GatekeeperID is the gatekeeperIdentifier sent to endpoints. Default: registrar.domain.
	GatekeeperID string `yaml:"gatekeeper_id"`
	// RASPort is the UDP port of RAS. Default 1719.
	RASPort int `yaml:"ras_port"`
	// MulticastDiscovery answers gatekeeper discovery sent to 224.0.1.41:1718.
	MulticastDiscovery bool `yaml:"multicast_discovery"`

	DefaultTTL int `yaml:"default_ttl"` // seconds, when the endpoint asks none; default 300
	MinTTL     int `yaml:"min_ttl"`     // shorter requests are raised to it; default 30
	MaxTTL     int `yaml:"max_ttl"`     // default 3600
	// NATMaxTTL caps registrations from behind NAT (source address differs from the RAS address
	// the endpoint declares), so its keepalives hold the NAT binding open. Default 120.
	NATMaxTTL int `yaml:"nat_max_ttl"`
	// H46018TTL caps registrations from behind NAT of endpoints that use H.460.18 (NAT traversal
	// of call signalling), so their keepalives hold open the NAT binding through which we tell
	// them about incoming calls. 5 to 30 seconds; default 20.
	H46018TTL int `yaml:"h46018_ttl"`
	// TimestampWindow is how far an H.235 token's timestamp may be from our clock. Default 5m.
	TimestampWindow time.Duration `yaml:"timestamp_window"`

	// CallPort is the TCP port of H.225.0 call signalling: registered endpoints call rooms and
	// extensions through it, and endpoints behind NAT connect to it for calls to them
	// (H.460.18). Default 1720.
	CallPort int `yaml:"call_port"`
	// DisableCalls keeps H.323 to registration only: admission requests are refused and
	// nothing listens on CallPort.
	DisableCalls bool `yaml:"disable_calls"`
	// AllowUnregisteredCalls accepts calls from H.323 endpoints that are not registered with the
	// gatekeeper (dialing us directly, e.g. "<meeting id>@<our host>"). They go through the trunks
	// and dispatch rules, like a SIP call; they cannot call registered extensions. Off by default:
	// only registered endpoints may call.
	AllowUnregisteredCalls bool `yaml:"allow_unregistered_calls"`
	// H245Port is the TCP port range for separate H.245 connections, which endpoints that do not
	// tunnel H.245 (Poly) open to us, e.g. "1721-1820". Open it in the firewall. Default: any
	// port the system picks.
	H245Port rtcconfig.PortRange `yaml:"h245_port"`
}

// RegistrarAuthConfig selects how registering devices are authenticated.
type RegistrarAuthConfig struct {
	// Mode is "accept_all" (default: challenge, then accept any credentials) or "http".
	Mode string `yaml:"mode"`
	// URL is the account lookup endpoint, for "http". Default: the API server on this host,
	// DefaultRegistrarAuthURL.
	URL string `yaml:"url"`
	// Token is the bearer token for URL. The DAAKIA_REGISTRAR_TOKEN environment variable,
	// when set, takes precedence, so the token can stay out of config files.
	Token   string        `yaml:"token"`
	Timeout time.Duration `yaml:"timeout"` // for "http", default 3s
	// StaleTTL is how long an account's last successful lookup is used while the lookup
	// service cannot be reached (an error, timeout or unexpected answer), for "http".
	// Default 10m; negative: never. While the service answers it is always asked.
	StaleTTL time.Duration `yaml:"stale_ttl"`
	// Algorithms are the digest algorithms challenged with, one challenge each, in order:
	// "MD5" and/or "SHA-256". Default MD5 only: some endpoints (Polycom) take the last
	// challenge offered and give up when they don't support it.
	Algorithms []string `yaml:"algorithms"`
}

// FailedAuthConfig bans a source IP or username after repeated authentication failures.
type FailedAuthConfig struct {
	Max    int           `yaml:"max"`    // failures within Window, default 10
	Window time.Duration `yaml:"window"` // default 1m
	Ban    time.Duration `yaml:"ban"`    // default 10m
}

const (
	RegistrarAuthAcceptAll = "accept_all"
	RegistrarAuthHTTP      = "http"

	DefaultRegistrarAuthURL = "http://127.0.0.1:8000/internal/registrar/v1/lookup"
	// RegistrarTokenEnv holds the account lookup service's bearer token.
	RegistrarTokenEnv = "DAAKIA_REGISTRAR_TOKEN"
)

func (r *RegistrarConfig) applyDefaults() error {
	if !r.Enabled {
		if r.H323.Enabled {
			return fmt.Errorf("registrar.h323 needs the registrar: set registrar.enabled")
		}
		return nil
	}
	if r.Domain == "" {
		return fmt.Errorf("registrar.domain is required when the registrar is enabled")
	}
	if r.RegisteredSourceIP != "" {
		if _, err := netip.ParseAddr(r.RegisteredSourceIP); err != nil {
			return fmt.Errorf("registrar.registered_source_ip %q is not an IP address", r.RegisteredSourceIP)
		}
	}
	def := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	defDur := func(v *time.Duration, d time.Duration) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&r.DefaultExpires, 3600)
	def(&r.MinExpires, 60)
	def(&r.MaxExpires, 3600)
	def(&r.NATMaxExpires, 120)
	def(&r.MaxContacts, 5)
	if r.MaxExpires < r.MinExpires {
		r.MaxExpires = r.MinExpires
	}
	r.DefaultExpires = min(max(r.DefaultExpires, r.MinExpires), r.MaxExpires)
	r.NATMaxExpires = min(max(r.NATMaxExpires, r.MinExpires), r.MaxExpires)
	if r.RoomPrefix == "" {
		r.RoomPrefix = "ext-"
	}
	defDur(&r.RingingTimeout, 45*time.Second)
	defDur(&r.NonceTTL, 5*time.Minute)
	defDur(&r.KnownExtensionTTL, 720*time.Hour)
	switch r.Auth.Mode {
	case "":
		r.Auth.Mode = RegistrarAuthAcceptAll
	case RegistrarAuthAcceptAll:
	case RegistrarAuthHTTP:
		if t := os.Getenv(RegistrarTokenEnv); t != "" {
			r.Auth.Token = t
		}
		if r.Auth.URL == "" {
			r.Auth.URL = DefaultRegistrarAuthURL
		}
		if u, err := url.Parse(r.Auth.URL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("registrar.auth.url %q is not an http(s) URL", r.Auth.URL)
		}
		if r.Auth.Token == "" {
			return fmt.Errorf("registrar.auth.token (or %s) is required for auth mode %q", RegistrarTokenEnv, RegistrarAuthHTTP)
		}
		if r.Auth.StaleTTL == 0 {
			r.Auth.StaleTTL = 10 * time.Minute
		}
	default:
		return fmt.Errorf("unknown registrar.auth.mode %q", r.Auth.Mode)
	}
	defDur(&r.Auth.Timeout, 3*time.Second)
	if g := &r.H323; g.Enabled {
		if g.GatekeeperID == "" {
			g.GatekeeperID = r.Domain
		}
		if n := len([]rune(g.GatekeeperID)); n > 128 {
			return fmt.Errorf("registrar.h323.gatekeeper_id is longer than 128 characters")
		}
		def(&g.RASPort, 1719)
		def(&g.CallPort, 1720)
		def(&g.DefaultTTL, 300)
		def(&g.MinTTL, 30)
		def(&g.MaxTTL, 3600)
		def(&g.NATMaxTTL, 120)
		def(&g.H46018TTL, 20)
		g.H46018TTL = min(max(g.H46018TTL, 5), 30)
		if g.MaxTTL < g.MinTTL {
			g.MaxTTL = g.MinTTL
		}
		g.DefaultTTL = min(max(g.DefaultTTL, g.MinTTL), g.MaxTTL)
		g.NATMaxTTL = min(max(g.NATMaxTTL, g.MinTTL), g.MaxTTL)
		defDur(&g.TimestampWindow, 5*time.Minute)
	}
	if len(r.Auth.Algorithms) == 0 {
		r.Auth.Algorithms = []string{"MD5"}
	}
	for i, a := range r.Auth.Algorithms {
		switch strings.ToUpper(a) {
		case "MD5", "SHA-256":
			r.Auth.Algorithms[i] = strings.ToUpper(a)
		default:
			return fmt.Errorf("unsupported registrar.auth.algorithms entry %q (MD5 or SHA-256)", a)
		}
	}
	def(&r.FailedAuth.Max, 10)
	defDur(&r.FailedAuth.Window, time.Minute)
	defDur(&r.FailedAuth.Ban, 10*time.Minute)
	return nil
}

func NewConfig(confString string) (*Config, error) {
	conf := &Config{
		ApiKey:      os.Getenv("LIVEKIT_API_KEY"),
		ApiSecret:   os.Getenv("LIVEKIT_API_SECRET"),
		WsUrl:       os.Getenv("LIVEKIT_WS_URL"),
		ServiceName: "sip",
		PSRPC:       rpc.DefaultPSRPCConfig,
	}
	if confString != "" {
		if err := yaml.Unmarshal([]byte(confString), conf); err != nil {
			return nil, errors.ErrCouldNotParseConfig(err)
		}
	}

	if conf.Redis == nil {
		return nil, psrpc.NewErrorf(psrpc.InvalidArgument, "redis configuration is required")
	}

	return conf, nil
}

func (c *Config) Init() error {
	c.NodeID = guid.New("NE_")

	if c.SIPPort == 0 {
		c.SIPPort = DefaultSIPPort
	}
	if c.SIPPortListen == 0 {
		c.SIPPortListen = c.SIPPort
	}
	if tc := c.TLS; tc != nil {
		if tc.Port == 0 {
			tc.Port = DefaultSIPPortTLS
		}
		if tc.ListenPort == 0 {
			tc.ListenPort = tc.Port
		}
	}
	if c.RTPPort.Start == 0 {
		c.RTPPort.Start = DefaultRTPPortRange.Start
	}
	if c.RTPPort.End == 0 {
		c.RTPPort.End = DefaultRTPPortRange.End
	}
	if c.RTPDrainingIdleTimeout == 0 {
		c.RTPDrainingIdleTimeout = DefaultRTPDrainingIdleTimeout
	} else if c.RTPDrainingIdleTimeout < 0 {
		c.RTPDrainingIdleTimeout = 0 // disabled
	}
	if c.RTPDrainingDuration == 0 {
		c.RTPDrainingDuration = DefaultRTPDrainingDuration
	} else if c.RTPDrainingDuration < 0 {
		c.RTPDrainingDuration = 0 // disabled
	}
	if c.MaxCpuUtilization <= 0 || c.MaxCpuUtilization > 1 {
		c.MaxCpuUtilization = 0.9
	}

	if err := c.InitLogger(); err != nil {
		return err
	}

	if c.UseExternalIP && c.NAT1To1IP != "" {
		return fmt.Errorf("use_external_ip and nat_1_to_1_ip can not both be set")
	}

	if c.MediaUseExternalIP && c.MediaNAT1To1IP != "" {
		return fmt.Errorf("media_use_external_ip and media_nat_1_to_1_ip can not both be set")
	}

	c.EchoTest.applyDefaults()
	if err := c.Video.applyDefaults(); err != nil {
		return err
	}
	if err := c.Registrar.applyDefaults(); err != nil {
		return err
	}

	return nil
}

func (c *Config) InitLogger(values ...interface{}) error {
	zl, err := logger.NewZapLogger(&c.Logging, logger.WithTee(c.LoggerTee))
	if err != nil {
		return err
	}

	values = append(c.GetLoggerValues(), values...)
	l := zl.WithValues(values...)
	logger.SetLogger(l, c.ServiceName)
	lksdk.SetLogger(medialogutils.NewOverrideLogger(nil))

	return nil
}

// GetLoggerValues is used with zap logger
func (c *Config) GetLoggerValues() []interface{} {
	if c.NodeID == "" {
		return nil
	}
	return []interface{}{"nodeID", c.NodeID}
}

// GetLoggerFields is used with logrus
func (c *Config) GetLoggerFields() logrus.Fields {
	fields := logrus.Fields{
		"logger": c.ServiceName,
	}
	v := c.GetLoggerValues()
	for i := 0; i < len(v); i += 2 {
		fields[v[i].(string)] = v[i+1]
	}

	return fields
}

func GetLocalIP() (netip.Addr, error) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return netip.Addr{}, nil
	}
	type Iface struct {
		Name string
		Addr netip.Addr
	}
	var candidates []Iface
	for _, ifc := range ifaces {
		if ifc.Flags&net.FlagUp == 0 || ifc.Flags&net.FlagRunning == 0 {
			continue
		}
		if ifc.Flags&(net.FlagPointToPoint|net.FlagLoopback) != 0 {
			continue
		}
		addrs, err := ifc.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			ipnet, ok := addr.(*net.IPNet)
			if !ok {
				continue
			}
			if ip4 := ipnet.IP.To4(); ip4 != nil {
				ip, _ := netip.AddrFromSlice(ip4)
				candidates = append(candidates, Iface{
					Name: ifc.Name, Addr: ip,
				})
				logger.Debugw("considering interface", "iface", ifc.Name, "ip", ip)
			}
		}
	}
	if len(candidates) == 0 {
		return netip.Addr{}, fmt.Errorf("no local IP found")
	}
	return candidates[0].Addr, nil
}

// ApplyDefaultsForTest fills registrar defaults as Init would, without the rest of Init.
func (r *RegistrarConfig) ApplyDefaultsForTest() error { return r.applyDefaults() }

func (c *VideoContentConfig) ApplyDefaultsForTest() error { return c.applyDefaults() }
