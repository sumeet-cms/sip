package sip

import "strconv"

const (
	signalLoggingFeatureFlag        = "sip.signal_logging"
	outboundRouteHeadersFeatureFlag = "sip.outbound_route_headers"
	lateOfferFeatureFlag            = "sip.late_offer"
	outboundPreferSRVFeatureFlag    = "sip.outbound_prefer_srv"
	// videoFeatureFlag turns SIP video on ("true") or off ("false") for a call, overriding config.
	videoFeatureFlag = "sip.video"
)

// attrAnswerImmediately, set to "true" by a dispatch rule (Daakia's meeting dial-in rules), answers a
// call that needs no PIN as soon as it has joined the room, instead of ringing until the room has a
// track to subscribe to. A meeting whose people all have their mic and camera off has no such track.
const attrAnswerImmediately = "daakia.answer_immediately"

// featureFlagEnabled reports whether a boolean feature flag is set to true.
// Missing or unparsable values count as disabled.
func featureFlagEnabled(flags map[string]string, flag string) bool {
	enabled, _ := strconv.ParseBool(flags[flag])
	return enabled
}
