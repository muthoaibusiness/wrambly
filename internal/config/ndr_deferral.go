package config

import (
	"os"
	"strings"
)

// NDRDeferralEventsEnabled reports whether workers emit INBOUND_DEFERRAL for delay notices. Off unless
// NDR_DEFERRAL_EVENTS is true, and meant to be turned on only once every consumer runs a release that knows the event.
func NDRDeferralEventsEnabled() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("NDR_DEFERRAL_EVENTS")))
	return v == "true" || v == "1" || v == "on"
}
