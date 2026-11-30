package antifraud

import "time"

type Decision string

const (
	Approve Decision = "approve"
	Decline Decision = "decline"
)

const (
	RuleBlocklist          = "blocklist"
	RuleDeviceCardVelocity = "device_card_velocity"
	RuleIPCardVelocity     = "ip_card_velocity"
)

type Limits struct {
	Window      time.Duration
	DeviceCards int
	IPCards     int
}

// Facts are what the rules look at. A count is 0 when its signal was missing.
type Facts struct {
	Blocklisted bool
	DeviceCards int
	IPCards     int
}

// Evaluate declines when any rule fires and lists every rule that did. The counts already include
// the card being checked, so with a limit of 3 the 4th distinct card is the first declined.
func Evaluate(f Facts, l Limits) (Decision, []string) {
	var fired []string
	if f.Blocklisted {
		fired = append(fired, RuleBlocklist)
	}
	if f.DeviceCards > l.DeviceCards {
		fired = append(fired, RuleDeviceCardVelocity)
	}
	if f.IPCards > l.IPCards {
		fired = append(fired, RuleIPCardVelocity)
	}
	if len(fired) > 0 {
		return Decline, fired
	}
	return Approve, nil
}
