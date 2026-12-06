package mesh

import "fmt"

// OnionFailure says why a hop of an onion route failed.
type OnionFailure int

const (
	// OnionHopUnreachable: the hop could not be reached by the one before it.
	OnionHopUnreachable OnionFailure = iota + 1
	// OnionRelayRefused: the relay's owner has not consented to relaying.
	OnionRelayRefused
	// OnionRelayOverLimit: the relay is over its bandwidth limit, or a fast
	// relay has no room for another pass.
	OnionRelayOverLimit
	// OnionRelayTokenRefused: a fast relay refused the route's token, one
	// it was handed before or not its issuer's, or no longer knows its pass.
	OnionRelayTokenRefused
)

func (f OnionFailure) String() string {
	for _, failure := range onionFailures {
		if failure.reason == f {
			return failure.text
		}
	}
	return "failed"
}

// OnionHopError names the hop that broke a route. Hop counts from 1 along
// the route; relays are 1..Relays and the target is Relays+1.
type OnionHopError struct {
	Hop    int
	Relays int
	Reason OnionFailure
}

func (e *OnionHopError) Error() string {
	if e.Hop > e.Relays {
		return fmt.Sprintf("onion target %s", e.Reason)
	}
	return fmt.Sprintf("onion relay %d of %d %s", e.Hop, e.Relays, e.Reason)
}

// onionReply is the one-byte code the hop that originates a reply seals
// into it; its values are on the wire.
type onionReply byte

const (
	onionReplyDelivered onionReply = iota
	onionReplyUnreachable
	onionReplyRefused
	onionReplyOverLimit
	onionReplyTokenRefused
)

// onionFailures says what each failure reply reports: the reason, its text,
// and whether it names the replying hop's next hop rather than itself.
var onionFailures = [...]struct {
	reply     onionReply
	reason    OnionFailure
	text      string
	namesNext bool
}{
	{onionReplyUnreachable, OnionHopUnreachable, "unreachable", true},
	{onionReplyRefused, OnionRelayRefused, "refuses to relay", false},
	{onionReplyOverLimit, OnionRelayOverLimit, "over its bandwidth limit", false},
	{onionReplyTokenRefused, OnionRelayTokenRefused, "refused the token", false},
}

// outcome reads the reply from layer (0-based; relays first, then the
// target) of a route over relays relays: nil for the target's confirmation,
// otherwise the failed hop. A code nobody defined names the replying hop
// unreachable.
func (r onionReply) outcome(layer, relays int) *OnionHopError {
	if r == onionReplyDelivered && layer == relays {
		return nil
	}
	for _, failure := range onionFailures {
		if failure.reply != r {
			continue
		}
		hop := layer + 1
		if failure.namesNext {
			hop++
		}
		return &OnionHopError{Hop: hop, Relays: relays, Reason: failure.reason}
	}
	return &OnionHopError{Hop: layer + 1, Relays: relays, Reason: OnionHopUnreachable}
}
