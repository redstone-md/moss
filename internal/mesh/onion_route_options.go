package mesh

import "fmt"

// OnionRouteOptions chooses the relays of a route. Relays, when set, names
// them in order; otherwise Hops consenting relays (DefaultOnionRelays when
// zero) are picked from the directory, preferring a connected first relay.
// Named or picked, no two relays share a subnet (see routeSpread), and with
// DistinctOperators no two relays and the target share an operator.
//
// A route kind refuses a field it cannot use with ErrOnionOptionInvalid:
// a route to a node id takes no Tokens, and a Hops that differs from the
// relays named; a rendezvous route takes no Relays.
//
// Tokens, on a rendezvous route, holds one Privacy Pass token per relay in
// route order: every relay must then be a fast relay, each spends its token
// when the route opens and carries the route on a pass of its own, inside
// its owner's limit for all onion traffic.
type OnionRouteOptions struct {
	Hops              int
	Relays            []string
	DistinctOperators bool
	Tokens            [][]byte
}

// checkNodeRoute refuses what a route to a node id cannot use: tokens, and
// a relay count that disagrees with the relays named.
func (o OnionRouteOptions) checkNodeRoute() error {
	switch {
	case len(o.Tokens) > 0:
		return fmt.Errorf("%w: tokens buy rendezvous routes only", ErrOnionOptionInvalid)
	case len(o.Relays) > 0 && o.Hops != 0 && o.Hops != len(o.Relays):
		return fmt.Errorf("%w: %d hops asked over %d named relays", ErrOnionOptionInvalid, o.Hops, len(o.Relays))
	}
	return nil
}

// checkRendezvousRoute refuses what a rendezvous route cannot use: named
// relays, since its ends' relays are fixed by the two addresses.
func (o OnionRouteOptions) checkRendezvousRoute() error {
	if len(o.Relays) > 0 {
		return fmt.Errorf("%w: a rendezvous route runs through the relays its addresses name", ErrOnionOptionInvalid)
	}
	return nil
}

// relayCount is how many relays opts asks for: Hops, DefaultOnionRelays
// when zero.
func (o OnionRouteOptions) relayCount() (int, error) {
	if o.Hops == 0 {
		return DefaultOnionRelays, nil
	}
	return o.Hops, checkRelayCount(o.Hops)
}

func checkRelayCount(count int) error {
	if count < MinOnionRelays || count > MaxOnionRelays {
		return fmt.Errorf("%w: a route has %d to %d relays, not %d", ErrOnionNoRoute, MinOnionRelays, MaxOnionRelays, count)
	}
	return nil
}
