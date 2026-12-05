package mesh

import (
	"fmt"
	"slices"
	"time"
)

// OpenOnionRendezvousRoute builds a route from this node's rendezvous at
// local to the peer's at remote and confirms it end to end. The route runs
// through local's relay first and remote's relay last, with hops relays in
// all (2 when zero, at most 3); a middle relay is drawn from consenting
// relays, of an operator neither end's relay has when DistinctOperators is
// set. Packets are signed by local's mailbox key, so the peer receives them
// under local's mailbox id. The route is kept under remote's mailbox id for
// SendOnion, OnionRoute and CloseOnionRoute.
func (n *Node) OpenOnionRendezvousRoute(local, remote string, opts OnionRouteOptions, timeout time.Duration) error {
	return n.noteOnionError(n.openOnionRendezvousRoute(local, remote, opts, timeout))
}

func (n *Node) openOnionRendezvousRoute(local, remote string, opts OnionRouteOptions, timeout time.Duration) error {
	localAddress, err := parseRendezvousAddress(local)
	if err != nil {
		return err
	}
	remoteAddress, err := parseRendezvousAddress(remote)
	if err != nil {
		return err
	}
	rendezvous := n.onion.rendezvousAt(localAddress.mailbox)
	if rendezvous == nil {
		return fmt.Errorf("%w: this node holds no rendezvous at %s", ErrOnionNoRoute, shortPeerID(localAddress.mailbox))
	}
	route, err := n.buildRendezvousRoute(rendezvous, remoteAddress, opts)
	if err != nil {
		return err
	}
	return n.confirmOnionRoute(route, timeout)
}

func (n *Node) buildRendezvousRoute(local *onionRendezvous, remote rendezvousAddress, opts OnionRouteOptions) (*onionRoute, error) {
	hops := opts.Hops
	if hops == 0 {
		hops = DefaultOnionRelays
	}
	ends := []string{local.address.relay, remote.relay}
	if hops < MinOnionRelays || hops > MaxOnionRelays {
		return nil, fmt.Errorf("%w: a route has %d to %d relays, not %d", ErrOnionNoRoute, MinOnionRelays, MaxOnionRelays, hops)
	}
	if ends[0] == ends[1] || ends[1] == n.localPeerID() {
		return nil, fmt.Errorf("%w: both ends wait at relay %s", ErrOnionNoRoute, shortPeerID(ends[1]))
	}
	directory := n.onion.directory.snapshot()
	if opts.DistinctOperators && operatorIn(directory, ends[0]) == operatorIn(directory, ends[1]) {
		return nil, fmt.Errorf("%w: both ends wait at relays of one operator", ErrOnionNoRoute)
	}
	fast := len(opts.Tokens) > 0
	issuer := tokensIssuer(opts.Tokens)
	if fast && issuer == nil {
		return nil, fmt.Errorf("%w: the tokens name no one issuer", ErrOnionNoRoute)
	}
	middle, err := n.pickMiddleRelays(directory, hops-2, ends, opts.DistinctOperators, issuer)
	if err != nil {
		return nil, err
	}
	relays := slices.Concat(ends[:1], middle, ends[1:])
	route := &onionRoute{target: remote.mailbox, relays: relays, signer: local.signer, mailbox: true}
	if fast {
		if route.fast, err = fastRouteThrough(directory, relays, opts.Tokens); err != nil {
			return nil, err
		}
	}
	for _, relay := range relays {
		advert, ok := directory[relay]
		if !ok {
			return nil, fmt.Errorf("%w: no onion key known for relay %s", ErrOnionNoRoute, shortPeerID(relay))
		}
		route.keys = append(route.keys, advert.Key)
	}
	route.keys = append(route.keys, remote.key)
	return route, nil
}
