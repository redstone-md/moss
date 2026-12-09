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
// relays, of a subnet neither end's relay is in and, when DistinctOperators
// is set, of an operator neither has. Packets are signed by local's mailbox
// key, so the peer receives them under local's mailbox id. The route is
// kept under remote's mailbox id for SendOnion, OnionRouteRelays and
// CloseOnionRoute.
func (n *Node) OpenOnionRendezvousRoute(local, remote string, opts OnionRouteOptions, timeout time.Duration) error {
	return n.NoteError(n.openOnionRendezvousRoute(local, remote, opts, timeout))
}

func (n *Node) openOnionRendezvousRoute(local, remote string, opts OnionRouteOptions, timeout time.Duration) error {
	if err := opts.checkRendezvousRoute(); err != nil {
		return err
	}
	localAddress, err := parseRendezvousAddress(local)
	if err != nil {
		return err
	}
	remoteAddress, err := parseRendezvousAddress(remote)
	if err != nil {
		return err
	}
	rendezvous := n.onion.rendezvous.at(localAddress.mailbox)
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
	hops, err := opts.relayCount()
	if err != nil {
		return nil, err
	}
	ends := []string{local.address.relay, remote.relay}
	if ends[0] == ends[1] || ends[1] == n.localPeerID() {
		return nil, fmt.Errorf("%w: both ends wait at relay %s", ErrOnionNoRoute, shortPeerID(ends[1]))
	}
	directory := n.onion.directory.snapshot()
	spread := n.newRouteSpread(directory, opts.DistinctOperators)
	if err := spread.check(ends, ""); err != nil {
		return nil, err
	}
	issuer := tokensIssuer(opts.Tokens)
	if len(opts.Tokens) > 0 && issuer == nil {
		return nil, fmt.Errorf("%w: the tokens name no one issuer", ErrOnionNoRoute)
	}
	middle, err := n.pickMiddleRelays(spread, hops-2, ends, issuer)
	if err != nil {
		return nil, err
	}
	relays := slices.Concat(ends[:1], middle, ends[1:])
	var fast *fastRoute
	if issuer != nil {
		if fast, err = fastRouteThrough(directory, relays, opts.Tokens); err != nil {
			return nil, err
		}
	}
	route, err := newOnionRoute(directory, remote.mailbox, relays, remote.key)
	if err != nil {
		return nil, err
	}
	route.signer, route.mailbox, route.fast = local.signer, true, fast
	return route, nil
}
