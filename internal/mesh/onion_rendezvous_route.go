package mesh

import (
	"fmt"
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
	directory := n.onion.directory.snapshot()
	relays, err := n.relayChoice(directory).betweenRendezvous(local.address.relay, remote.relay, opts)
	if err != nil {
		return nil, err
	}
	var fast *fastRoute
	if len(opts.Tokens) > 0 {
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
