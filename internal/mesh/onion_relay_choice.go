package mesh

import (
	"fmt"
	"slices"
)

// relayChoice answers which relays a route runs through and which a
// rendezvous waits at. It decides from facts alone: a snapshot of the
// directory, and what this node knows of each peer. Every rule of order
// lives here: a relay this node holds a session with before one it does
// not, the guard before the rest, fast relays before plain ones for a
// token holder, retired relays last, and no two hops of one subnet or,
// when asked, of one operator (routeSpread).
type relayChoice struct {
	// local is this node, never a relay of its own routes.
	local     string
	directory onionAdverts
	// subnet is the subnet this node reaches id in, "" for none known.
	subnet func(id string) string
	// connected reports a direct session with id.
	connected func(id string) bool
}

// relayChoice is a choice over directory and this node's peers as they are
// now.
func (n *Node) relayChoice(directory onionAdverts) relayChoice {
	return relayChoice{
		local:     n.localPeerID(),
		directory: directory,
		subnet:    n.peerSubnet,
		connected: n.directPeerConnected,
	}
}

// peerSubnet is the subnet of the address this node reaches id at: its
// direct session's, else the one discovery knows; "" for none.
func (n *Node) peerSubnet(id string) string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	addr := n.knownPeers[id].addr
	if peer := n.peers[id]; peer != nil && !peer.relayed {
		addr = peer.addr
	}
	return subnetOf(dialHost(addr))
}

func (c relayChoice) spread(distinct bool) *routeSpread {
	return &routeSpread{subnet: c.subnet, directory: c.directory, distinct: distinct, held: make(map[routeGroup]string)}
}

// consenting lists the consenting relays other than this node and those
// skip names, in random order but relays this node holds a session with
// first: such a relay learns nothing new from this node's address.
func (c relayChoice) consenting(skip func(id string, advert onionAdvert) bool) []string {
	var connected, others []string
	for _, id := range c.directory.relays(func(id string, advert onionAdvert) bool { return id == c.local || skip(id, advert) }) {
		if c.connected(id) {
			connected = append(connected, id)
		} else {
			others = append(others, id)
		}
	}
	return slices.Concat(connected, others)
}

// toNode returns the relays of a route to target: the ones opts names, or
// as many as it asks for drawn at random. A drawn route starts at a relay
// this node is already connected to when there is one, so the sender's
// address is shown to as few relays as possible. Named or drawn, no relay
// repeats an end or another relay, and the spread holds for all of them
// and the target.
func (c relayChoice) toNode(target string, opts OnionRouteOptions) ([]string, error) {
	relays := slices.Clone(opts.Relays)
	if len(relays) == 0 {
		var err error
		if relays, err = c.drawToNode(target, opts); err != nil {
			return nil, err
		}
	}
	if err := c.checkNamed(target, relays); err != nil {
		return nil, err
	}
	if err := c.spread(opts.DistinctOperators).check(relays, target); err != nil {
		return nil, err
	}
	return relays, nil
}

func (c relayChoice) drawToNode(target string, opts OnionRouteOptions) ([]string, error) {
	hops, err := opts.relayCount()
	if err != nil {
		return nil, err
	}
	spread := c.spread(opts.DistinctOperators)
	spread.hold(target, false)
	candidates := c.consenting(func(id string, _ onionAdvert) bool {
		return id == target || spread.clashes(id)
	})
	return spread.pick(candidates, hops)
}

func (c relayChoice) checkNamed(target string, relays []string) error {
	if err := checkRelayCount(len(relays)); err != nil {
		return err
	}
	seen := map[string]bool{c.local: true, target: true}
	for _, relay := range relays {
		if seen[relay] {
			return fmt.Errorf("%w: relay %s repeats an end or another relay", ErrOnionNoRoute, shortPeerID(relay))
		}
		seen[relay] = true
	}
	return nil
}

// betweenRendezvous returns the relays of a route from a rendezvous at
// localRelay to one at remoteRelay: the two ends' relays first and last,
// and between them as many as opts asks for, drawn from consenting relays
// the spread keeps apart from both. A route that spends tokens takes only
// relays fast for their issuer in between.
func (c relayChoice) betweenRendezvous(localRelay, remoteRelay string, opts OnionRouteOptions) ([]string, error) {
	hops, err := opts.relayCount()
	if err != nil {
		return nil, err
	}
	ends := []string{localRelay, remoteRelay}
	if localRelay == remoteRelay || remoteRelay == c.local {
		return nil, fmt.Errorf("%w: both ends wait at relay %s", ErrOnionNoRoute, shortPeerID(remoteRelay))
	}
	spread := c.spread(opts.DistinctOperators)
	if err := spread.check(ends, ""); err != nil {
		return nil, err
	}
	issuer := tokensIssuer(opts.Tokens)
	if len(opts.Tokens) > 0 && issuer == nil {
		return nil, fmt.Errorf("%w: the tokens name no one issuer", ErrOnionNoRoute)
	}
	candidates := c.directory.relays(func(id string, advert onionAdvert) bool {
		return id == c.local || slices.Contains(ends, id) || (issuer != nil && !advert.fastFor(issuer))
	})
	middle, err := spread.pick(candidates, hops-2)
	if err != nil {
		return nil, err
	}
	return slices.Concat(ends[:1], middle, ends[1:]), nil
}

// toWaitAt lists consenting relays to wait at, best first: the sticky
// guard, then the rest as consenting orders them. With fastIssuer, relays
// that advertise they redeem its tokens come first, shuffled among
// themselves; a relay's fast claim changes nothing else. Relays this node
// retired go last whatever else they are. With avoid, the other end's
// address, no relay shares a group with its relay. ends holds the guard
// and the retirements of this node's own rendezvous.
func (c relayChoice) toWaitAt(avoid *rendezvousAddress, distinct bool, fastIssuer []byte, ends *rendezvousEnds) []string {
	spread := c.spread(distinct)
	if avoid != nil {
		spread.hold(avoid.relay, true)
	}
	ordered := c.consenting(func(id string, _ onionAdvert) bool {
		return avoid != nil && (id == avoid.relay || spread.clashes(id))
	})
	if guard := ends.currentGuard(); slices.Contains(ordered, guard) {
		ordered = slices.Concat([]string{guard}, slices.DeleteFunc(ordered, func(id string) bool { return id == guard }))
	}
	if fastIssuer != nil {
		isFast := func(id string) bool { return c.directory[id].fastFor(fastIssuer) }
		fast := slices.DeleteFunc(slices.Clone(ordered), func(id string) bool { return !isFast(id) })
		shuffleIDs(fast)
		ordered = slices.Concat(fast, slices.DeleteFunc(ordered, isFast))
	}
	return ends.demoteRetired(ordered)
}
