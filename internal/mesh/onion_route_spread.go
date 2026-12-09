package mesh

import "fmt"

// routeSpread keeps the hops of one route apart. No two relays share a
// subnet, as no two neighbors may crowd one: one party renting an address
// block must not hold both ends of a route. With distinct operators no two
// hops, the target included, share an operator either. A relay whose
// address this node does not know, or whose address is private, shares no
// subnet, as a relay that declares no operator is an operator of its own.
type routeSpread struct {
	directory onionAdverts
	distinct  bool
	subnetOf  func(id string) string
	// held maps each group on the route to the hop that holds it.
	held map[string]string
}

func (n *Node) newRouteSpread(directory onionAdverts, distinct bool) routeSpread {
	return routeSpread{directory: directory, distinct: distinct, subnetOf: n.peerSubnet, held: make(map[string]string)}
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

// groups names what id holds on the route: its subnet as a relay, and its
// operator when operators are kept distinct.
func (s routeSpread) groups(id string, relay bool) []string {
	var groups []string
	if relay {
		if subnet := s.subnetOf(id); subnet != "" {
			groups = append(groups, "subnet "+subnet)
		}
	}
	if s.distinct {
		groups = append(groups, "operator "+s.directory.operatorOf(id))
	}
	return groups
}

// clash names the hop already on the route that id would share a group
// with, and the group; "" when none.
func (s routeSpread) clash(id string, relay bool) (hop, group string) {
	for _, group := range s.groups(id, relay) {
		if hop, taken := s.held[group]; taken {
			return hop, group
		}
	}
	return "", ""
}

// clashes reports whether id, as a relay, would share a group with a hop
// already on the route.
func (s routeSpread) clashes(id string) bool {
	hop, _ := s.clash(id, true)
	return hop != ""
}

// hold puts id on the route, as a relay or as the target.
func (s routeSpread) hold(id string, relay bool) {
	for _, group := range s.groups(id, relay) {
		s.held[group] = id
	}
}

// check puts relays on the route in order, then target unless it is
// empty, and refuses the route at the first hop that clashes.
func (s routeSpread) check(relays []string, target string) error {
	for _, relay := range relays {
		if err := s.take(relay, true); err != nil {
			return err
		}
	}
	if target == "" {
		return nil
	}
	return s.take(target, false)
}

func (s routeSpread) take(id string, relay bool) error {
	if hop, group := s.clash(id, relay); hop != "" {
		return fmt.Errorf("%w: %s and %s share %s", ErrOnionNoRoute, shortPeerID(hop), shortPeerID(id), group)
	}
	s.hold(id, relay)
	return nil
}
