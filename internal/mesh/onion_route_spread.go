package mesh

import "fmt"

// routeSearchSteps bounds the candidates one relay pick tries. Relays that
// hold the same groups are tried once each, so a search over few subnets
// ends early; one over many relays of distinct operators that finds no set
// may stop at the bound and fail although a set exists.
const routeSearchSteps = 1 << 16

// routeGroup is something two hops of one route must not share: a subnet
// or an operator.
type routeGroup struct {
	kind, value string
}

func (g routeGroup) String() string {
	return g.kind + " " + g.value
}

// routeSpread keeps the hops of one route apart. No two relays share a
// subnet (node_subnet_limit.go), so one party renting an address block
// cannot hold both ends of a route. With distinct operators no two hops,
// the target included, share an operator either. A relay whose address this
// node does not know, or whose address is private, shares no subnet, as a
// relay that declares no operator is an operator of its own.
type routeSpread struct {
	node      *Node
	directory onionAdverts
	distinct  bool
	// held maps each group on the route to the hop that holds it.
	held map[routeGroup]string
}

func (n *Node) newRouteSpread(directory onionAdverts, distinct bool) *routeSpread {
	return &routeSpread{node: n, directory: directory, distinct: distinct, held: make(map[routeGroup]string)}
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
func (s *routeSpread) groups(id string, relay bool) []routeGroup {
	var groups []routeGroup
	if relay {
		if subnet := s.node.peerSubnet(id); subnet != "" {
			groups = append(groups, routeGroup{"subnet", subnet})
		}
	}
	if s.distinct {
		groups = append(groups, routeGroup{"operator", s.directory.operatorOf(id)})
	}
	return groups
}

// clash names the hop already on the route that holds one of groups, and
// the group; "" when none does.
func (s *routeSpread) clash(groups []routeGroup) (string, routeGroup) {
	for _, group := range groups {
		if hop, taken := s.held[group]; taken {
			return hop, group
		}
	}
	return "", routeGroup{}
}

// clashes reports whether id, as a relay, would share a group with a hop
// already on the route.
func (s *routeSpread) clashes(id string) bool {
	hop, _ := s.clash(s.groups(id, true))
	return hop != ""
}

// hold puts id on the route, as a relay or as the target.
func (s *routeSpread) hold(id string, relay bool) {
	s.holdGroups(id, s.groups(id, relay))
}

func (s *routeSpread) holdGroups(id string, groups []routeGroup) {
	for _, group := range groups {
		s.held[group] = id
	}
}

// check puts relays on the route in order, then target unless it is
// empty, and refuses the route at the first hop that clashes.
func (s *routeSpread) check(relays []string, target string) error {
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

func (s *routeSpread) take(id string, relay bool) error {
	groups := s.groups(id, relay)
	if hop, group := s.clash(groups); hop != "" {
		return fmt.Errorf("%w: %s and %s share %s", ErrOnionNoRoute, shortPeerID(hop), shortPeerID(id), group)
	}
	s.holdGroups(id, groups)
	return nil
}

// routeOption is a candidate relay with the groups it would hold.
type routeOption struct {
	id     string
	groups []routeGroup
}

// pick draws count relays out of candidates that the route holds together
// with its hops, and holds them. It tries every set, the earliest
// candidates first, so the order of candidates is a preference; a route
// fails only when no set fits, or none was found in routeSearchSteps.
func (s *routeSpread) pick(candidates []string, count int) ([]string, error) {
	if count == 0 {
		return nil, nil
	}
	search := relaySearch{spread: s, count: count, steps: routeSearchSteps}
	if !search.from(s.options(candidates, count)) {
		return nil, s.shortfall(len(candidates), count, search.steps < 0)
	}
	ids := make([]string, len(search.picked))
	for i, option := range search.picked {
		ids[i] = option.id
	}
	return ids, nil
}

// options lists candidates with their groups, keeping at most count of
// those with the same groups: any more could never change the outcome.
func (s *routeSpread) options(candidates []string, count int) []routeOption {
	seen := make(map[string]int)
	options := make([]routeOption, 0, len(candidates))
	for _, id := range candidates {
		groups := s.groups(id, true)
		key := fmt.Sprint(groups)
		if seen[key] < count {
			seen[key]++
			options = append(options, routeOption{id: id, groups: groups})
		}
	}
	return options
}

// shortfall is the honest reason a pick found no set.
func (s *routeSpread) shortfall(qualified, count int, exhausted bool) error {
	apart := "distinct subnets"
	if s.distinct {
		apart += " and operators"
	}
	switch {
	case qualified < count:
		return fmt.Errorf("%w: %d consenting relays qualify, %d needed", ErrOnionNoRoute, qualified, count)
	case exhausted:
		return fmt.Errorf("%w: no %d relays from %s found in %d tries", ErrOnionNoRoute, count, apart, routeSearchSteps)
	default:
		return fmt.Errorf("%w: %d relays from %s needed, none among %d that qualify", ErrOnionNoRoute, count, apart, qualified)
	}
}

// relaySearch is one depth-first pick: picked holds the relays chosen so
// far, and steps what is left of the budget.
type relaySearch struct {
	spread *routeSpread
	count  int
	picked []routeOption
	steps  int
}

// from extends picked from options to count relays and reports whether it
// could, leaving the spread holding them.
func (r *relaySearch) from(options []routeOption) bool {
	if len(r.picked) == r.count {
		return true
	}
	for i, option := range options {
		if r.steps--; r.steps < 0 || len(options)-i < r.count-len(r.picked) {
			return false
		}
		if hop, _ := r.spread.clash(option.groups); hop != "" {
			continue
		}
		r.hold(option)
		if r.from(options[i+1:]) {
			return true
		}
		r.release(option)
	}
	return false
}

func (r *relaySearch) hold(option routeOption) {
	r.picked = append(r.picked, option)
	r.spread.holdGroups(option.id, option.groups)
}

func (r *relaySearch) release(option routeOption) {
	r.picked = r.picked[:len(r.picked)-1]
	for _, group := range option.groups {
		delete(r.spread.held, group)
	}
}
