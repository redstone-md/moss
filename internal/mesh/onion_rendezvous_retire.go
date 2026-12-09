package mesh

import (
	"fmt"
	"slices"
	"time"
)

// An end keeps waiting at its guard relay so a peer cannot redraw it, which
// also keeps it at a relay that took its mailbox and then went silent. Only
// the end's own host can move it off: retiring a rendezvous it opened sends
// that relay to the back of its rendezvous relays for onionRelayRetirement.
// A retired relay is demoted, never excluded, so a contact that stays
// silent through every rebuild cannot leave the end without a relay to
// wait at. Nothing a peer sends retires a relay.

// onionRelayRetirement is the retirement window: a retired relay goes last
// for ten minutes.
const onionRelayRetirement = 10 * time.Minute

// onionRetiredRelayLimit bounds the relays an end holds retired; past it,
// the retirement that ends soonest ends early.
const onionRetiredRelayLimit = 16

// relayRetirement is one retired relay and the end of its window.
type relayRetirement struct {
	relay string
	until time.Time
}

// RetireOnionRendezvous closes the rendezvous this node opened at address
// and retires its relay: the relay stops being the guard and goes after
// every other relay this node's rendezvous could wait at for
// onionRelayRetirement. An address this node does not hold is refused and
// changes nothing.
func (n *Node) RetireOnionRendezvous(address string) error {
	parsed, err := parseRendezvousAddress(address)
	if err == nil && !n.onion.rendezvous.retire(parsed) {
		err = fmt.Errorf("%w: this node holds no rendezvous at %s", ErrOnionNoRoute, shortPeerID(parsed.mailbox))
	}
	return n.NoteError(err)
}

// retire drops the rendezvous held at exactly address and retires the relay
// it waits at, reporting whether this node held it.
func (e *rendezvousEnds) retire(address rendezvousAddress) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	held := e.held[address.mailbox]
	if held == nil || held.address.String() != address.String() {
		return false
	}
	relay := held.address.relay
	delete(e.held, address.mailbox)
	if e.guard == relay {
		e.guard = ""
	}
	e.retireLocked(relay)
	return true
}

// retireLocked opens a fresh window for relay. Every window is as long, so
// retirements kept in the order they were made end in that order too, and
// the first is the one a full set drops.
func (e *rendezvousEnds) retireLocked(relay string) {
	now := e.now()
	e.retired = slices.DeleteFunc(e.retired, func(r relayRetirement) bool {
		return r.relay == relay || !now.Before(r.until)
	})
	e.retired = append(e.retired, relayRetirement{relay: relay, until: now.Add(onionRelayRetirement)})
	if len(e.retired) > onionRetiredRelayLimit {
		e.retired = slices.Delete(e.retired, 0, 1)
	}
}

// demoteRetired moves the retired relays among relays behind every other,
// the one whose retirement ends soonest first, keeping each group's order.
func (e *rendezvousEnds) demoteRetired(relays []string) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	ends := make(map[string]time.Time)
	for _, id := range relays {
		if until, retired := e.retiredUntilLocked(id); retired {
			ends[id] = until
		}
	}
	isRetired := func(id string) bool { _, ok := ends[id]; return ok }
	fresh := slices.DeleteFunc(slices.Clone(relays), isRetired)
	retired := slices.DeleteFunc(relays, func(id string) bool { return !isRetired(id) })
	slices.SortStableFunc(retired, func(a, b string) int { return ends[a].Compare(ends[b]) })
	return slices.Concat(fresh, retired)
}

// retiredUntilLocked reports whether relay is retired now and until when.
func (e *rendezvousEnds) retiredUntilLocked(relay string) (time.Time, bool) {
	i := slices.IndexFunc(e.retired, func(r relayRetirement) bool { return r.relay == relay })
	if i < 0 || !e.now().Before(e.retired[i].until) {
		return time.Time{}, false
	}
	return e.retired[i].until, true
}

// setClock makes retirements run on now; tests use it to step past them.
func (e *rendezvousEnds) setClock(now func() time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.now = now
}
