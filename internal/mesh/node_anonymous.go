package mesh

import (
	"crypto/ed25519"
	"errors"
	"sync"

	"github.com/redstone-md/moss/internal/overlay"
)

// An anonymous room runs inside a hidden child node: a throwaway identity, no
// public listener, no discovery and no work for the network. Hosts are found
// only through records signed by the room's host key; guests reach them over
// relay sessions at the cores those records name. Nothing the child sends can
// carry its parent's identity, rooms or address, because it holds none of them.

type anonymousRole uint8

const (
	anonymousHost anonymousRole = iota + 1
	anonymousGuest
)

// anonymousPlaceholderAddr is what a hidden node advertises in place of an
// address. Relays only introduce endpoints whose key claim names a non-empty
// address, so the claim carries this RFC 5737 documentation address, which
// never routes. Every hidden node shares it, so the network's per-host dial
// backoff bounds the dials of peers that learn it.
const anonymousPlaceholderAddr = "192.0.2.1:9"

// anonymousMaxCarriers bounds the cores a hidden node attaches to.
const anonymousMaxCarriers = 2

// errAnonymousDial refuses a dial outside a hidden node's allowlist.
var errAnonymousDial = errors.New("mesh: anonymous node dials only its seeds and verified host attachments")

// anonymousSeed is a core a hidden node may attach to. id is empty when the
// parent knows the address but not yet the identity behind it. configured
// marks an operator's static peer: anyone can announce itself as a core and
// grind an id near a room's lookup key, but not get into the configuration.
type anonymousSeed struct {
	id, addr   string
	configured bool
}

// anonymousPosture marks a node as a hidden participant of one anonymous room.
// It is fixed at construction; the guest's verified-host state has its own
// lock, which is never held while calling into the node.
type anonymousPosture struct {
	role       anonymousRole
	hostKey    ed25519.PrivateKey // host only
	hostPublic ed25519.PublicKey
	// lookupKey is where host records live; both roles derive it from the
	// room key and the host public key.
	lookupKey overlay.NodeID
	// transportPSK is the parent's handshake gate, so a child reaches the
	// same cores its parent does.
	transportPSK []byte
	// seeds reads the parent's core catalog at dial time.
	seeds func() []anonymousSeed

	mu       sync.Mutex
	dialable map[string]struct{} // attachments named by verified host records
	hosts    map[string]struct{} // throwaway ids of verified hosts
}

// restrained reports whether the node does no work for the network: no
// forwarding, relaying for others, hole punching, probing or peer catalog.
// Waiting nodes are restrained to save power, hidden nodes to stay hidden.
func (n *Node) restrained() bool {
	return n.anon != nil || n.waitingRequested()
}

// mayDial is the hidden node's dial allowlist: its parent's cores and the
// attachments of verified host records, never an address learned from peers.
func (a *anonymousPosture) mayDial(addr string) bool {
	if addr == anonymousPlaceholderAddr {
		return false
	}
	a.mu.Lock()
	_, verified := a.dialable[addr]
	a.mu.Unlock()
	if verified {
		return true
	}
	for _, seed := range a.seeds() {
		if seed.addr == addr {
			return true
		}
	}
	return false
}

// trustHost records a host whose record verified, and the cores it named.
func (a *anonymousPosture) trustHost(peerID string, attachments []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.hosts == nil {
		a.hosts = make(map[string]struct{})
		a.dialable = make(map[string]struct{})
	}
	a.hosts[peerID] = struct{}{}
	for _, addr := range attachments {
		a.dialable[addr] = struct{}{}
	}
}

func (a *anonymousPosture) isHost(peerID string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, ok := a.hosts[peerID]
	return ok
}

// anonymousTopicPeerLocked restricts a hidden node's topic peers by role: a
// host talks to the guests that relayed to it, a guest only to hosts it
// verified. Cores never join a hidden node's topics. The caller holds n.mu.
func (n *Node) anonymousTopicPeerLocked(peerID string) bool {
	if n.anon == nil {
		return true
	}
	peer := n.peers[peerID]
	if peer == nil || !peer.relayed {
		return false
	}
	return n.anon.role == anonymousHost || n.anon.isHost(peerID)
}

func (n *Node) anonymousTopicPeer(peerID string) bool {
	if n.anon == nil {
		return true
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.anonymousTopicPeerLocked(peerID)
}

// refusesInboundRelay reports whether this node turns away relay sessions it
// did not open. A guest's only relayed peers are hosts it chose.
func (n *Node) refusesInboundRelay() bool {
	return n.anon != nil && n.anon.role == anonymousGuest
}
