package mesh

import (
	"bytes"
	"crypto/ed25519"
)

// anonymousMaxPeers caps a hidden node's peers: two carriers and the guests
// (or hosts) relayed to it.
const anonymousMaxPeers = 64

// HostAnonymousRoom listens in room under a throwaway identity. Guests find
// it only through records signed by hostKey, and reach it through relay
// sessions; they learn neither this node's id nor its address. The node must
// be started. SubscribeRoom, PublishRoom and UnsubscribeRoom work on the room
// as on any other; LeaveRoom and Stop end it, and Start does not restore it.
// Calling again with the same room, PSK and key is a no-op.
func (n *Node) HostAnonymousRoom(room string, psk []byte, hostKey ed25519.PrivateKey) int32 {
	if len(hostKey) != ed25519.PrivateKeySize {
		return MOSS_ERR_CONFIG_INVALID
	}
	public, _ := hostKey.Public().(ed25519.PublicKey)
	return n.startAnonymousRoom(room, psk, &anonymousPosture{role: anonymousHost, hostKey: hostKey, hostPublic: public})
}

// JoinAnonymousRoom joins room as a guest under a throwaway identity and talks
// only to hosts whose records verify under hostPublic. Publishes return
// MOSS_ERR_NO_PEERS until a host is reached. Otherwise it behaves like
// HostAnonymousRoom.
func (n *Node) JoinAnonymousRoom(room string, psk []byte, hostPublic ed25519.PublicKey) int32 {
	if len(hostPublic) != ed25519.PublicKeySize {
		return MOSS_ERR_CONFIG_INVALID
	}
	return n.startAnonymousRoom(room, psk, &anonymousPosture{role: anonymousGuest, hostPublic: hostPublic})
}

func (n *Node) startAnonymousRoom(room string, psk []byte, posture *anonymousPosture) int32 {
	if room == "" || room == n.meshID {
		return MOSS_ERR_CONFIG_INVALID
	}
	n.mu.RLock()
	started := n.started
	_, joined := n.rooms[room]
	existing := n.anonRooms[room]
	n.mu.RUnlock()
	switch {
	case !started:
		return MOSS_ERR_NOT_STARTED
	case joined:
		return MOSS_ERR_CONFIG_INVALID
	case existing != nil:
		return sameAnonymousRoom(existing, room, psk, posture)
	}
	child, err := n.newAnonymousChild(room, psk, posture)
	if err != nil {
		n.setLastError(err.Error())
		return MOSS_ERR_INTERNAL
	}
	if code := child.Start(); code != MOSS_OK {
		n.setLastError(child.LastError())
		return MOSS_ERR_INTERNAL
	}
	child.SetMessageCallback(n.forwardAnonymousMessage)
	n.mu.Lock()
	_, joined = n.rooms[room]
	if !n.started || joined || n.anonRooms[room] != nil {
		// Stopped, or another caller took the room, while the child started.
		n.mu.Unlock()
		child.Stop()
		return n.startAnonymousRoom(room, psk, posture)
	}
	if n.anonRooms == nil {
		n.anonRooms = make(map[string]*Node)
	}
	n.anonRooms[room] = child
	waiting := n.waitingRequested()
	n.mu.Unlock()
	if waiting {
		child.SetActivityMode(ActivityWaiting)
	}
	return MOSS_OK
}

// sameAnonymousRoom accepts a repeated call only if it asks for exactly the
// room that already runs.
func sameAnonymousRoom(existing *Node, room string, psk []byte, posture *anonymousPosture) int32 {
	if existing.anon.role != posture.role || !bytes.Equal(existing.anon.hostPublic, posture.hostPublic) ||
		!bytes.Equal(existing.roomKey, deriveRoomKey(room, psk)) {
		return MOSS_ERR_CONFIG_INVALID
	}
	return MOSS_OK
}

// newAnonymousChild builds the hidden node that serves one anonymous room. Its
// config starts empty and copies only what it needs to speak to its parent's
// cores, so any future knob defaults to off: no trackers, LAN, DHT, port
// mapping, peer cache, telemetry, Veil or debug plane. Its identity is fresh
// and lives only in memory.
func (n *Node) newAnonymousChild(room string, psk []byte, posture *anonymousPosture) (*Node, error) {
	parent := n.config
	cfg := Config{
		NetworkID:           parent.NetworkID,
		AnnounceIntervalSec: parent.AnnounceIntervalSec,
		AnnounceJitterSec:   parent.AnnounceJitterSec,
		MaxPeers:            anonymousMaxPeers,
		BootstrapTimeoutSec: parent.BootstrapTimeoutSec,
		BindInterface:       parent.BindInterface,
		GossipSub:           parent.GossipSub,
		NAT: NATConfig{
			RelayMaxBandwidthKBPS: parent.NAT.RelayMaxBandwidthKBPS,
			RelaySustainedKiBPS:   parent.NAT.RelaySustainedKiBPS,
			RelayMaxSessions:      parent.NAT.RelayMaxSessions,
			RelaySessionTTLSec:    parent.NAT.RelaySessionTTLSec,
		},
		Security:   parent.Security,
		Transport:  parent.Transport,
		ObfsPadMax: parent.ObfsPadMax,
		MasqConfig: parent.MasqConfig,
	}
	child, err := NewNodeWithIdentity(room, psk, cfg, nil)
	if err != nil {
		return nil, err
	}
	posture.lookupKey = anonymousLookupKey(child.roomKey, posture.hostPublic)
	posture.transportPSK = n.transportHandshakePSK()
	posture.seeds = n.anonymousSeedCatalog
	child.anon = posture
	return child, nil
}

// anonymousSeedCatalog lists the cores this node's children may attach to:
// configured static peers, and every publicly reachable peer it knows of as a
// fallback.
func (n *Node) anonymousSeedCatalog() []anonymousSeed {
	n.mu.RLock()
	defer n.mu.RUnlock()
	seeds := make([]anonymousSeed, 0, len(n.config.StaticPeers)+len(n.knownPeers))
	listed := make(map[string]struct{}, cap(seeds))
	idAt := make(map[string]string, len(n.knownPeers))
	for id, info := range n.knownPeers {
		if info.addr == "" {
			continue
		}
		idAt[info.addr] = id
	}
	for _, addr := range n.config.StaticPeers {
		if _, dup := listed[addr]; !dup && addr != "" {
			seeds = append(seeds, anonymousSeed{id: idAt[addr], addr: addr, configured: true})
			listed[addr] = struct{}{}
		}
	}
	for id, info := range n.knownPeers {
		if _, dup := listed[info.addr]; !dup && info.publicReachable && info.addr != "" {
			seeds = append(seeds, anonymousSeed{id: id, addr: info.addr})
		}
	}
	return seeds
}

// forwardAnonymousMessage hands a child's delivery to this node's message
// callback. Only messages cross over; the child's peer events name throwaway
// ids the application has no use for.
func (n *Node) forwardAnonymousMessage(channel string, sender [32]byte, data []byte) {
	n.mu.RLock()
	cb := n.messageCB
	n.mu.RUnlock()
	if cb != nil {
		cb(channel, sender, data)
	}
}

// anonymousChild returns the child serving room, if room is anonymous.
func (n *Node) anonymousChild(room string) *Node {
	if room == "" {
		return nil
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.anonRooms[room]
}

// leaveAnonymousRoom stops room's child, reporting whether there was one.
func (n *Node) leaveAnonymousRoom(room string) bool {
	n.mu.Lock()
	child := n.anonRooms[room]
	delete(n.anonRooms, room)
	n.mu.Unlock()
	if child == nil {
		return false
	}
	child.Stop()
	return true
}

// takeAnonymousChildrenLocked empties the children map for Stop, which stops
// them after releasing the lock. The caller holds n.mu.
func (n *Node) takeAnonymousChildrenLocked() map[string]*Node {
	children := n.anonRooms
	n.anonRooms = nil
	return children
}

// anonymousChildren snapshots the children for propagation outside n.mu.
func (n *Node) anonymousChildren() []*Node {
	n.mu.RLock()
	defer n.mu.RUnlock()
	children := make([]*Node, 0, len(n.anonRooms))
	for _, child := range n.anonRooms {
		children = append(children, child)
	}
	return children
}
