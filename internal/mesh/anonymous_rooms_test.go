package mesh

import (
	"bytes"
	"crypto/ed25519"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/nat"
	"github.com/redstone-md/moss/internal/overlay"
)

const anonRoom = "contact-address"

type delivery struct {
	channel string
	data    string
}

// startParent starts an ordinary node attached to cores through its static
// peers, the way an application node is configured.
func startParent(t *testing.T, cores ...*Node) *Node {
	t.Helper()
	cfg := overlayTestConfig()
	for _, core := range cores {
		cfg.StaticPeers = append(cfg.StaticPeers, nodeAddr(core))
	}
	cfg.AnonymousRoomCores = cfg.StaticPeers
	n := startOverlayNodeWithConfig(t, "own-room", cfg)
	waitForPeerCount(t, n, len(cores))
	return n
}

// startCores starts cores that announce relay capability at once and score
// every leaf as one of two sessions from its public IP: in production a node
// and its anonymous room share the device's address, and loopback is exempt
// from that penalty.
func startCores(t *testing.T, count int) []*Node {
	t.Helper()
	cfg := overlayTestConfig()
	cfg.NAT.SuperNodeMinUptimeSec = 0
	cfg.NAT.AssumePublicReachable = true
	cores := make([]*Node, count)
	for i := range cores {
		cores[i] = startOverlayNodeWithConfig(t, "substrate", cfg)
		cores[i].SetScoringCallback(func(_ [32]byte, base float64) float64 {
			return base - 5 // gossip.ipColocationPenaltyWeight for a second session
		})
	}
	return cores
}

// inbox records what a node's application callback receives.
func inbox(n *Node) <-chan delivery {
	got := make(chan delivery, 256)
	n.SetMessageCallback(func(channel string, _ [32]byte, data []byte) {
		select {
		case got <- delivery{channel, string(data)}:
		default:
		}
	})
	return got
}

func mustOK(t *testing.T, what string, code int32) {
	t.Helper()
	if code != MOSS_OK {
		t.Fatalf("%s: code %d", what, code)
	}
}

// hostOn starts an anonymous host on parent and waits until its record is
// stored, so a guest that looks now finds it.
func hostOn(t *testing.T, parent *Node, key ed25519.PrivateKey, cores ...*Node) *Node {
	t.Helper()
	mustOK(t, "HostAnonymousRoom", parent.HostAnonymousRoom(anonRoom, nil, key))
	mustOK(t, "subscribe req", parent.SubscribeRoom(anonRoom, "req"))
	child := parent.anonymousChild(anonRoom)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, core := range cores {
			for _, entry := range core.overlayStore.Get(child.anon.lookupKey, time.Now()) {
				if entry.Peer.String() == child.localPeerID() {
					return child
				}
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("host record never reached a core")
	return nil
}

// publishUntil republishes until want arrives in got or the deadline passes.
func publishUntil(t *testing.T, from *Node, channel, payload string, got <-chan delivery, want delivery) {
	t.Helper()
	publishWithin(t, 20*time.Second, from, channel, payload, got, want)
}

// publishWithin is publishUntil with its own deadline.
func publishWithin(t *testing.T, limit time.Duration, from *Node, channel, payload string, got <-chan delivery, want delivery) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		from.PublishRoom(anonRoom, channel, []byte(payload))
		timer := time.After(250 * time.Millisecond)
	drain:
		for {
			select {
			case d := <-got:
				if d == want {
					return
				}
			case <-timer:
				break drain
			}
		}
	}
	t.Fatalf("%v never arrived", want)
}

// T1: a request reaches every owner host, and a host answers on a reply
// channel only the requester subscribed, without subscribing itself.
func TestAnonymousRoomDeliversRequestsAndReplies(t *testing.T) {
	cores := startCores(t, 1)
	key := newHostKey(t)
	owner1, owner2 := startParent(t, cores...), startParent(t, cores...)
	opener := startParent(t, cores...)
	got1, got2, gotOpener := inbox(owner1), inbox(owner2), inbox(opener)
	hostOn(t, owner1, key, cores...)
	hostOn(t, owner2, key, cores...)

	mustOK(t, "JoinAnonymousRoom", opener.JoinAnonymousRoom(anonRoom, nil, key.Public().(ed25519.PublicKey)))
	mustOK(t, "subscribe req", opener.SubscribeRoom(anonRoom, "req"))
	mustOK(t, "subscribe reply", opener.SubscribeRoom(anonRoom, "reply-7f3a"))
	publishUntil(t, opener, "req", "hello", got1, delivery{"req", "hello"})
	publishUntil(t, opener, "req", "hello", got2, delivery{"req", "hello"})
	publishUntil(t, owner2, "reply-7f3a", "answer", gotOpener, delivery{"reply-7f3a", "answer"})
}

// One household at one core: a device's own node, its host room, another
// device's node with a guest room and a bystander share a public IP, so the
// core scores each of these sessions -5 per other one (-20, below the gossip
// floor). The core still introduces the relay endpoints.
func TestAnonymousRoomSurvivesManySessionsFromOneIP(t *testing.T) {
	const sessions = 5
	cores := startCores(t, 1)
	core := cores[0]
	core.SetScoringCallback(func(_ [32]byte, base float64) float64 {
		return base - 5*(sessions-1) // gossip.ipColocationPenaltyWeight per extra session
	})
	key := newHostKey(t)
	owner, opener := startParent(t, cores...), startParent(t, cores...)
	startParent(t, cores...)
	gotOwner, gotOpener := inbox(owner), inbox(opener)
	hostOn(t, owner, key, cores...)
	mustOK(t, "JoinAnonymousRoom", opener.JoinAnonymousRoom(anonRoom, nil, key.Public().(ed25519.PublicKey)))
	mustOK(t, "subscribe req", opener.SubscribeRoom(anonRoom, "req"))
	mustOK(t, "subscribe reply", opener.SubscribeRoom(anonRoom, "reply-9c1e"))
	publishUntil(t, opener, "req", "hello", gotOwner, delivery{"req", "hello"})
	publishUntil(t, owner, "reply-9c1e", "answer", gotOpener, delivery{"reply-9c1e", "answer"})
	core.mu.RLock()
	direct := core.directPeerCountLocked()
	core.mu.RUnlock()
	if direct < sessions {
		t.Fatalf("core holds %d direct sessions, want %d", direct, sessions)
	}
}

// A guest that already reached a host finds the room again soon after the
// host restarts under a fresh throwaway identity, even though the stopped
// host's record still verifies at the core and the guest walked on it first.
func TestAnonymousRoomGuestFindsRestartedHost(t *testing.T) {
	cores := startCores(t, 1)
	key := newHostKey(t)
	owner, opener := startParent(t, cores...), startParent(t, cores...)
	gotOwner := inbox(owner)
	hostOn(t, owner, key, cores...)
	mustOK(t, "JoinAnonymousRoom", opener.JoinAnonymousRoom(anonRoom, nil, key.Public().(ed25519.PublicKey)))
	mustOK(t, "subscribe req", opener.SubscribeRoom(anonRoom, "req"))
	publishUntil(t, opener, "req", "hello", gotOwner, delivery{"req", "hello"})

	mustOK(t, "owner stops", owner.Stop())
	guest := opener.anonymousChild(anonRoom)
	deadline := time.Now().Add(10 * time.Second)
	for guest.reachesAnonymousHost() && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	time.Sleep(3 * anonymousTick) // walks on the stopped host's record, which cannot be reached
	restarted := startParent(t, cores...)
	gotRestarted := inbox(restarted)
	hostOn(t, restarted, key, cores...)
	publishWithin(t, 8*time.Second, opener, "req", "again", gotRestarted, delivery{"req", "again"})
}

// T1 on several cores: parents attached in different orders still meet,
// because both children attach to the cores nearest the lookup key.
func TestAnonymousRoomMeetsAcrossCores(t *testing.T) {
	cores := startCores(t, 3)
	key := newHostKey(t)
	owner := startParent(t, cores...)
	opener := startParent(t, cores[2], cores[1], cores[0])
	gotOwner := inbox(owner)
	hostOn(t, owner, key, cores...)

	mustOK(t, "JoinAnonymousRoom", opener.JoinAnonymousRoom(anonRoom, nil, key.Public().(ed25519.PublicKey)))
	mustOK(t, "subscribe req", opener.SubscribeRoom(anonRoom, "req"))
	publishUntil(t, opener, "req", "hello", gotOwner, delivery{"req", "hello"})
}

// T2, T3, T4: what other participants and the cores learn.
func TestAnonymousRoomHidesParticipants(t *testing.T) {
	cores := startCores(t, 1)
	core := cores[0]
	key := newHostKey(t)
	public := key.Public().(ed25519.PublicKey)
	owner := startParent(t, cores...)
	opener1, opener2 := startParent(t, cores...), startParent(t, cores...)
	gotOwner, got1, got2 := inbox(owner), inbox(opener1), inbox(opener2)
	host := hostOn(t, owner, key, cores...)
	for _, opener := range []*Node{opener1, opener2} {
		mustOK(t, "JoinAnonymousRoom", opener.JoinAnonymousRoom(anonRoom, nil, public))
		mustOK(t, "subscribe req", opener.SubscribeRoom(anonRoom, "req"))
	}
	publishUntil(t, opener1, "req", "from-1", gotOwner, delivery{"req", "from-1"})
	publishUntil(t, opener2, "req", "from-2", gotOwner, delivery{"req", "from-2"})
	guest1, guest2 := opener1.anonymousChild(anonRoom), opener2.anonymousChild(anonRoom)

	// Openers never see each other's requests: no forwarding, IHAVE or IWANT.
	time.Sleep(time.Second) // give any leak time to arrive
	for name, got := range map[string]<-chan delivery{"opener1": got1, "opener2": got2} {
		for len(got) > 0 {
			d := <-got
			if (name == "opener1" && d.data == "from-2") || (name == "opener2" && d.data == "from-1") {
				t.Fatalf("%s received another opener's request", name)
			}
		}
	}
	// Cores list hidden nodes in peer exchange like any peer, so a guest may
	// know another's throwaway id; it must never reach it.
	if guest1.peerByID(guest2.localPeerID()) != nil || guest2.peerByID(guest1.localPeerID()) != nil {
		t.Fatal("two openers hold a session to each other")
	}

	// The core knows each child only by the placeholder, never by its real
	// port, and the record for the room names only the host's throwaway id.
	for _, child := range []*Node{host, guest1, guest2} {
		core.mu.RLock()
		addr := core.knownPeers[child.localPeerID()].addr
		core.mu.RUnlock()
		if addr != anonymousPlaceholderAddr {
			t.Fatalf("core holds %q for a hidden node listening on %d", addr, child.ListenPort())
		}
		for id, peer := range child.peers {
			if !peer.relayed && id != core.localPeerID() {
				t.Fatalf("hidden node holds a direct session to %s", id[:8])
			}
		}
	}
	parents := map[string]bool{owner.localPeerID(): true, opener1.localPeerID(): true, opener2.localPeerID(): true}
	roomKeys := []overlay.NodeID{host.anon.lookupKey, overlay.ChannelKey(host.roomTopic("req"))}
	for _, roomKey := range roomKeys {
		for _, entry := range core.overlayStore.Get(roomKey, time.Now()) {
			if parents[entry.Peer.String()] || entry.Peer.String() != host.localPeerID() {
				t.Fatalf("room record provider %s is not the host's throwaway id", entry.Peer.String()[:8])
			}
			for id := range parents {
				if bytes.Contains(entry.Payload, []byte(id)) {
					t.Fatal("room record names a parent")
				}
			}
		}
	}
	// A link holder posing as a guest gets nothing on a reply channel it
	// cannot name.
	holder := startParent(t, cores...)
	gotHolder := inbox(holder)
	mustOK(t, "holder join", holder.JoinAnonymousRoom(anonRoom, nil, public))
	mustOK(t, "holder subscribe", holder.SubscribeRoom(anonRoom, "reply-guess"))
	waitForRelayedPeer(t, holder.anonymousChild(anonRoom), host.localPeerID())
	for range 5 {
		owner.PublishRoom(anonRoom, "reply-secret", []byte("answer"))
		time.Sleep(100 * time.Millisecond)
	}
	select {
	case d := <-gotHolder:
		t.Fatalf("link holder received %v", d)
	default:
	}
}

// T3 with the production transport: masked cores store the placeholder too.
func TestAnonymousRoomHidesAddressOverMasq(t *testing.T) {
	masq := func(t *testing.T, static ...string) *Node {
		t.Helper()
		cfg := overlayTestConfig()
		cfg.MasqConfig = MasqConfig{Enabled: true, CoverSNI: "en.wikipedia.org"}
		cfg.StaticPeers = static
		cfg.AnonymousRoomCores = static
		n, err := NewNode("own-room", nil, withFixtureListenPort(cfg))
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		mustOK(t, "Start", n.Start())
		t.Cleanup(func() { n.Stop() })
		return n
	}
	core := masq(t)
	makeCore(core)
	key := newHostKey(t)
	owner, opener := masq(t, nodeAddr(core)), masq(t, nodeAddr(core))
	waitForPeerCount(t, owner, 1)
	waitForPeerCount(t, opener, 1)
	gotOwner := inbox(owner)
	host := hostOn(t, owner, key, core)
	mustOK(t, "JoinAnonymousRoom", opener.JoinAnonymousRoom(anonRoom, nil, key.Public().(ed25519.PublicKey)))
	mustOK(t, "subscribe req", opener.SubscribeRoom(anonRoom, "req"))
	publishUntil(t, opener, "req", "hello", gotOwner, delivery{"req", "hello"})
	for _, child := range []*Node{host, opener.anonymousChild(anonRoom)} {
		core.mu.RLock()
		addr := core.knownPeers[child.localPeerID()].addr
		core.mu.RUnlock()
		if addr != anonymousPlaceholderAddr {
			t.Fatalf("masked core holds %q for a hidden node", addr)
		}
	}
}

// T7: argument validation, idempotence and lifecycle.
func TestAnonymousRoomAPI(t *testing.T) {
	key := newHostKey(t)
	public := key.Public().(ed25519.PublicKey)
	pinned := overlayTestConfig()
	pinned.AnonymousRoomCores = []string{"203.0.113.1:4000"}
	stopped, err := NewNode("own-room", nil, withFixtureListenPort(pinned))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	if code := stopped.HostAnonymousRoom(anonRoom, nil, key); code != MOSS_ERR_NOT_STARTED {
		t.Fatalf("stopped node: %d", code)
	}
	unpinned := startOverlayNode(t, "own-room")
	if code := unpinned.JoinAnonymousRoom(anonRoom, nil, public); code != MOSS_ERR_CONFIG_INVALID {
		t.Fatalf("a node without pinned cores joined an anonymous room: %d", code)
	}
	node := startOverlayNodeWithConfig(t, "own-room", pinned)
	mustOK(t, "JoinRoom", node.JoinRoom("plain", nil))
	for name, code := range map[string]int32{
		"short host key":   node.HostAnonymousRoom(anonRoom, nil, key[:31]),
		"short public key": node.JoinAnonymousRoom(anonRoom, nil, public[:31]),
		"empty room":       node.HostAnonymousRoom("", nil, key),
		"own room":         node.HostAnonymousRoom("own-room", nil, key),
		"joined room":      node.HostAnonymousRoom("plain", nil, key),
	} {
		if code != MOSS_ERR_CONFIG_INVALID {
			t.Errorf("%s: code %d", name, code)
		}
	}
	mustOK(t, "host", node.HostAnonymousRoom(anonRoom, nil, key))
	mustOK(t, "host again", node.HostAnonymousRoom(anonRoom, nil, key))
	child := node.anonymousChild(anonRoom)
	if child.identity.PublicKey() == node.identity.PublicKey() {
		t.Fatal("child reuses the parent identity")
	}
	for name, code := range map[string]int32{
		"other key":  node.HostAnonymousRoom(anonRoom, nil, newHostKey(t)),
		"other role": node.JoinAnonymousRoom(anonRoom, nil, public),
		"other psk":  node.HostAnonymousRoom(anonRoom, []byte("psk"), key),
		"plain join": node.JoinRoom(anonRoom, nil),
	} {
		if code != MOSS_ERR_CONFIG_INVALID {
			t.Errorf("%s: code %d", name, code)
		}
	}
	_, _ = node.CreateRoomInvite(anonRoom, strings.Repeat("ab", 32))
	if heldAsPlainRoom(node, anonRoom) {
		t.Fatal("an invite took a plain key for an anonymous room")
	}
	mustOK(t, "LeaveRoom", node.LeaveRoom(anonRoom))
	if node.anonymousChild(anonRoom) != nil || isStarted(child) {
		t.Fatal("LeaveRoom left the child running")
	}
	if code := node.SubscribeRoom(anonRoom, "req"); code != MOSS_ERR_NOT_IN_ROOM {
		t.Fatalf("subscribe after leave: %d", code)
	}
	mustOK(t, "guest", node.JoinAnonymousRoom(anonRoom, nil, public))
	child = node.anonymousChild(anonRoom)
	mustOK(t, "Stop", node.Stop())
	if isStarted(child) {
		t.Fatal("parent Stop left the child running")
	}
	mustOK(t, "Start", node.Start())
	if node.anonymousChild(anonRoom) != nil {
		t.Fatal("Start restored an anonymous room")
	}
}

// A caller reusing its key buffers after the call leaves the room's keys intact.
func TestAnonymousRoomKeepsItsOwnKeys(t *testing.T) {
	cfg := overlayTestConfig()
	cfg.AnonymousRoomCores = []string{"203.0.113.1:4000"}
	owner := startOverlayNodeWithConfig(t, "own-room", cfg)
	opener := startOverlayNodeWithConfig(t, "own-room", cfg)
	key := newHostKey(t)
	original := slices.Clone(key)
	public := slices.Clone(key.Public().(ed25519.PublicKey))
	mustOK(t, "host", owner.HostAnonymousRoom(anonRoom, nil, key))
	mustOK(t, "join", opener.JoinAnonymousRoom(anonRoom, nil, public))
	clear(key)
	clear(public)
	host, guest := owner.anonymousChild(anonRoom).anon, opener.anonymousChild(anonRoom).anon
	hint := signHostRecord(host.hostKey, host.lookupKey, "provider", []string{"203.0.113.1:4000"}, time.Now())
	if !bytes.Equal(host.hostKey, original) || !verifyHostRecord(guest.hostPublic, guest.lookupKey, "provider", hint, time.Now()) {
		t.Fatal("the room shares its key buffers with the caller")
	}
}

// A plain join racing an anonymous room for one id leaves only one of them.
func TestAnonymousRoomAndPlainJoinExcludeEachOther(t *testing.T) {
	cfg := overlayTestConfig()
	cfg.AnonymousRoomCores = []string{"203.0.113.1:4000"}
	node := startOverlayNodeWithConfig(t, "own-room", cfg)
	key := newHostKey(t)
	for i := range 20 {
		room := fmt.Sprintf("contested-%d", i)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); node.JoinRoom(room, nil) }()
		go func() { defer wg.Done(); node.HostAnonymousRoom(room, nil, key) }()
		wg.Wait()
		if heldAsPlainRoom(node, room) && node.anonymousChild(room) != nil {
			t.Fatalf("%s is both a plain and an anonymous room", room)
		}
	}
}

func heldAsPlainRoom(n *Node, room string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	_, held := n.rooms[room]
	return held
}

func isStarted(n *Node) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.started
}

// T6: a waiting owner keeps its host on one carrier and still answers a fresh
// opener.
func TestAnonymousRoomReachesWaitingHost(t *testing.T) {
	cores := startCores(t, 2)
	key := newHostKey(t)
	owner := startParent(t, cores...)
	gotOwner := inbox(owner)
	host := hostOn(t, owner, key, cores...)
	mustOK(t, "SetActivityMode", owner.SetActivityMode(ActivityWaiting))
	deadline := time.Now().Add(5 * time.Second)
	for len(host.carrierAddrs()) != 1 && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if carriers := host.carrierAddrs(); len(carriers) != 1 {
		t.Fatalf("waiting parent's host keeps %d carriers", len(carriers))
	}

	opener := startParent(t, cores...)
	gotOpener := inbox(opener)
	mustOK(t, "JoinAnonymousRoom", opener.JoinAnonymousRoom(anonRoom, nil, key.Public().(ed25519.PublicKey)))
	mustOK(t, "subscribe req", opener.SubscribeRoom(anonRoom, "req"))
	mustOK(t, "subscribe reply", opener.SubscribeRoom(anonRoom, "reply-7f3a"))
	publishUntil(t, opener, "req", "hello", gotOwner, delivery{"req", "hello"})
	publishUntil(t, owner, "reply-7f3a", "answer", gotOpener, delivery{"reply-7f3a", "answer"})
}

// Rooms started while their parents already wait still find their cores and
// each other.
func TestAnonymousRoomStartsWhileParentsWait(t *testing.T) {
	cores := startCores(t, 1)
	key := newHostKey(t)
	owner, opener := startParent(t, cores...), startParent(t, cores...)
	gotOwner, gotOpener := inbox(owner), inbox(opener)
	mustOK(t, "owner waits", owner.SetActivityMode(ActivityWaiting))
	mustOK(t, "opener waits", opener.SetActivityMode(ActivityWaiting))
	hostOn(t, owner, key, cores...)
	mustOK(t, "JoinAnonymousRoom", opener.JoinAnonymousRoom(anonRoom, nil, key.Public().(ed25519.PublicKey)))
	mustOK(t, "subscribe req", opener.SubscribeRoom(anonRoom, "req"))
	mustOK(t, "subscribe reply", opener.SubscribeRoom(anonRoom, "reply-4d2b"))
	publishUntil(t, opener, "req", "hello", gotOwner, delivery{"req", "hello"})
	publishUntil(t, owner, "reply-4d2b", "answer", gotOpener, delivery{"reply-4d2b", "answer"})
}

// A network gated by a transport PSK admits a node's anonymous rooms, which
// carry the node's gate rather than one derived from the anonymous room.
func TestAnonymousRoomPassesTransportPSKGate(t *testing.T) {
	gated := func(t *testing.T, static ...string) *Node {
		t.Helper()
		cfg := overlayTestConfig()
		cfg.Security.PSKHandshake = true
		cfg.StaticPeers = static
		cfg.AnonymousRoomCores = static
		n, err := NewNode("gated-network", []byte("network secret"), withFixtureListenPort(cfg))
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		mustOK(t, "Start", n.Start())
		t.Cleanup(func() { n.Stop() })
		return n
	}
	core := gated(t)
	makeCore(core)
	key := newHostKey(t)
	owner, opener := gated(t, nodeAddr(core)), gated(t, nodeAddr(core))
	waitForPeerCount(t, owner, 1)
	waitForPeerCount(t, opener, 1)
	gotOwner := inbox(owner)
	hostOn(t, owner, key, core)
	mustOK(t, "JoinAnonymousRoom", opener.JoinAnonymousRoom(anonRoom, nil, key.Public().(ed25519.PublicKey)))
	mustOK(t, "subscribe req", opener.SubscribeRoom(anonRoom, "req"))
	publishUntil(t, opener, "req", "hello", gotOwner, delivery{"req", "hello"})
}

// Anyone can announce itself as a core with an id next to a room's lookup key;
// a room still attaches only to the pinned cores, and every node orders that
// list the same way whatever it has learned.
func TestAnonymousRoomsAttachOnlyToPinnedCores(t *testing.T) {
	cores := startCores(t, 3)
	stranger := startOverlayNode(t, "substrate")
	key := newHostKey(t)
	owner := startParent(t, cores...)
	opener := startParent(t, cores[2], cores[1], cores[0])
	owner.handleEnvelope(owner.peerByID(cores[0].localPeerID()), stranger.signSupernodeEnvelope(gossip.Envelope{
		Type: gossip.TypeSupernodeAnnounce, AdvertisedPeerID: stranger.localPeerID(), AdvertisedAddr: nodeAddr(stranger),
		AdvertisedNATType: string(nat.TypePublic), AdvertisedReachable: true, AdvertisedRelayCapable: true,
	}))
	mustOK(t, "host", owner.HostAnonymousRoom(anonRoom, nil, key))
	mustOK(t, "join", opener.JoinAnonymousRoom(anonRoom, nil, key.Public().(ed25519.PublicKey)))
	host, guest := owner.anonymousChild(anonRoom), opener.anonymousChild(anonRoom)
	if host.anon.mayDial(nodeAddr(stranger)) {
		t.Fatal("an announced core became dialable for an anonymous room")
	}
	if a, b := host.anon.orderedSeeds(), guest.anon.orderedSeeds(); strings.Join(a, " ") != strings.Join(b, " ") || len(a) != 3 {
		t.Fatalf("host seeds %v, guest seeds %v", a, b)
	}
}
