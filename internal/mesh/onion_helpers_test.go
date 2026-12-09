package mesh

import (
	"encoding/hex"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	mcrypto "github.com/redstone-md/moss/internal/crypto"
)

// onionNet is a loopback network for onion tests. Every node is started on
// the same isolated substrate; links are only the static ones a test asks
// for, and a node built with maxPeers 1 keeps exactly its one link, so the
// sender and the target never get a session of their own.
type onionNet struct {
	t       *testing.T
	network string
}

func newOnionNet(t *testing.T) *onionNet {
	return &onionNet{t: t, network: "onion-" + t.Name()}
}

type onionNodeSpec struct {
	relay    bool
	operator string
	limitKiB int
	maxPeers int
	links    []*Node
	fast     *FastRelayConfig
	// identity is the node's own; a fresh one when nil.
	identity *mcrypto.Identity
	// authority is the fast relay authority the node pins.
	authority string
	// goal is the node's discovery neighbour goal; the default when zero.
	goal int
}

func (o *onionNet) start(spec onionNodeSpec) *Node {
	o.t.Helper()
	cfg := isolatedTestConfig(o.network)
	cfg.GossipSub.HeartbeatMS = 50
	cfg.OnionRelay = OnionRelayConfig{Enabled: spec.relay, MaxBandwidthKBPS: spec.limitKiB, Operator: spec.operator, Fast: spec.fast}
	cfg.OnionFastAuthority = spec.authority
	if spec.maxPeers > 0 {
		cfg.MaxPeers = spec.maxPeers
	}
	if spec.goal > 0 {
		cfg.GossipSub.D, cfg.GossipSub.DLo, cfg.GossipSub.DHigh, cfg.GossipSub.DOut = spec.goal, spec.goal, spec.goal, spec.goal
	}
	for _, link := range spec.links {
		cfg.StaticPeers = append(cfg.StaticPeers, net.JoinHostPort("127.0.0.1", strconv.Itoa(link.ListenPort())))
	}
	node, err := NewNodeWithIdentity("mesh-onion", nil, cfg, spec.identity)
	if err != nil {
		o.t.Fatalf("NewNode: %v", err)
	}
	if code := node.Start(); code != MOSS_OK {
		o.t.Fatalf("Start: %d", code)
	}
	o.t.Cleanup(func() { node.Stop() })
	return node
}

func onionID(n *Node) string {
	pub := n.PublicKey()
	return hex.EncodeToString(pub[:])
}

// waitForOnionKeys blocks until node's directory holds an onion key for every
// peer in want.
func waitForOnionKeys(t *testing.T, node *Node, want ...*Node) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		missing := 0
		directory := node.onion.directory.snapshot()
		for _, peer := range want {
			if _, known := directory[onionID(peer)]; !known {
				missing++
			}
		}
		if missing == 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("directory never learned every onion key; info=%s", node.MeshInfoJSON())
}

// packetSink records what a node's packet callback receives.
type packetSink struct {
	mu      sync.Mutex
	got     [][]byte
	senders []string
	arrived chan struct{}
}

func sinkPackets(node *Node) *packetSink {
	sink := &packetSink{arrived: make(chan struct{}, 1024)}
	node.SetPacketCallback(func(sender [32]byte, data []byte) {
		sink.mu.Lock()
		sink.got = append(sink.got, append([]byte(nil), data...))
		sink.senders = append(sink.senders, hex.EncodeToString(sender[:]))
		sink.mu.Unlock()
		sink.arrived <- struct{}{}
	})
	return sink
}

func (s *packetSink) waitFor(t *testing.T, count int) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for s.count() < count {
		select {
		case <-s.arrived:
		case <-timeout:
			t.Fatalf("received %d packets, want %d", s.count(), count)
		}
	}
}

func (s *packetSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.got)
}

func assertNoSession(t *testing.T, a, b *Node) {
	t.Helper()
	a.mu.RLock()
	_, linked := a.peers[onionID(b)]
	a.mu.RUnlock()
	if linked {
		t.Fatal("sender and target hold a session of their own; the test proves nothing about the onion path")
	}
}
