package mesh

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
)

// newHiddenNode builds an unstarted node in the hidden posture of role whose
// parent catalog is seeds.
func newHiddenNode(t *testing.T, role anonymousRole, seeds ...string) *Node {
	t.Helper()
	n, err := NewNode("anonymous-room", nil, withFixtureListenPort(overlayTestConfig()))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	n.anon = &anonymousPosture{role: role, seeds: func() []anonymousSeed {
		out := make([]anonymousSeed, 0, len(seeds))
		for _, addr := range seeds {
			out = append(out, anonymousSeed{addr: addr})
		}
		return out
	}}
	return n
}

func startHiddenNode(t *testing.T, role anonymousRole, seeds ...string) *Node {
	t.Helper()
	n := newHiddenNode(t, role, seeds...)
	if code := n.Start(); code != MOSS_OK {
		t.Fatalf("Start: %d (%s)", code, n.LastError())
	}
	t.Cleanup(func() { n.Stop() })
	return n
}

// decoyListener counts every TCP connection made to it.
func decoyListener(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	var accepted atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			_ = conn.Close()
		}
	}()
	return ln.Addr().String(), &accepted
}

func TestHiddenNodeAdvertisesOnlyThePlaceholder(t *testing.T) {
	hidden := startHiddenNode(t, anonymousHost)
	if got := hidden.advertisedListenAddr(); got != anonymousPlaceholderAddr {
		t.Fatalf("hidden node advertised %q", got)
	}
	if isLoopbackAddr(anonymousPlaceholderAddr) || knownPeerAddrRank(anonymousPlaceholderAddr) != 3 {
		t.Fatal("old nodes would drop or demote the placeholder in a key claim")
	}
	if hidden.anon.mayDial(anonymousPlaceholderAddr) {
		t.Fatal("a hidden node may dial the placeholder")
	}
	// The listener binds loopback, so nobody outside the host can dial it.
	host, _, _ := net.SplitHostPort(hidden.listener.Addr().String())
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		t.Fatalf("hidden node listens on %s", hidden.listener.Addr())
	}
}

func TestHiddenNodeDialsOnlyItsSeeds(t *testing.T) {
	core := startOverlayNode(t, "substrate")
	decoy, accepted := decoyListener(t)
	hidden := startHiddenNode(t, anonymousGuest, nodeAddr(core))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := hidden.connectPeer(ctx, decoy); err != errAnonymousDial {
		t.Fatalf("dial outside the allowlist: %v", err)
	}
	if err := hidden.connectPeerUDPWithHint(ctx, "", nodeAddr(core)); err != errAnonymousDial {
		t.Fatalf("UDP dial to a seed: %v", err)
	}
	if err := hidden.connectPeer(ctx, nodeAddr(core)); err != nil || hidden.peerByID(core.localPeerID()) == nil {
		t.Fatalf("seed dial failed: %v", err)
	}
	hidden.anon.trustHost("host", []string{decoy})
	if !hidden.anon.mayDial(decoy) {
		t.Fatal("a verified host attachment is not dialable")
	}
	hidden.anon.trustHost("host", nil)
	if accepted.Load() != 0 {
		t.Fatal("the decoy saw a connection before its record verified")
	}
}

// A relayed stranger can name any address in punch and reachability control;
// the hidden node must never dial it.
func TestHiddenNodeIgnoresDirectPathControl(t *testing.T) {
	decoy, accepted := decoyListener(t)
	hidden := startHiddenNode(t, anonymousHost)
	stranger := &peerConn{id: "stranger", addr: decoy, session: newRecordedSession(t).session}
	hidden.mu.Lock()
	hidden.peers[stranger.id] = stranger
	hidden.mu.Unlock()

	hidden.handleHolePunchCoord(stranger, gossip.Envelope{
		Type: gossip.TypeHolePunchCoord, RelaySource: stranger.id, RelayTarget: hidden.localPeerID(), AdvertisedAddr: decoy,
	})
	hidden.handleReachabilityRequest(stranger, gossip.Envelope{
		Type: gossip.TypeReachabilityRequest, RequestID: "probe", AdvertisedAddr: decoy,
	})
	if hidden.tryDirectUpgrade(stranger.id, time.Second) {
		t.Fatal("hidden node upgraded a relayed peer to a direct path")
	}
	time.Sleep(200 * time.Millisecond) // a dial would be asynchronous
	if accepted.Load() != 0 {
		t.Fatal("hidden node dialed an address a peer named")
	}
}

func TestHiddenTopicPeersFollowRole(t *testing.T) {
	for _, tc := range []struct {
		role              anonymousRole
		verified, relayed bool
		want              bool
	}{
		{anonymousHost, false, true, true},
		{anonymousHost, false, false, false},
		{anonymousGuest, true, true, true},
		{anonymousGuest, false, true, false},
		{anonymousGuest, true, false, false},
	} {
		hidden := newHiddenNode(t, tc.role)
		hidden.peers["peer"] = &peerConn{id: "peer", relayed: tc.relayed}
		if tc.verified {
			hidden.anon.trustHost("peer", nil)
		}
		if got := hidden.anonymousTopicPeer("peer"); got != tc.want {
			t.Fatalf("%+v: topic peer = %v", tc, got)
		}
	}
}

func TestHiddenGuestRefusesInboundRelay(t *testing.T) {
	_, remote, _ := peerExchangeFixture(t, 0)
	guest := newHiddenNode(t, anonymousGuest)
	recorded := newRecordedSession(t)
	via := &peerConn{id: "core", session: recorded.session}
	guest.peers[via.id] = via
	guest.handleRelayRequest(via, remote.signRelayRequestEnvelope(gossip.Envelope{
		Type: gossip.TypeRelayRequest, RelaySession: "inbound", RelaySource: remote.localPeerID(), RelayTarget: guest.localPeerID(),
	}))
	if len(guest.relayLocals) != 0 || guest.peerByID(remote.localPeerID()) != nil {
		t.Fatal("guest admitted a relay session it did not open")
	}
	if recorded.writeCount() != 1 {
		t.Fatalf("guest answered the refused relay with %d writes, want one close", recorded.writeCount())
	}
}
