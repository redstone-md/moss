package transport

import (
	"net"
	"testing"
)

func TestListenPairResolvesHostnameForTCPAndUDP(t *testing.T) {
	t.Setenv("MOSS_LISTEN_HOST", "localhost")

	ln, udpListener, _, err := ListenPair(0, HandshakeConfig{})
	if err != nil {
		t.Fatalf("ListenPair failed: %v", err)
	}
	defer ln.Close()
	defer udpListener.Close()

	tcpAddr := ln.Addr().(*net.TCPAddr)
	udpAddr := udpListener.Addr().(*net.UDPAddr)
	if !tcpAddr.IP.IsLoopback() {
		t.Fatalf("TCP listener bound outside loopback: %s", tcpAddr)
	}
	if !udpAddr.IP.IsLoopback() {
		t.Fatalf("UDP listener bound outside loopback: %s", udpAddr)
	}
	if tcpAddr.Port != udpAddr.Port {
		t.Fatalf("TCP/UDP ports differ: tcp=%d udp=%d", tcpAddr.Port, udpAddr.Port)
	}
}

func TestListenUDPRejectsUnresolvableHost(t *testing.T) {
	t.Setenv("MOSS_LISTEN_HOST", "invalid host")

	udpListener, _, err := ListenUDP(0, HandshakeConfig{})
	if err == nil {
		_ = udpListener.Close()
		t.Fatal("ListenUDP unexpectedly accepted unresolvable host")
	}
}

// A node that must not be reachable from outside the host binds loopback even
// when the process-wide listen host is the wildcard.
func TestLoopbackOnlyListenersIgnoreWildcardHost(t *testing.T) {
	t.Setenv("MOSS_LISTEN_HOST", "0.0.0.0")
	cfg := HandshakeConfig{LoopbackOnly: true}

	ln, udpListener, _, err := ListenPair(0, cfg)
	if err != nil {
		t.Fatalf("ListenPair failed: %v", err)
	}
	defer ln.Close()
	defer udpListener.Close()
	masq, masqUDP, _, err := ListenMasqPair(0, "cover.example", cfg)
	if err != nil {
		t.Fatalf("ListenMasqPair failed: %v", err)
	}
	defer masq.Close()
	defer masqUDP.Close()

	for _, addr := range []net.Addr{ln.Addr(), udpListener.Addr(), masq.Addr(), masqUDP.Addr()} {
		host, _, _ := net.SplitHostPort(addr.String())
		if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
			t.Fatalf("loopback-only listener bound %s", addr)
		}
	}
}
