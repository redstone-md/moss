//go:build darwin

package transport

import (
	"net"
	"testing"

	"golang.org/x/sys/unix"
)

// TestApplyBindScopesEverySocketFamily is the DHT regression: its socket is
// opened as "udp", which Go makes dual-stack (AF_INET6), and IP_BOUND_IF
// alone was refused there. Every family a call site can open has to bind,
// and the kernel has to report the interface back.
func TestApplyBindScopesEverySocketFamily(t *testing.T) {
	iface, err := findUpNonLoopback()
	if err != nil {
		t.Skipf("no usable interface: %v", err)
	}
	for _, network := range []string{"udp4", "udp", "udp6"} {
		t.Run(network, func(t *testing.T) {
			conn, err := net.ListenPacket(network, ":0")
			if err != nil {
				t.Skipf("%s sockets unavailable: %v", network, err)
			}
			defer conn.Close()
			if err := ApplyBindToPacket(conn, iface.Index); err != nil {
				t.Fatalf("bind %s socket to %s: %v", network, iface.Name, err)
			}
			if got := boundInterface(t, conn.(*net.UDPConn)); got != iface.Index {
				t.Fatalf("%s socket bound to index %d, want %d", network, got, iface.Index)
			}
		})
	}
}

// boundInterface reads the scope back through whichever option the socket's
// family carries.
func boundInterface(t *testing.T, conn *net.UDPConn) int {
	t.Helper()
	rc, err := conn.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn: %v", err)
	}
	bound := 0
	if err := rc.Control(func(fd uintptr) {
		if v4, err := unix.GetsockoptInt(int(fd), unix.IPPROTO_IP, darwinIPBoundIF); err == nil && v4 != 0 {
			bound = v4
		}
		if v6, err := unix.GetsockoptInt(int(fd), unix.IPPROTO_IPV6, darwinIPv6BoundIF); err == nil && v6 != 0 {
			bound = v6
		}
	}); err != nil {
		t.Fatalf("RawConn.Control: %v", err)
	}
	return bound
}
