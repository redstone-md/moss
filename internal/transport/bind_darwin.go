//go:build darwin

package transport

import (
	"errors"
	"fmt"
	"syscall"

	"golang.org/x/sys/unix"
)

// IP_BOUND_IF is the macOS equivalent of Windows' IP_UNICAST_IF: it locks
// outbound unicast packets to a specific interface index, overriding the
// routing table. Defined in <netinet/in.h> as option 25 at IPPROTO_IP.
const darwinIPBoundIF = 25

// IPV6_BOUND_IF is the same lock for an AF_INET6 socket, option 125 at
// IPPROTO_IPV6 in <netinet6/in6.h>. A dual-stack socket is AF_INET6, so this
// is the option that scopes it, IPv4-mapped traffic included.
const darwinIPv6BoundIF = 125

// applyBindInterface scopes the socket to one interface whatever its
// address family.
//
// Each option exists only on its own family: IP_BOUND_IF is refused on an
// AF_INET6 socket and IPV6_BOUND_IF on an AF_INET one. A "udp" or "tcp"
// socket is AF_INET6 when it listens on the wildcard address (Go makes it
// dual-stack) or reaches an IPv6 peer, so setting only IP_BOUND_IF failed
// there. That cost the DHT, which listens on "udp" ":port" and stops when
// its bind fails. Both are tried and one has to take.
func applyBindInterface(rc syscall.RawConn, ifIndex int) error {
	if ifIndex <= 0 {
		return nil
	}
	var v4Err, v6Err error
	ctrlErr := rc.Control(func(fd uintptr) {
		v4Err = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, darwinIPBoundIF, ifIndex)
		v6Err = unix.SetsockoptInt(int(fd), unix.IPPROTO_IPV6, darwinIPv6BoundIF, ifIndex)
	})
	if ctrlErr != nil {
		return fmt.Errorf("bind interface: RawConn.Control: %w", ctrlErr)
	}
	if v4Err != nil && v6Err != nil {
		return fmt.Errorf("bind interface: setsockopt(IP_BOUND_IF/IPV6_BOUND_IF, %d): %w",
			ifIndex, errors.Join(v4Err, v6Err))
	}
	return nil
}
