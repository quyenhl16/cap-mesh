//go:build !linux

package benchmark

import (
	"net"
	"time"
)

func readSocketCounters(connection *net.UDPConn) SocketCounters {
	return SocketCounters{SampledAt: time.Now(), SocketStatus: "unknown", NamespaceStatus: "unknown",
		SocketError: "socket/proc counters require Linux", NamespaceError: "UDP SNMP counters require Linux"}
}
