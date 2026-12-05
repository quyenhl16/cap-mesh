package benchmark

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

func readSocketCounters(connection *net.UDPConn) SocketCounters {
	point := SocketCounters{SampledAt: time.Now(), SocketStatus: "unknown", NamespaceStatus: "unknown"}
	raw, err := connection.SyscallConn()
	if err == nil {
		var descriptorErr error
		err = raw.Control(func(fd uintptr) {
			var stat unix.Stat_t
			if descriptorErr = unix.Fstat(int(fd), &stat); descriptorErr != nil {
				return
			}
			point.SocketInode = stat.Ino
			point.ReadBufferBytes, descriptorErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF)
		})
		if err == nil {
			err = descriptorErr
		}
	}
	if err == nil {
		var file *os.File
		file, err = os.Open("/proc/net/udp")
		if err == nil {
			point.SocketDrops, point.ReceiveQueueBytes, err = parseSocketRow(file, point.SocketInode)
			_ = file.Close()
		}
	}
	if err != nil {
		point.SocketError = err.Error()
	} else {
		point.SocketStatus = "known"
	}
	var namespace unix.Stat_t
	if err := unix.Stat("/proc/self/ns/net", &namespace); err != nil {
		point.NamespaceError = err.Error()
		return point
	}
	point.NamespaceInode = namespace.Ino
	file, err := os.Open("/proc/net/snmp")
	if err == nil {
		point.UdpRcvbufErrors, err = parseUDPRcvbufErrors(file)
		_ = file.Close()
	}
	if err != nil {
		point.NamespaceError = err.Error()
	} else {
		point.NamespaceStatus = "known"
	}
	return point
}

func parseSocketRow(input io.Reader, inode uint64) (uint64, uint64, error) {
	scanner := bufio.NewScanner(input)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 13 {
			continue
		}
		id, err := strconv.ParseUint(fields[9], 10, 64)
		if err != nil || id != inode {
			continue
		}
		drops, err := strconv.ParseUint(fields[12], 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("invalid socket drops: %w", err)
		}
		queues := strings.Split(fields[4], ":")
		if len(queues) != 2 {
			return 0, 0, fmt.Errorf("invalid socket queue columns")
		}
		queued, err := strconv.ParseUint(queues[1], 16, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("invalid socket receive queue: %w", err)
		}
		return drops, queued, nil
	}
	if err := scanner.Err(); err != nil {
		return 0, 0, err
	}
	return 0, 0, fmt.Errorf("socket inode %d not found in /proc/net/udp", inode)
}

func parseUDPRcvbufErrors(input io.Reader) (uint64, error) {
	scanner := bufio.NewScanner(input)
	var headers []string
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 || fields[0] != "Udp:" {
			continue
		}
		if headers == nil {
			headers = fields
			continue
		}
		if len(fields) != len(headers) {
			return 0, fmt.Errorf("UDP SNMP column count mismatch")
		}
		for index, name := range headers {
			if name == "RcvbufErrors" {
				return strconv.ParseUint(fields[index], 10, 64)
			}
		}
		return 0, fmt.Errorf("UDP RcvbufErrors counter missing")
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("UDP SNMP counters unavailable")
}
