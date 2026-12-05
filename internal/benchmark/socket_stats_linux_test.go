//go:build linux

package benchmark

import (
	"net"
	"strings"
	"testing"
)

func TestLinuxCounterParsers(t *testing.T) {
	input := "sl local_address rem_address st tx_queue:rx_queue tr tm->when retrnsmt uid timeout inode ref pointer drops\n" +
		"1: 00000000:2328 00000000:0000 07 00000000:00000100 00:00000000 00000000 65532 0 1234 2 00000000 19\n"
	drops, queue, err := parseSocketRow(strings.NewReader(input), 1234)
	if err != nil || drops != 19 || queue != 256 {
		t.Fatal(drops, queue, err)
	}
	if _, _, err := parseSocketRow(strings.NewReader(input), 999); err == nil {
		t.Fatal("missing socket accepted")
	}
	value, err := parseUDPRcvbufErrors(strings.NewReader("Ip: Other\nIp: 0\nUdp: OutDatagrams RcvbufErrors InDatagrams\nUdp: 9 17 8\n"))
	if err != nil || value != 17 {
		t.Fatal(value, err)
	}
	for _, input := range []string{"Udp: InDatagrams\nUdp: 1\n", "Udp: RcvbufErrors Other\nUdp: 1\n", "Udp: RcvbufErrors\nUdp: bad\n"} {
		if _, err := parseUDPRcvbufErrors(strings.NewReader(input)); err == nil {
			t.Fatal("invalid counters accepted")
		}
	}
}

func TestLinuxSocketOverflowCounters(t *testing.T) {
	receiver, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	if err := receiver.SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	before := readSocketCounters(receiver)
	if before.SocketStatus != "known" || before.NamespaceStatus != "known" || before.ReadBufferBytes < 4096 {
		t.Fatalf("unavailable Linux counters: %+v", before)
	}
	sender, err := net.DialUDP("udp4", nil, receiver.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	for i := 0; i < 2000; i++ {
		if _, err := sender.Write(make([]byte, 512)); err != nil {
			t.Fatal(err)
		}
	}
	after := readSocketCounters(receiver)
	telemetry := ReceiverTelemetry{Before: &before, After: &after}
	telemetry.calculateDeltas()
	if telemetry.SocketDrops.Status != "known" || telemetry.SocketDrops.Value == 0 || after.ReceiveQueueBytes == 0 {
		t.Fatalf("overflow not recorded: %+v %+v", telemetry, after)
	}
}
