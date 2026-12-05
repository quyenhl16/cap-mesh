package benchmark

import (
	"context"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

func TestCounterDifference(t *testing.T) {
	for _, tc := range []struct {
		name            string
		available, same bool
		before, after   uint64
		status          string
		value           uint64
	}{
		{"zero", true, true, 7, 7, "known", 0}, {"growth", true, true, 7, 19, "known", 12},
		{"unavailable", false, true, 7, 19, "unknown", 0}, {"identity", true, false, 7, 19, "unknown", 0},
		{"reset", true, true, 19, 7, "unknown", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := counterDifference("socket", tc.available, tc.same, tc.before, tc.after)
			if got.Status != tc.status || got.Value != tc.value {
				t.Fatal(got)
			}
		})
	}
}

func TestReceiverTelemetryMeasurementWindow(t *testing.T) {
	store, _ := newReceiverStore(1024, 2, time.Minute)
	calls := 0
	store.sample = func() SocketCounters {
		calls++
		return SocketCounters{SocketStatus: "known", SocketInode: 42, SocketDrops: uint64(calls * 10), NamespaceStatus: "known", NamespaceInode: 99, UdpRcvbufErrors: uint64(calls * 11)}
	}
	store.settings = ReceiverTelemetry{RequestedReadBuffer: 32768, ReadDelay: 2 * time.Millisecond}
	r := Registration{RunID: 7, WarmupID: 7 ^ 0xffffffff, Expected: 4}
	ready, _ := store.register(r)
	store.observe(payload(r.WarmupID, 0))
	if calls != 0 {
		t.Fatal("registration sampled before warmup ended")
	}
	if _, err := store.start(r.RunID, "wrong-instance"); err == nil {
		t.Fatal("wrong instance accepted")
	}
	started, err := store.start(r.RunID, ready.InstanceID)
	if err != nil {
		t.Fatal(err)
	}
	repeated, _ := store.start(r.RunID, ready.InstanceID)
	if calls != 1 || !reflect.DeepEqual(started, repeated) {
		t.Fatal("start not idempotent")
	}
	frozen, err := store.freeze(r.RunID, ready.InstanceID)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 || frozen.Telemetry.SocketDrops.Value != 10 || frozen.Telemetry.UdpRcvbufErrors.Value != 11 {
		t.Fatal(frozen.Telemetry)
	}
	if started.Telemetry.After != nil {
		t.Fatal("start response mutated")
	}
	again, _ := store.freeze(r.RunID, ready.InstanceID)
	if calls != 2 || !reflect.DeepEqual(frozen, again) {
		t.Fatal("freeze not idempotent")
	}
	if _, err := store.start(r.RunID, ready.InstanceID); err == nil {
		t.Fatal("frozen run restarted")
	}
	r.RunID = 8
	r.WarmupID = 8 ^ 0xffffffff
	_, _ = store.register(r)
	noStart, _ := store.freeze(r.RunID, ready.InstanceID)
	if noStart.Telemetry.SocketDrops.Status != "unknown" {
		t.Fatal("missing baseline treated as zero")
	}
}

func TestUnknownCountersRemainUnknownOverControlAPI(t *testing.T) {
	store, _ := newReceiverStore(1024, 2, time.Minute)
	store.sample = func() SocketCounters {
		return SocketCounters{SocketStatus: "unknown", SocketError: "proc unavailable", NamespaceStatus: "unknown"}
	}
	server := httptest.NewServer(store.handler())
	defer server.Close()
	r := Registration{RunID: 9, WarmupID: 9 ^ 0xffffffff, Expected: 4}
	var ready, started, snapshot ReceiverSnapshot
	ctx := context.Background()
	if err := receiverRequest(ctx, server.URL, "/runs", r, &ready); err != nil {
		t.Fatal(err)
	}
	if err := receiverRequest(ctx, server.URL, "/runs/9/start?instance="+ready.InstanceID, nil, &started); err != nil {
		t.Fatal(err)
	}
	if started.Telemetry.Before.SocketStatus != "unknown" {
		t.Fatal("unknown sample lost")
	}
	if err := receiverRequest(ctx, server.URL, "/runs/9/snapshot?instance="+ready.InstanceID, nil, &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Telemetry.SocketDrops.Status != "unknown" || snapshot.Telemetry.UdpRcvbufErrors.Status != "unknown" {
		t.Fatal(snapshot.Telemetry)
	}
	if err := receiverRequest(ctx, server.URL, "/runs/9/start?instance="+ready.InstanceID, nil, &started); err == nil {
		t.Fatal("frozen measurement reopened")
	}
}
