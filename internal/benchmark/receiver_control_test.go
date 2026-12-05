package benchmark

import (
	"context"
	"net"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"
)

func payload(id, sequence uint32) []byte {
	data := make([]byte, HeaderSize)
	encodeHeader(data, id, sequence, time.Now())
	return data
}

func TestReceiverRegistrationFreezeAndEvidence(t *testing.T) {
	store, err := newReceiverStore(1024, 2, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	r := Registration{RunID: 42, WarmupID: 42 ^ 0xffffffff, Expected: 4}
	ready, err := store.register(r)
	if err != nil {
		t.Fatal(err)
	}
	again, err := store.register(r)
	if err != nil || !reflect.DeepEqual(ready, again) || store.used != 16 {
		t.Fatal(again, err, store.used)
	}
	wrong := r
	wrong.Expected = 5
	if _, err := store.register(wrong); err == nil {
		t.Fatal("conflicting registration accepted")
	}
	if _, err := store.register(Registration{RunID: r.WarmupID, WarmupID: r.RunID, Expected: 4}); err == nil {
		t.Fatal("warmup collision accepted")
	}
	for _, seq := range []uint32{0, 1, 1, 4} {
		store.observe(payload(r.RunID, seq))
	}
	store.observe(payload(r.WarmupID, 0))
	store.observe([]byte("malformed"))
	store.observe(payload(88, 0))
	if _, err := store.freeze(r.RunID, "old-instance"); err == nil {
		t.Fatal("old instance accepted")
	}
	snapshot, err := store.freeze(r.RunID, ready.InstanceID)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateSnapshot(snapshot, r, ready.InstanceID); err != nil {
		t.Fatal(err)
	}
	if snapshot.Received != 2 || snapshot.Duplicates != 1 || snapshot.OutOfRange != 1 || snapshot.WarmupPackets != 1 || snapshot.Diagnostics.Malformed != 1 || snapshot.Diagnostics.UnknownRun != 1 {
		t.Fatalf("%+v", snapshot)
	}
	store.observe(payload(r.RunID, 2))
	frozen, _ := store.freeze(r.RunID, ready.InstanceID)
	if !reflect.DeepEqual(frozen, snapshot) {
		t.Fatal("snapshot changed after freeze")
	}
	subscriber := NewSequenceAnalyzer(r.RunID, 4)
	for _, seq := range []uint32{0, 2, 2, 4} {
		subscriber.Observe(payload(r.RunID, seq), time.Time{})
	}
	e := compareSequences(4, snapshot.Seen, subscriber.seen)
	for i, cell := range []SequenceCell{e.Both, e.ReceiverOnly, e.SubscriberOnly, e.Neither} {
		if cell.Count != 1 || len(cell.Examples) != 1 || cell.Examples[0] != uint32(i) {
			t.Fatal(e)
		}
	}
}

func TestReceiverBudgetsAndExpiry(t *testing.T) {
	store, _ := newReceiverStore(16, 1, time.Minute)
	r := Registration{RunID: 1, WarmupID: 1 ^ 0xffffffff, Expected: 64}
	if _, err := store.register(r); err != nil {
		t.Fatal(err)
	}
	if _, err := store.register(Registration{RunID: 2, WarmupID: 2 ^ 0xffffffff, Expected: 64}); err == nil {
		t.Fatal("budget exceeded")
	}
	store.mu.Lock()
	store.expire(time.Now().Add(2 * time.Minute))
	store.mu.Unlock()
	if store.used != 0 {
		t.Fatal(store.used)
	}
	if _, err := store.freeze(r.RunID, store.instance); err == nil {
		t.Fatal("expired run found")
	}
	r.Expected = maxRunPackets + 1
	if _, err := store.register(r); err == nil {
		t.Fatal("packet cap ignored")
	}
	r.Expected = 65
	if _, err := store.register(r); err == nil {
		t.Fatal("snapshot memory not reserved")
	}
}

func TestReceiverConcurrentObserveSnapshot(t *testing.T) {
	store, _ := newReceiverStore(1024, 2, time.Minute)
	r := Registration{RunID: 3, WarmupID: 3 ^ 0xffffffff, Expected: 64}
	ready, _ := store.register(r)
	var workers sync.WaitGroup
	for i := 0; i < 4; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for n := uint32(0); n < 64; n++ {
				store.observe(payload(r.RunID, n))
			}
		}()
	}
	_, _ = store.freeze(r.RunID, ready.InstanceID)
	workers.Wait()
	snapshot, _ := store.freeze(r.RunID, ready.InstanceID)
	if err := validateSnapshot(snapshot, r, ready.InstanceID); err != nil {
		t.Fatal(err)
	}
}

func startTestReceiver(t *testing.T) (string, string, context.CancelFunc) {
	t.Helper()
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	tcp, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		udp.Close()
		t.Fatal(err)
	}
	store, _ := newReceiverStore(32<<20, 8, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serveReceiver(ctx, udp, tcp, store) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("receiver shutdown timed out")
		}
	})
	return udp.LocalAddr().String(), "http://" + tcp.Addr().String(), cancel
}

func TestCaptureDisabledNeedsNoCapMeshConnection(t *testing.T) {
	udp, control, _ := startTestReceiver(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result, err := Run(ctx, RunConfig{Receiver: udp, ReceiverControl: control, Server: "unreachable.invalid:1", CaptureDisabled: true,
		PacketSize: 64, PacketRate: 1000, Duration: 30 * time.Millisecond, Warmup: 10 * time.Millisecond, Drain: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if result.Validity != "complete" || result.Verdict != "PASS" || result.ReceiverSnapshot.Received != 30 || len(result.Subscribers) != 0 || result.Metrics.PacketsCaptured != 0 {
		t.Fatal(result)
	}
}

func TestSnapshotIdentityAndMissingData(t *testing.T) {
	r := Registration{RunID: 1, WarmupID: 1 ^ 0xffffffff, Expected: 4}
	snapshot := ReceiverSnapshot{SchemaVersion: 1, InstanceID: "new", Registration: r, Frozen: true, Seen: []uint64{3}, Received: 2}
	if err := validateSnapshot(snapshot, r, "old"); err == nil {
		t.Fatal("restart accepted")
	}
	snapshot.Seen = nil
	if err := validateSnapshot(snapshot, r, "new"); err == nil {
		t.Fatal("missing set accepted")
	}
	snapshot.Seen = []uint64{16}
	snapshot.Received = 1
	if err := validateSnapshot(snapshot, r, "new"); err == nil {
		t.Fatal("out-of-range bit accepted")
	}
	store, _ := newReceiverStore(1024, 2, time.Minute)
	server := httptest.NewServer(store.handler())
	defer server.Close()
	if err := receiverRequest(context.Background(), server.URL, "/runs/1/snapshot?instance=old", nil, &snapshot); err == nil {
		t.Fatal("missing snapshot accepted")
	}
}

func TestCaptureControlCallTimesOut(t *testing.T) {
	udp, control, _ := startTestReceiver(t)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result, err := Run(ctx, RunConfig{Server: listener.Addr().String(), Insecure: true, Receiver: udp, ReceiverControl: control,
		RPCTimeout: 30 * time.Millisecond, TargetNamespace: "capmesh", TargetKind: "deployment", TargetName: "receiver",
		PacketSize: 64, PacketRate: 1000, Duration: time.Second, Subscribers: 1, Snaplen: 65535})
	if err == nil || result.SchemaVersion != 2 || result.Validity != "unknown" || ctx.Err() != nil {
		t.Fatal(result, err)
	}
}

func TestEvidenceEmptyFullAndSuccessfulSendRange(t *testing.T) {
	for _, tc := range []struct {
		name          string
		sent          uint64
		word          uint64
		both, neither uint64
	}{
		{"empty", 4, 0, 0, 4},
		{"full", 4, 15, 4, 0},
		{"partial-send-range", 2, 15, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := compareSequences(tc.sent, []uint64{tc.word}, []uint64{tc.word})
			if e.Both.Count != tc.both || e.Neither.Count != tc.neither || e.ReceiverOnly.Count != 0 || e.SubscriberOnly.Count != 0 {
				t.Fatal(e)
			}
		})
	}
}
