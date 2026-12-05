package benchmark

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestB1ReleasesLongDelayBeforeDrainWithoutInventingLoss(t *testing.T) {
	fake := &benchmarkTestServer{}
	result := runTestCase(t, fake, nil, func(c *RunConfig) {
		c.SubscriberReadDelay = time.Minute
		c.SlowSubscriber = 1
		c.IndependentSubscribers = true
		c.RequireIsolatedServer = true
	})
	if result.Validity != "complete" || result.Verdict != "PASS" {
		t.Fatal(result.Validity, result.FailureReason)
	}
	for index, subscriber := range result.Subscribers {
		if subscriber.Received != 50 || subscriber.Status != "eof" || subscriber.EarlyEOF || subscriber.Evidence.ReceiverOnly.Count != 0 {
			t.Fatal(subscriber)
		}
		if index == 0 && (subscriber.DelayedReads != 0 || subscriber.ReadDelay != 0) {
			t.Fatal("fast reader was paced")
		}
		if index == 1 && (subscriber.DelayedReads == 0 || subscriber.ReadDelay != time.Minute) {
			t.Fatal("slow reader was not paced")
		}
	}
	started, err := time.Parse(time.RFC3339Nano, result.SubscriberPacingStartedAt)
	if err != nil {
		t.Fatal(err)
	}
	released, err := time.Parse(time.RFC3339Nano, result.SubscriberPacingReleasedAt)
	if err != nil {
		t.Fatal(err)
	}
	if started.After(result.StartedAt) || released.Before(result.FinishedAt) || released.After(result.ReceiverSnapshot.FrozenAt) {
		t.Fatal("invalid pacing window", started, released)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.peers) != 2 || fake.peers[0] == fake.peers[1] {
		t.Fatal("subscriber transports are not independent", fake.peers)
	}
}

func TestSubscriberDelayInterruptsOnCancellationAndDrain(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		drain := make(chan struct{})
		if cancelled {
			cancel()
		} else {
			close(drain)
		}
		if got := waitSubscriberRead(ctx, time.Hour, drain); got == cancelled {
			t.Fatal("incorrect wait result", cancelled, got)
		}
		cancel()
	}
}

func TestB1IsolationRejectsAnotherActiveSession(t *testing.T) {
	fake := &benchmarkTestServer{otherActive: true}
	result := runTestCase(t, fake, nil, func(c *RunConfig) { c.RequireIsolatedServer = true })
	if result.Validity != "unknown" || result.Metrics.PacketsSent != 0 || !strings.Contains(result.FailureReason, "another active session") {
		t.Fatal(result)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.created {
		t.Fatal("created capture despite failed isolation preflight")
	}
}

func TestB1IsolationDetectsSessionAppearingDuringTraffic(t *testing.T) {
	fake := &benchmarkTestServer{}
	generate := func(ctx context.Context, address string, id uint32, size, rate int, duration time.Duration) (GenerateResult, error) {
		result, err := Generate(ctx, address, id, size, rate, duration)
		fake.mu.Lock()
		fake.otherActive = true
		fake.mu.Unlock()
		return result, err
	}
	result := runTestCase(t, fake, generate, func(c *RunConfig) { c.RequireIsolatedServer = true })
	if result.Validity != "partial" || result.Metrics.PacketsSent != 50 || !strings.Contains(result.FailureReason, "another active session") {
		t.Fatal(result)
	}
}

func TestB1Validation(t *testing.T) {
	valid := RunConfig{Server: "server:1", Receiver: "receiver:2", TargetNamespace: "ns", TargetKind: "deployment", TargetName: "receiver",
		PacketSize: 512, PacketRate: 1000, Duration: time.Second, Subscribers: 2, Snaplen: 65535, IndependentSubscribers: true, SlowSubscriber: 1, SubscriberReadDelay: time.Second}
	if err := valid.validate(); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*RunConfig){
		func(c *RunConfig) { c.SubscriberReadDelay = -1 }, func(c *RunConfig) { c.SubscriberReadDelay = 2 * time.Minute },
		func(c *RunConfig) { c.SlowSubscriber = 2 }, func(c *RunConfig) { c.SlowSubscriber = -1 }, func(c *RunConfig) { c.Subscribers = 1 },
		func(c *RunConfig) { c.IndependentSubscribers = false }, func(c *RunConfig) { c.CaptureDisabled = true },
	} {
		c := valid
		edit(&c)
		if err := c.validate(); err == nil {
			t.Fatal("invalid B1 config accepted", c)
		}
	}
}

func TestB1ComparisonRejectsDifferentFaultSettings(t *testing.T) {
	base := Result{Config: ResultConfig{IndependentSubscribers: true, RequireIsolatedServer: true, Subscribers: 2}}
	for _, edit := range []func(*ResultConfig){
		func(c *ResultConfig) { c.SubscriberReadDelay = time.Second },
		func(c *ResultConfig) { c.IndependentSubscribers = false },
		func(c *ResultConfig) { c.RequireIsolatedServer = false },
	} {
		candidate := base
		edit(&candidate.Config)
		if err := ValidateComparable(base, candidate); err == nil {
			t.Fatal("different fault settings compared as performance results")
		}
	}
}
