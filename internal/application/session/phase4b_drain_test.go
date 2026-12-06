package session

import (
	"testing"

	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

func TestC4_SplitDrainBothArrivalOrders(t *testing.T) {
	t.Run("stopped_before_barrier", func(t *testing.T) {
		d := newSessionDrain()
		d.addSource("n1", "src-1", 7, true)
		d.finalizeRegistration()

		// Wrong generation ignored.
		d.observeStatus(ports.CaptureStatusEvent{Node: "n1", SourceID: "src-1", State: "STOPPED", CaptureGeneration: 6})
		d.observeBarrier(ports.SourceBarrierEvent{Node: "n1", SourceID: "src-1", CaptureGeneration: 6})
		select {
		case <-d.done:
			t.Fatal("stale generation unexpectedly completed drain")
		default:
		}

		// STOPPED(data_drained=false) alone must keep waiting for SourceBarrier.
		d.observeStatus(ports.CaptureStatusEvent{Node: "n1", SourceID: "src-1", State: "STOPPED", CaptureGeneration: 7, DataDrained: false})
		select {
		case <-d.done:
			t.Fatal("split drain finished before SourceBarrier arrived")
		default:
		}

		d.observeBarrier(ports.SourceBarrierEvent{Node: "n1", SourceID: "src-1", CaptureGeneration: 7})
		select {
		case <-d.done:
		default:
			t.Fatal("split drain did not complete after STOPPED + SourceBarrier")
		}
	})

	t.Run("barrier_before_stopped", func(t *testing.T) {
		d := newSessionDrain()
		d.addSource("n1", "src-1", 9, true)
		d.finalizeRegistration()

		d.observeBarrier(ports.SourceBarrierEvent{Node: "n1", SourceID: "src-1", CaptureGeneration: 9, DroppedPackets: 5})
		select {
		case <-d.done:
			t.Fatal("split drain finished before STOPPED arrived")
		default:
		}

		d.observeStatus(ports.CaptureStatusEvent{Node: "n1", SourceID: "src-1", State: "STOPPED", CaptureGeneration: 9, DataDrained: false})
		select {
		case <-d.done:
		default:
			t.Fatal("split drain did not complete after SourceBarrier + STOPPED")
		}
		reason, _, _, _, _, _, _ := d.snapshot()
		if reason != "agent_drop" {
			t.Fatalf("reason = %q, want agent_drop", reason)
		}
	})

	t.Run("early_barrier_before_wildcard_summary", func(t *testing.T) {
		d := newSessionDrain()
		d.addWildcardNode("n1", true)
		d.finalizeRegistration()

		// Per-source barrier + STOPPED race ahead of session-level StoppedSources summary.
		d.observeBarrier(ports.SourceBarrierEvent{Node: "n1", SourceID: "s1", CaptureGeneration: 1})
		d.observeStatus(ports.CaptureStatusEvent{Node: "n1", SourceID: "s1", State: "STOPPED", CaptureGeneration: 1})
		d.observeStatus(ports.CaptureStatusEvent{
			Node:     "n1",
			SourceID: "",
			State:    "STOPPED",
			StoppedSources: []ports.StoppedSourceRef{
				{SourceID: "s1", CaptureGeneration: 1},
				{SourceID: "s2", CaptureGeneration: 2},
			},
		})
		select {
		case <-d.done:
			t.Fatal("drain completed before s2 finished")
		default:
		}
		d.observeStatus(ports.CaptureStatusEvent{Node: "n1", SourceID: "s2", State: "STOPPED", CaptureGeneration: 2, DataBarrierAborted: true})
		select {
		case <-d.done:
		default:
			t.Fatal("drain did not complete on s2 DataBarrierAborted")
		}
		_, _, _, _, _, aborted, _ := d.snapshot()
		if !aborted {
			t.Fatal("expected aborted=true")
		}
	})
}
