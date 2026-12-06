package grpcserver

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

// B3 (Rv3-10, Rv3-12): 10,000-iteration handshake & visibility race under -race.
// Guarantees PREPARED connections NEVER leak into ConnectedNodes() / CaptureReadyNodes()
// before promotePrepared runs (which happens strictly after DataAccepted(1) is sent).
func TestPhase4B_B3_HandshakeVisibility10kIterationsRace(t *testing.T) {
	const iterations = 10000
	reg := NewAgentRegistry()
	reg.SetTicketTTL(5 * time.Second)
	reg.SetMaxPreparedConns(256)

	var onConnectCalls atomic.Int64
	reg.OnConnect(func(node string) {
		onConnectCalls.Add(1)
		_ = reg.Send(context.Background(), node, ports.AgentCommand{Kind: "start", SessionID: "s", SourceID: "a", CaptureGeneration: 1})
	})

	for i := 0; i < iterations; i++ {
		node := fmt.Sprintf("node-%d", i%8)
		_, cancelCtrl := context.WithCancel(context.Background())
		conn, grant, err := reg.prepareSplitConnection(
			node,
			map[string]string{"A": "eth0"},
			0,
			grpcapi.ProtocolV2,
			grpcapi.DefaultTransportLimits(),
			grpcapi.Phase4AFeatures(),
			256,
			cancelCtrl,
			nil,
		)
		if err != nil {
			t.Fatalf("iter %d prepare failed: %v", i, err)
		}

		// While PREPARED, this connection must NOT be visible as the active node owner.
		reg.mu.RLock()
		if cur := reg.agents[node]; cur == conn {
			reg.mu.RUnlock()
			t.Fatalf("iter %d: PREPARED connection leaked into r.agents!", i)
		}
		reg.mu.RUnlock()

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = reg.ConnectedNodes()
			_ = reg.CaptureReadyNodes()
			_ = reg.ConnectedAgents()
		}()
		go func() {
			defer wg.Done()
			_, cancelData := context.WithCancel(context.Background())
			attached, dataGen, wasInitial, _, aErr := reg.attachDataStream(&capmeshv1.AttachData{
				Ticket:            grant.Ticket,
				AudienceBootId:    grant.AudienceBootID,
				AttachmentId:      grant.AttachmentID,
				ControlGeneration: conn.controlGen,
				DataGeneration:    1,
				NodeName:          node,
			}, cancelData)
			if aErr != nil || attached != conn || dataGen != 1 || !wasInitial {
				t.Errorf("iter %d attach failed: err=%v gen=%d init=%v", i, aErr, dataGen, wasInitial)
				return
			}
			// Still NOT in r.agents until promotePrepared (after DataAccepted is sent).
			reg.mu.RLock()
			leaked := reg.agents[node] == conn
			reg.mu.RUnlock()
			if leaked {
				t.Errorf("iter %d: connection appeared in r.agents before promotePrepared!", i)
				return
			}
			if !reg.promotePrepared(conn) {
				t.Errorf("iter %d: promotePrepared returned false", i)
			}
		}()
		wg.Wait()
		reg.unregister(node, conn)
		cancelCtrl()
	}

	if got := reg.PreparedCount(); got != 0 {
		t.Fatalf("prepared count leaked: %d", got)
	}
	if got := len(reg.ConnectedNodes()); got != 0 {
		t.Fatalf("connected nodes leaked: %d", got)
	}
}
