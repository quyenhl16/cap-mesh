package benchmark

import (
	"fmt"
	"math/bits"
	"time"
)

type SequenceCell struct {
	Count    uint64   `json:"count"`
	Examples []uint32 `json:"examples,omitempty"`
}

type Evidence struct {
	Validity       string       `json:"validity"`
	Both           SequenceCell `json:"both"`
	ReceiverOnly   SequenceCell `json:"receiverOnly"`
	SubscriberOnly SequenceCell `json:"subscriberOnly"`
	Neither        SequenceCell `json:"neither"`
}

type SubscriberResult struct {
	Index           int           `json:"index"`
	ReadDelay       time.Duration `json:"readDelay,omitempty"`
	DelayedReads    uint64        `json:"delayedReads,omitempty"`
	BatchesReceived uint64        `json:"batchesReceived,omitempty"`
	Status          string        `json:"status"`
	EndedAt         string        `json:"endedAt"`
	Error           string        `json:"error,omitempty"`
	EarlyEOF        bool          `json:"earlyEof,omitempty"`
	Seen            []uint64      `json:"seen"`
	Received        uint64        `json:"received"`
	Duplicates      uint64        `json:"duplicates"`
	Warmup          uint64        `json:"warmup"`
	UnknownRun      uint64        `json:"unknownRun"`
	Malformed       uint64        `json:"malformed"`
	OutOfRange      uint64        `json:"outOfRange"`
	PCAPNGFile      string        `json:"pcapngFile,omitempty"`
	PCAPNGBytes     int64         `json:"pcapngBytes,omitempty"`
	Evidence        *Evidence     `json:"evidence,omitempty"`
}

func validateSnapshot(snapshot ReceiverSnapshot, registration Registration, instance string) error {
	if registration.Expected < 1 || registration.Expected > maxRunPackets || registration.WarmupID != registration.RunID^0xffffffff || instance == "" {
		return fmt.Errorf("invalid receiver registration metadata")
	}
	if snapshot.SchemaVersion != 1 || !snapshot.Frozen || snapshot.InstanceID != instance || snapshot.Registration != registration {
		return fmt.Errorf("receiver snapshot version, identity or parameters mismatch")
	}
	if len(snapshot.Seen) != int((registration.Expected+63)/64) {
		return fmt.Errorf("receiver bitset length mismatch")
	}
	var received uint64
	for _, word := range snapshot.Seen {
		received += uint64(bits.OnesCount64(word))
	}
	if received != snapshot.Received {
		return fmt.Errorf("receiver bitset count mismatch")
	}
	if tail := registration.Expected % 64; tail != 0 && snapshot.Seen[len(snapshot.Seen)-1]>>tail != 0 {
		return fmt.Errorf("receiver bitset has out-of-range bits")
	}
	return nil
}

func compareSequences(sent uint64, receiver, subscriber []uint64) Evidence {
	result := Evidence{Validity: "complete"}
	for sequence := uint64(0); sequence < sent; sequence++ {
		mask := uint64(1) << (sequence % 64)
		r := receiver[sequence/64]&mask != 0
		c := subscriber[sequence/64]&mask != 0
		var cell *SequenceCell
		switch {
		case r && c:
			cell = &result.Both
		case r:
			cell = &result.ReceiverOnly
		case c:
			cell = &result.SubscriberOnly
		default:
			cell = &result.Neither
		}
		cell.Count++
		if len(cell.Examples) < 5 {
			cell.Examples = append(cell.Examples, uint32(sequence))
		}
	}
	return result
}
