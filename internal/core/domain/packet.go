package domain

import "time"

// DefaultArenaDetachRatio is the retention amplification threshold above which
// rebatched slices backed by large shared arenas (e.g. Phase 3 v2 packed batch
// buffers) are copy-detached into a compact buffer (Plan Rv2 P5-04).
const DefaultArenaDetachRatio = 4

// PayloadArena tracks the backing byte capacity of a shared payload buffer
// referenced by one or more Packet.Data subslices. Sharing a single pointer per
// decoded v2 PackedPacketBatch avoids per-packet allocations while enabling
// accurate deduplicated retention accounting and copy-detach.
type PayloadArena struct {
	Size int
}

type Packet struct {
	Timestamp      time.Time
	CapturedLength uint32
	OriginalLength uint32
	LinkType       uint32
	SequenceNumber uint64
	Data           []byte
	Arena          *PayloadArena
}

type PacketBatch struct {
	SessionID     string
	NodeName      string
	InterfaceName string
	Source        CaptureSource
	Packets       []Packet
}

// CapturedBatch is owned by the capture pipeline. Packets and their payloads
// must not be mutated after the batch is published to a consumer.
type CapturedBatch struct {
	Packets       []Packet
	CapturedBytes int
	StartedAt     time.Time
	BuildDuration time.Duration
	FlushReason   string
}

func (b PacketBatch) Clone() PacketBatch {
	out := b
	out.Packets = make([]Packet, len(b.Packets))
	for i, packet := range b.Packets {
		out.Packets[i] = packet
		out.Packets[i].Data = append([]byte(nil), packet.Data...)
		out.Packets[i].Arena = nil
	}
	return out
}

// RetainedBackingBytes returns the live referenced payload bytes and the
// deduplicated backing capacity retained by batch. When every packet shares the
// same PayloadArena (the common single-batch v2 case), zero heap allocations
// occur.
func RetainedBackingBytes(batch PacketBatch) (liveBytes int, retainedBytes int) {
	var firstArena *PayloadArena
	var seen map[*PayloadArena]struct{}
	for _, packet := range batch.Packets {
		liveBytes += len(packet.Data)
		if packet.Arena == nil {
			c := cap(packet.Data)
			if c < len(packet.Data) {
				c = len(packet.Data)
			}
			retainedBytes += c
			continue
		}
		if firstArena == nil {
			firstArena = packet.Arena
			retainedBytes += packet.Arena.Size
			continue
		}
		if packet.Arena == firstArena {
			continue
		}
		if seen == nil {
			seen = map[*PayloadArena]struct{}{firstArena: {}}
		}
		if _, exists := seen[packet.Arena]; exists {
			continue
		}
		seen[packet.Arena] = struct{}{}
		retainedBytes += packet.Arena.Size
	}
	return liveBytes, retainedBytes
}

// DetachIfAmplified copies packet payloads in batch into a single compact
// contiguous buffer when retained backing bytes exceed liveBytes * maxRatio,
// releasing large pinned Phase 3 v2 arenas for garbage collection.
func DetachIfAmplified(batch *PacketBatch, maxRatio int) (detached bool, retainedBytes int) {
	if batch == nil || len(batch.Packets) == 0 {
		return false, 0
	}
	liveBytes, retained := RetainedBackingBytes(*batch)
	if maxRatio < 1 || liveBytes == 0 || retained <= liveBytes*maxRatio {
		return false, retained
	}
	compact := make([]byte, liveBytes)
	compactArena := &PayloadArena{Size: cap(compact)}
	offset := 0
	for i := range batch.Packets {
		data := batch.Packets[i].Data
		if len(data) == 0 {
			batch.Packets[i].Arena = nil
			continue
		}
		n := copy(compact[offset:], data)
		batch.Packets[i].Data = compact[offset : offset+n : offset+n]
		batch.Packets[i].Arena = compactArena
		offset += n
	}
	return true, compactArena.Size
}
