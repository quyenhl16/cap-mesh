package domain

import (
	"bytes"
	"testing"
)

func TestRetainedBackingBytesDeduplicatesSharedArena(t *testing.T) {
	arena1 := &PayloadArena{Size: 1024 * 1024}
	arena2 := &PayloadArena{Size: 256 * 1024}
	buf := make([]byte, 128)
	batch := PacketBatch{
		Packets: []Packet{
			{Data: buf[0:64:64], Arena: arena1},
			{Data: buf[64:128:128], Arena: arena1},
		},
	}
	live, retained := RetainedBackingBytes(batch)
	if live != 128 || retained != 1024*1024 {
		t.Fatalf("single shared arena: live=%d retained=%d, want 128 / %d", live, retained, 1024*1024)
	}

	batch.Packets = append(batch.Packets,
		Packet{Data: make([]byte, 32, 64)},
		Packet{Data: make([]byte, 16), Arena: arena2},
	)
	live, retained = RetainedBackingBytes(batch)
	if live != 176 || retained != 1024*1024+64+256*1024 {
		t.Fatalf("mixed arenas: live=%d retained=%d", live, retained)
	}
}

func TestDetachIfAmplifiedCopiesOnlyAboveRatio(t *testing.T) {
	full := make([]byte, 1024)
	for i := range full {
		full[i] = byte(i)
	}
	compactArena := &PayloadArena{Size: len(full)}
	okBatch := PacketBatch{
		Packets: []Packet{
			{Data: full[0:512:512], Arena: compactArena},
		},
	}
	detached, retained := DetachIfAmplified(&okBatch, DefaultArenaDetachRatio)
	if detached || retained != 1024 {
		t.Fatalf("2x ratio should not detach: detached=%v retained=%d", detached, retained)
	}

	hugeArena := &PayloadArena{Size: 1024 * 1024}
	ampBatch := PacketBatch{
		Packets: []Packet{
			{Data: full[10:74:74], Arena: hugeArena},
			{Data: nil, Arena: nil},
			{Data: full[100:132:132], Arena: hugeArena},
		},
	}
	detached, retained = DetachIfAmplified(&ampBatch, DefaultArenaDetachRatio)
	if !detached || retained != 96 {
		t.Fatalf("amplified batch should detach to 96 bytes: detached=%v retained=%d", detached, retained)
	}
	if ampBatch.Packets[0].Arena == hugeArena || ampBatch.Packets[2].Arena == hugeArena {
		t.Fatal("detached packet still references original huge arena")
	}
	if !bytes.Equal(ampBatch.Packets[0].Data, full[10:74]) || !bytes.Equal(ampBatch.Packets[2].Data, full[100:132]) {
		t.Fatal("detached packet payload mismatch")
	}
	if len(ampBatch.Packets[1].Data) != 0 || ampBatch.Packets[1].Arena != nil {
		t.Fatal("empty packet should stay empty without arena")
	}
}
