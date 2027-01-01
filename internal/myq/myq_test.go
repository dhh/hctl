package myq

import (
	"bytes"
	"testing"
)

func TestTLV8RoundTripAndFragmentation(t *testing.T) {
	big := bytes.Repeat([]byte{0x42}, 400)
	enc := encodeTLV(
		tlvItem{Tag: tlvState, Val: []byte{0x01}},
		tlvItem{Tag: tlvPublicKey, Val: big},
	)
	dec, err := decodeTLV(enc)
	if err != nil {
		t.Fatalf("decodeTLV: %v", err)
	}
	if len(dec[tlvState]) != 1 || dec[tlvState][0] != 0x01 {
		t.Fatalf("unexpected state: %v", dec[tlvState])
	}
	if !bytes.Equal(dec[tlvPublicKey], big) {
		t.Fatalf("fragmented public key mismatch: got %d bytes, want %d", len(dec[tlvPublicKey]), len(big))
	}
}

func TestShortUUIDAndResolveDoor(t *testing.T) {
	if got := shortUUID("0000000E-0000-1000-8000-0026BB765291"); got != "E" {
		t.Fatalf("shortUUID got %q, want E", got)
	}
	if got := doorStateString(1); got != "closed" {
		t.Fatalf("doorStateString(1) got %q, want closed", got)
	}
	doors := []Door{
		{AID: 2, Name: "Garage Door 1", Slug: "garage-door-1"},
		{AID: 3, Name: "Garage Door 2", Slug: "garage-door-2"},
	}
	if _, err := resolveDoor(doors, "garage-door"); err == nil {
		t.Fatalf("expected ambiguous door error")
	}
	d, err := resolveDoor(doors, "garage-door-2")
	if err != nil || d.AID != 3 {
		t.Fatalf("resolveDoor exact match failed: %+v, %v", d, err)
	}
}
