package server

import (
	"testing"

	"github.com/dhh/hctl/internal/zigbee"
)

func TestZigbeeStatePublishesOnlyChanges(t *testing.T) {
	events := NewEventHub("test", nil)
	hub := NewStateHub("", events)
	dim := 40
	on := zigbee.State{Slug: "desk", Online: true, State: "on", Brightness: &dim}
	for _, st := range []zigbee.State{on, on, {Slug: "desk"}, {Slug: "plug", Online: true, State: "off"}} {
		hub.applyZigbeeState(st)
	}
	var got []string
	for _, ev := range events.history {
		got = append(got, ev.Device+"="+ev.Value)
	}
	want := []string{"desk=40", "desk=offline", "plug=0"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Errorf("events = %v, want %v", got, want)
	}

	hub.forgetZigbeeExcept([]zigbee.Device{{Slug: "plug"}})
	if z := hub.Snapshot().Zigbee; len(z) != 1 || z["plug"].State != "off" {
		t.Errorf("after rename: %+v", z)
	}
}
