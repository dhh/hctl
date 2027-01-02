package server

import (
	"testing"
	"time"

	"github.com/dhh/hctl/internal/nest"
)

func TestNestEventGate(t *testing.T) {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	g := nestEventGate{seen: map[string]time.Time{}}
	ev := nest.Event{EventID: "1", ThreadID: "t", DeviceID: "d", Kind: "chime", Timestamp: "2027-01-02T11:59:58.123Z"}
	if fresh, live := g.admit(ev, now); !fresh || !live {
		t.Errorf("first press: fresh=%v live=%v", fresh, live)
	}
	ev.EventID = "2"
	if fresh, _ := g.admit(ev, now); fresh {
		t.Error("an update of the same thread must not ring again")
	}
	ev.Kind = "person"
	if fresh, _ := g.admit(ev, now); !fresh {
		t.Error("another kind in the same thread is a separate event")
	}
	old := nest.Event{EventID: "3", DeviceID: "d", Kind: "chime", Timestamp: "2027-01-02T08:00:00Z"}
	if fresh, live := g.admit(old, now); !fresh || live {
		t.Errorf("backlog: fresh=%v live=%v", fresh, live)
	}
}
