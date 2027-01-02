package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dhh/hctl/internal/nest"
	"github.com/dhh/hctl/internal/output"
	"github.com/dhh/hctl/internal/ring"
)

// AlertAction maps a Ring doorbell/camera device slug (or substring) to an interactive popup button action.
type AlertAction struct {
	Match string   `json:"match"` // device slug or substring (case-insensitive)
	Label string   `json:"label"`
	Args  []string `json:"args"`
}

type HouseEvent struct {
	ID          string   `json:"id"`
	House       string   `json:"house"`
	Source      string   `json:"source"` // "ring", "nest", "lutron", "state", etc.
	Kind        string   `json:"kind"`   // "ding", "person", "output", "updated", etc.
	Device      string   `json:"device"`
	Name        string   `json:"name,omitempty"`
	Message     string   `json:"message,omitempty"`
	Value       string   `json:"value,omitempty"`
	ActionLabel string   `json:"action_label,omitempty"`
	ActionArgs  []string `json:"action_args,omitempty"`
	SnapshotID  string   `json:"snapshot_id,omitempty"`
	Test        bool     `json:"test,omitempty"`
	Timestamp   string   `json:"ts"`
}

type EventHub struct {
	house    string
	actions  []AlertAction
	timeline *Timeline
	onSnap   func(source, slug string, jpg []byte)
	mu       sync.RWMutex
	subs     map[chan HouseEvent]struct{}
	snaps    map[string][]byte
	order    []string
	history  []HouseEvent
}

func NewEventHub(house string, actions []AlertAction) *EventHub {
	return &EventHub{
		house:   house,
		actions: actions,
		subs:    make(map[chan HouseEvent]struct{}),
		snaps:   make(map[string][]byte),
	}
}

func (h *EventHub) Subscribe() (chan HouseEvent, func()) {
	ch := make(chan HouseEvent, 16)
	h.mu.Lock()
	h.subs[ch] = struct{}{}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		delete(h.subs, ch)
		h.mu.Unlock()
	}
}

func (h *EventHub) StoreSnapshot(id string, jpg []byte) {
	if id == "" || len(jpg) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.snaps[id] = jpg
	h.order = append(h.order, id)
	for len(h.order) > 20 {
		old := h.order[0]
		h.order = h.order[1:]
		delete(h.snaps, old)
	}
}

func (h *EventHub) GetSnapshot(id string) ([]byte, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	b, ok := h.snaps[id]
	return b, ok
}

func (h *EventHub) Publish(ev HouseEvent) {
	if ev.House == "" {
		ev.House = h.house
	}
	if ev.Timestamp == "" {
		ev.Timestamp = time.Now().UTC().Format(time.RFC3339)
	}
	h.mu.Lock()
	h.history = append(h.history, ev)
	if len(h.history) > 10 {
		h.history = h.history[len(h.history)-10:]
	}
	for ch := range h.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	h.mu.Unlock()
}

// EventsAfter returns buffered events published strictly after lastID (for SSE Last-Event-ID replay).
func (h *EventHub) EventsAfter(lastID string) []HouseEvent {
	if lastID == "" {
		return nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for i := len(h.history) - 1; i >= 0; i-- {
		if h.history[i].ID == lastID {
			if i+1 >= len(h.history) {
				return nil
			}
			out := make([]HouseEvent, len(h.history)-i-1)
			copy(out, h.history[i+1:])
			return out
		}
	}
	return nil
}

func (h *EventHub) resolveAlertAction(deviceSlug, deviceName, intercomSlug string) (string, []string) {
	lowSlug := strings.ToLower(deviceSlug)
	lowName := strings.ToLower(deviceName)
	for _, a := range h.actions {
		m := strings.ToLower(strings.TrimSpace(a.Match))
		if m == "" || len(a.Args) == 0 {
			continue
		}
		if lowSlug == m || strings.Contains(lowSlug, m) || strings.Contains(lowName, m) {
			if ValidateExecArgs(a.Args, false) == nil {
				label := a.Label
				if label == "" {
					label = "Open " + deviceName
				}
				return label, a.Args
			}
		}
	}
	// Fallback only for native Ring Intercom devices (not RACP access controllers that require Amazon Key).
	if intercomSlug != "" {
		return "Open " + deviceName, []string{"ring", "open", intercomSlug}
	}
	return "", nil
}

// StartRingWatcher polls Ring active dings and publishes doorbell alerts immediately,
// then streams a follow-up update with the same event ID once the live snapshot arrives.
func (h *EventHub) StartRingWatcher(ctx context.Context) {
	if !ring.IsConfigured() {
		return
	}
	go func() {
		seen := make(map[string]time.Time)
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()
		var lastErrLog time.Time
		inError := false
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			dings, err := ring.ActiveDings(ctx)
			if err != nil {
				if !inError || time.Since(lastErrLog) >= 5*time.Minute {
					fmt.Fprintf(os.Stderr, "ring watcher poll error: %v\n", err)
					lastErrLog = time.Now()
					inError = true
				}
				continue
			}
			if inError {
				fmt.Fprintln(os.Stderr, "ring watcher recovered")
				inError = false
			}
			now := time.Now()
			for k, t := range seen {
				if now.Sub(t) > 10*time.Minute {
					delete(seen, k)
				}
			}
			for _, d := range dings {
				if d.Kind != "ding" {
					continue
				}
				if _, dup := seen[d.ID]; dup {
					continue
				}
				seen[d.ID] = now
				intercomSlug := ""
				if cache, err := ring.LoadCache(); err == nil {
					base := output.Slug(d.DeviceName)
					for _, dev := range cache.Devices {
						if dev.Category == "intercom" && output.Slug(dev.Name) == base {
							intercomSlug = dev.Slug
							break
						}
					}
				}
				actionLabel, actionArgs := h.resolveAlertAction(d.DeviceSlug, d.DeviceName, intercomSlug)
				ev := HouseEvent{
					ID:          d.ID,
					House:       h.house,
					Source:      "ring",
					Kind:        d.Kind,
					Device:      d.DeviceSlug,
					Name:        d.DeviceName,
					Message:     fmt.Sprintf("Someone rang %s", d.DeviceName),
					ActionLabel: actionLabel,
					ActionArgs:  actionArgs,
					Timestamp:   d.Timestamp,
				}
				// Publish immediately so notifications appear without waiting up to 10s for Ring snapshot.
				h.Publish(ev)
				if h.timeline != nil {
					h.timeline.Record(ev, nil)
				}

				// Fetch live snapshot asynchronously and publish an update for the same event ID.
				go func(baseEv HouseEvent, doorbotID int64) {
					sctx, cancel := context.WithTimeout(ctx, 15*time.Second)
					defer cancel()
					if _, jpg, err := ring.FetchSnapshotBytes(sctx, strconv.FormatInt(doorbotID, 10)); err == nil && len(jpg) > 0 {
						snapID := "ring-" + baseEv.ID
						h.StoreSnapshot(snapID, jpg)
						if h.timeline != nil {
							h.timeline.Record(baseEv, jpg)
						}
						baseEv.SnapshotID = snapID
						h.Publish(baseEv)
					}
				}(ev, d.DoorbotID)
			}
		}
	}()
}

// maxNestAlertAge keeps a backlog (e.g. after the hub slept) from ringing as if it were live.
const maxNestAlertAge = 2 * time.Minute

// nestEventGate drops repeated updates of one Nest event and tells live events from backlog.
type nestEventGate struct{ seen map[string]time.Time }

func (g *nestEventGate) admit(ev nest.Event, now time.Time) (fresh, live bool) {
	for k, t := range g.seen {
		if now.Sub(t) > 30*time.Minute {
			delete(g.seen, k)
		}
	}
	id := ev.ThreadID
	if id == "" {
		id = ev.ImageID
	}
	if id == "" {
		id = ev.EventID
	}
	key := ev.DeviceID + "|" + ev.Kind + "|" + id
	if _, dup := g.seen[key]; dup {
		return false, false
	}
	g.seen[key] = now
	ts, err := time.Parse(time.RFC3339, ev.Timestamp)
	return true, err != nil || now.Sub(ts) <= maxNestAlertAge
}

// nestEventPicture returns the event image. Newer doorbells, and all devices migrated to the
// Google Home app, have none, so a doorbell press falls back to a frame from the live stream.
func nestEventPicture(ctx context.Context, ev nest.Event) ([]byte, error) {
	err := errors.New("event has no image")
	if ev.ImageID != "" {
		ictx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		var jpg []byte
		if jpg, err = nest.FetchEventImage(ictx, ev.DeviceID, ev.ImageID); err == nil && len(jpg) > 0 {
			return jpg, nil
		}
	}
	if ev.Kind != "chime" {
		return nil, err
	}
	_, jpg, err := nest.CaptureLiveSnapshot(ctx, ev.DeviceSlug)
	return jpg, err
}

// StartNestWatcher pulls Google Nest Pub/Sub camera/doorbell events and publishes them
// (along with fetched event snapshots) onto the EventHub SSE stream.
func (h *EventHub) StartNestWatcher(ctx context.Context) {
	if !nest.IsConfigured() {
		return
	}
	cfg, err := nest.LoadConfig()
	if err != nil || strings.TrimSpace(cfg.PubSubSubscription) == "" {
		return
	}
	go func() {
		gate := nestEventGate{seen: map[string]time.Time{}}
		var lastErrLog time.Time
		inError := false
		for {
			if ctx.Err() != nil {
				return
			}
			events, err := nest.PullEvents(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				if !inError || time.Since(lastErrLog) >= 5*time.Minute {
					fmt.Fprintf(os.Stderr, "nest watcher poll error: %v\n", err)
					lastErrLog = time.Now()
					inError = true
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(10 * time.Second):
				}
				continue
			}
			if inError {
				fmt.Fprintln(os.Stderr, "nest watcher recovered")
				inError = false
			}
			for _, nev := range events {
				// Record chime, person, and motion into local timeline; only push live alert banners for chime/person.
				isAlert := nev.Kind == "chime" || nev.Kind == "person"
				if !isAlert && nev.Kind != "motion" {
					continue
				}
				fresh, live := gate.admit(nev, time.Now())
				if !fresh {
					continue
				}
				isAlert = isAlert && live
				msg := fmt.Sprintf("Motion at %s", nev.DeviceName)
				if nev.Kind == "person" {
					msg = fmt.Sprintf("Person spotted at %s", nev.DeviceName)
				} else if nev.Kind == "chime" {
					msg = fmt.Sprintf("Someone rang %s", nev.DeviceName)
				}
				actionLabel, actionArgs := "", []string(nil)
				if isAlert {
					actionLabel, actionArgs = h.resolveAlertAction(nev.DeviceSlug, nev.DeviceName, "")
				}
				ev := HouseEvent{
					ID:          "nest-" + nev.EventID,
					House:       h.house,
					Source:      "nest",
					Kind:        nev.Kind,
					Device:      nev.DeviceSlug,
					Name:        nev.DeviceName,
					Message:     msg,
					ActionLabel: actionLabel,
					ActionArgs:  actionArgs,
					Timestamp:   nev.Timestamp,
				}
				if h.timeline != nil {
					h.timeline.Record(ev, nil)
				}
				if isAlert {
					h.Publish(ev)
				}

				if live && (nev.ImageID != "" || nev.Kind == "chime") {
					go func(baseEv HouseEvent, nev nest.Event, publishAlert bool) {
						if jpg, err := nestEventPicture(ctx, nev); err == nil && len(jpg) > 0 {
							snapID := baseEv.ID
							h.StoreSnapshot(snapID, jpg)
							if h.timeline != nil {
								h.timeline.Record(baseEv, jpg)
							}
							if h.onSnap != nil {
								h.onSnap("nest", baseEv.Device, jpg)
							}
							if publishAlert {
								baseEv.SnapshotID = snapID
								h.Publish(baseEv)
							}
						}
					}(ev, nev, isAlert)
				}
			}
		}
	}()
}

// TriggerTestDoorbell fetches a live Ring snapshot (if configured) and broadcasts a non-destructive test alert.
func (h *EventHub) TriggerTestDoorbell(ctx context.Context, deviceQuery string, includeAction bool) HouseEvent {
	ev := HouseEvent{
		ID:        fmt.Sprintf("test-%d", time.Now().Unix()),
		House:     h.house,
		Source:    "ring",
		Kind:      "ding",
		Device:    "doorbell",
		Name:      "Doorbell",
		Message:   "Test doorbell ring (live snapshot)",
		Test:      true,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}
	if ring.IsConfigured() {
		q := deviceQuery
		if q == "" {
			if cache, err := ring.LoadCache(); err == nil {
				for _, d := range cache.Devices {
					if d.Category == "doorbell" {
						q = d.Slug
						break
					}
				}
			}
		}
		if q != "" {
			if dev, jpg, err := ring.FetchSnapshotBytes(ctx, q); err == nil && len(jpg) > 0 {
				ev.Device = dev.Slug
				ev.Name = dev.Name
				ev.SnapshotID = ev.ID
				h.StoreSnapshot(ev.SnapshotID, jpg)
				if includeAction {
					ev.ActionLabel, ev.ActionArgs = h.resolveAlertAction(dev.Slug, dev.Name, "")
				}
			}
		}
	}
	h.Publish(ev)
	return ev
}

func writeSSE(w http.ResponseWriter, flusher http.Flusher, ev HouseEvent) error {
	b, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	if ev.ID != "" {
		if _, err := fmt.Fprintf(w, "id: %s\n", strings.ReplaceAll(ev.ID, "\n", "")); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintf(w, "data: %s\n\n", b)
	if err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func parseBearerToken(r *http.Request) string {
	hdr := r.Header.Get("Authorization")
	if got, ok := strings.CutPrefix(hdr, "Bearer "); ok {
		return strings.TrimSpace(got)
	}
	return ""
}
