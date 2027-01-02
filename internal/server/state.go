package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/dhh/hctl/internal/adt"
	"github.com/dhh/hctl/internal/august"
	"github.com/dhh/hctl/internal/avr"
	"github.com/dhh/hctl/internal/awair"
	"github.com/dhh/hctl/internal/c4"
	"github.com/dhh/hctl/internal/kef"
	"github.com/dhh/hctl/internal/lutron"
	"github.com/dhh/hctl/internal/messana"
	"github.com/dhh/hctl/internal/myq"
	"github.com/dhh/hctl/internal/nest"
	"github.com/dhh/hctl/internal/pool"
	"github.com/dhh/hctl/internal/unifi"
	"github.com/dhh/hctl/internal/wiim"
	"github.com/dhh/hctl/internal/zigbee"
)

type HouseState struct {
	Inventory    json.RawMessage         `json:"inventory,omitempty"`
	Pool         json.RawMessage         `json:"pool,omitempty"`
	Messana      json.RawMessage         `json:"messana,omitempty"`
	WiiMSpeakers json.RawMessage         `json:"wiim_speakers,omitempty"`
	WiiMGroups   json.RawMessage         `json:"wiim_groups,omitempty"`
	August       json.RawMessage         `json:"august,omitempty"`
	C4Theater    json.RawMessage         `json:"c4_theater,omitempty"`
	UniFi        json.RawMessage         `json:"unifi,omitempty"`
	ADT          json.RawMessage         `json:"adt,omitempty"`
	Awair        json.RawMessage         `json:"awair,omitempty"`
	KEF          json.RawMessage         `json:"kef,omitempty"`
	AVR          json.RawMessage         `json:"avr,omitempty"`
	MyQ          json.RawMessage         `json:"myq,omitempty"`
	Zigbee       map[string]zigbee.State `json:"zigbee,omitempty"` // by slug
	LutronLevels map[string]float64      `json:"lutron_levels,omitempty"`
	LutronSynced bool                    `json:"lutron_synced"`
	NestSnaps    map[string]string       `json:"nest_snaps,omitempty"`
	UpdatedAt    string                  `json:"updated_at"`
}

type cachedSnap struct {
	jpg []byte
	ts  string
	at  time.Time
}

// StateHub maintains warm in-memory live house state for instant web UI loads
// and pushes real-time Lutron level & keypad events over SSE.
type StateHub struct {
	hctlBin string
	events  *EventHub

	mu                  sync.RWMutex
	state               HouseState
	lip                 *lutron.LIPClient
	lutronTop           *lutron.Topology
	nestSnaps           map[string]cachedSnap
	nestOffCams         map[string]time.Time
	lastNestInteractive time.Time
	refreshing          map[string]bool
}

func NewStateHub(hctlBin string, events *EventHub) *StateHub {
	if hctlBin == "" {
		if bin, err := os.Executable(); err == nil {
			hctlBin = bin
		} else {
			hctlBin = "hctl"
		}
	}
	return &StateHub{
		hctlBin: hctlBin,
		events:  events,
		state: HouseState{
			LutronLevels: map[string]float64{},
			NestSnaps:    map[string]string{},
		},
		nestSnaps:   map[string]cachedSnap{},
		nestOffCams: map[string]time.Time{},
		refreshing:  map[string]bool{},
	}
}

func (s *StateHub) Snapshot() HouseState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cp := s.state
	cp.LutronLevels = nil
	if len(s.state.LutronLevels) > 0 {
		cp.LutronLevels = make(map[string]float64, len(s.state.LutronLevels))
		for k, v := range s.state.LutronLevels {
			cp.LutronLevels[k] = v
		}
	}
	cp.Zigbee = maps.Clone(s.state.Zigbee)
	cp.NestSnaps = nil
	if len(s.nestSnaps) > 0 {
		cp.NestSnaps = make(map[string]string, len(s.nestSnaps))
		for k, v := range s.nestSnaps {
			cp.NestSnaps[k] = v.ts
		}
	}
	return cp
}

func (s *StateHub) StoreNestSnapshot(slug string, jpg []byte) {
	if slug == "" || len(jpg) == 0 {
		return
	}
	now := time.Now().UTC()
	ts := now.Format(time.RFC3339)
	s.mu.Lock()
	s.nestSnaps[slug] = cachedSnap{jpg: append([]byte(nil), jpg...), ts: ts, at: now}
	delete(s.nestOffCams, slug)
	s.mu.Unlock()
}

func (s *StateHub) MarkNestInteractive() {
	s.mu.Lock()
	s.lastNestInteractive = time.Now()
	s.mu.Unlock()
}

func (s *StateHub) MarkNestCameraOff(slug string) {
	if slug == "" {
		return
	}
	s.mu.Lock()
	s.nestOffCams[slug] = time.Now()
	s.mu.Unlock()
}

func (s *StateHub) clearLIP(lip *lutron.LIPClient) {
	s.mu.Lock()
	if s.lip == lip {
		s.lip = nil
	}
	s.mu.Unlock()
}

func (s *StateHub) GetNestSnapshot(slug string) ([]byte, string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cs, ok := s.nestSnaps[slug]
	return cs.jpg, cs.ts, ok
}

func (s *StateHub) Start(ctx context.Context) {
	// Warm everything immediately in parallel.
	go s.refreshInventory(ctx)
	go s.refreshFastLAN(ctx)
	go s.refreshCloud(ctx)
	if lutron.IsConfigured() {
		go s.runLutronWatcher(ctx)
	}
	if nest.IsConfigured() {
		go s.runNestSnapshotRotator(ctx)
	}
	if zigbee.IsConfigured() {
		go s.runZigbeeWatcher(ctx)
	}

	// Periodic background refresh for non-push services.
	go func() {
		lanTick := time.NewTicker(30 * time.Second)
		cloudTick := time.NewTicker(60 * time.Second)
		invTick := time.NewTicker(5 * time.Minute)
		defer lanTick.Stop()
		defer cloudTick.Stop()
		defer invTick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-lanTick.C:
				go s.refreshFastLAN(ctx)
			case <-cloudTick.C:
				go s.refreshCloud(ctx)
			case <-invTick.C:
				go s.refreshInventory(ctx)
			}
		}
	}()
}

// NotifyServiceChanged schedules a debounced targeted refresh after a write command.
func (s *StateHub) NotifyServiceChanged(svc string) {
	svc = strings.ToLower(strings.TrimSpace(svc))
	switch svc {
	case "pool", "messana", "wiim", "august", "c4", "unifi", "adt", "awair", "kef", "avr", "myq", "inventory":
	default:
		return
	}
	s.mu.Lock()
	if s.refreshing[svc] {
		s.mu.Unlock()
		return
	}
	s.refreshing[svc] = true
	s.mu.Unlock()

	go func() {
		defer func() {
			s.mu.Lock()
			delete(s.refreshing, svc)
			s.mu.Unlock()
		}()
		// Brief settle window so devices report their updated state.
		time.Sleep(800 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		switch svc {
		case "pool":
			s.refreshPool(ctx)
		case "messana":
			s.refreshMessana(ctx)
		case "wiim":
			s.refreshWiiM(ctx)
		case "august":
			s.refreshAugust(ctx)
		case "c4":
			s.refreshC4(ctx)
		case "unifi":
			s.refreshUniFi(ctx)
		case "adt":
			s.refreshADT(ctx)
		case "awair":
			s.refreshAwair(ctx)
		case "kef":
			s.refreshKEF(ctx)
		case "avr":
			s.refreshAVR(ctx)
		case "myq":
			s.refreshMyQ(ctx)
		case "inventory":
			s.refreshInventory(ctx)
		}
		if s.events != nil {
			s.events.Publish(HouseEvent{
				ID:     fmt.Sprintf("state-%s-%d", svc, time.Now().UnixMilli()),
				Source: "state",
				Kind:   "updated",
				Device: svc,
			})
		}
	}()
}

func (s *StateHub) runJSON(ctx context.Context, timeout time.Duration, args ...string) (json.RawMessage, bool) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, s.hctlBin, append([]string{"--local"}, args...)...)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 2 * time.Second
	cmd.Env = append(os.Environ(), "HCTL_AUDIT_SKIP=1")
	out, err := cmd.Output()
	if err != nil {
		return nil, false
	}
	trimmed := strings.TrimSpace(string(out))
	if trimmed == "" || !json.Valid([]byte(trimmed)) {
		return nil, false
	}
	return json.RawMessage(trimmed), true
}

func (s *StateHub) setUpdatedLocked() {
	s.state.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
}

func (s *StateHub) refreshInventory(ctx context.Context) {
	if raw, ok := s.runJSON(ctx, 15*time.Second, "inventory", "--json"); ok {
		s.mu.Lock()
		s.state.Inventory = raw
		s.setUpdatedLocked()
		s.mu.Unlock()
	}
}

func (s *StateHub) refreshMessana(ctx context.Context) {
	if !messana.IsConfigured() {
		return
	}
	if raw, ok := s.runJSON(ctx, 10*time.Second, "messana", "status", "--json"); ok {
		s.mu.Lock()
		s.state.Messana = raw
		s.setUpdatedLocked()
		s.mu.Unlock()
	}
}

func (s *StateHub) refreshWiiM(ctx context.Context) {
	if !wiim.IsConfigured() {
		return
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if raw, ok := s.runJSON(ctx, 10*time.Second, "wiim", "list", "--live", "--json"); ok {
			s.mu.Lock()
			s.state.WiiMSpeakers = raw
			s.setUpdatedLocked()
			s.mu.Unlock()
		}
	}()
	go func() {
		defer wg.Done()
		if raw, ok := s.runJSON(ctx, 10*time.Second, "wiim", "groups", "--json"); ok {
			s.mu.Lock()
			s.state.WiiMGroups = raw
			s.setUpdatedLocked()
			s.mu.Unlock()
		}
	}()
	wg.Wait()
}

func (s *StateHub) refreshC4(ctx context.Context) {
	if !c4.IsConfigured() {
		return
	}
	roomSlug := "theater"
	if cc, err := c4.LoadCache(); err == nil && len(cc.Rooms) > 0 {
		found := false
		for _, r := range cc.Rooms {
			if r.Slug == "theater" {
				found = true
				break
			}
		}
		if !found {
			roomSlug = cc.Rooms[0].Slug
		}
	}
	if raw, ok := s.runJSON(ctx, 8*time.Second, "c4", "status", roomSlug, "--json"); ok {
		s.mu.Lock()
		s.state.C4Theater = raw
		s.setUpdatedLocked()
		s.mu.Unlock()
	}
}

func (s *StateHub) refreshPool(ctx context.Context) {
	if !pool.IsConfigured() {
		return
	}
	if raw, ok := s.runJSON(ctx, 15*time.Second, "pool", "status", "--json"); ok {
		s.mu.Lock()
		s.state.Pool = raw
		s.setUpdatedLocked()
		s.mu.Unlock()
	}
}

func (s *StateHub) refreshAugust(ctx context.Context) {
	if !august.IsConfigured() {
		return
	}
	if raw, ok := s.runJSON(ctx, 12*time.Second, "august", "status", "--json"); ok {
		s.mu.Lock()
		s.state.August = raw
		s.setUpdatedLocked()
		s.mu.Unlock()
	}
}

func (s *StateHub) refreshUniFi(ctx context.Context) {
	if !unifi.IsConfigured() {
		return
	}
	if raw, ok := s.runJSON(ctx, 10*time.Second, "unifi", "status", "--json"); ok {
		s.mu.Lock()
		s.state.UniFi = raw
		s.setUpdatedLocked()
		s.mu.Unlock()
	}
}

func (s *StateHub) refreshADT(ctx context.Context) {
	if !adt.IsConfigured() {
		return
	}
	if raw, ok := s.runJSON(ctx, 15*time.Second, "adt", "status", "--json"); ok {
		s.mu.Lock()
		s.state.ADT = raw
		s.setUpdatedLocked()
		s.mu.Unlock()
	}
}

func (s *StateHub) refreshAwair(ctx context.Context) {
	if !awair.IsConfigured() {
		return
	}
	if readings, err := awair.FetchAll(ctx); err == nil {
		if b, err := json.Marshal(readings); err == nil {
			s.mu.Lock()
			s.state.Awair = b
			s.setUpdatedLocked()
			s.mu.Unlock()
		}
	}
}

func (s *StateHub) refreshKEF(ctx context.Context) {
	if !kef.IsConfigured() {
		return
	}
	if statuses, err := kef.FetchAll(ctx); err == nil {
		if b, err := json.Marshal(statuses); err == nil {
			s.mu.Lock()
			s.state.KEF = b
			s.setUpdatedLocked()
			s.mu.Unlock()
		}
	}
}

func (s *StateHub) refreshAVR(ctx context.Context) {
	if !avr.IsConfigured() {
		return
	}
	if statuses, err := avr.FetchAll(ctx); err == nil {
		if b, err := json.Marshal(statuses); err == nil {
			s.mu.Lock()
			s.state.AVR = b
			s.setUpdatedLocked()
			s.mu.Unlock()
		}
	}
}

func (s *StateHub) refreshMyQ(ctx context.Context) {
	if !myq.IsConfigured() {
		return
	}
	if statuses, err := myq.FetchAll(ctx); err == nil {
		if b, err := json.Marshal(statuses); err == nil {
			s.mu.Lock()
			s.state.MyQ = b
			s.setUpdatedLocked()
			s.mu.Unlock()
		}
	}
}

func (s *StateHub) refreshFastLAN(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(8)
	go func() { defer wg.Done(); s.refreshMessana(ctx) }()
	go func() { defer wg.Done(); s.refreshWiiM(ctx) }()
	go func() { defer wg.Done(); s.refreshC4(ctx) }()
	go func() { defer wg.Done(); s.refreshUniFi(ctx) }()
	go func() { defer wg.Done(); s.refreshAwair(ctx) }()
	go func() { defer wg.Done(); s.refreshKEF(ctx) }()
	go func() { defer wg.Done(); s.refreshAVR(ctx) }()
	go func() { defer wg.Done(); s.refreshMyQ(ctx) }()
	wg.Wait()
}

func (s *StateHub) refreshCloud(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); s.refreshPool(ctx) }()
	go func() { defer wg.Done(); s.refreshAugust(ctx) }()
	go func() { defer wg.Done(); s.refreshADT(ctx) }()
	wg.Wait()
}

// runLutronWatcher maintains a persistent LIP Telnet session: performs a fast pipelined
// initial sync of all lights & shades, then streams live ~OUTPUT updates into memory + SSE.
func (s *StateHub) runLutronWatcher(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		top, err := lutron.LoadCachedTopology()
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(30 * time.Second):
			}
			continue
		}
		idToSlug := make(map[int]string, len(top.Outputs))
		var ids []int
		for _, o := range top.Outputs {
			if o.Kind == "light" || o.Kind == "shade" {
				idToSlug[o.ID] = o.Slug
				ids = append(ids, o.ID)
			}
		}

		lip, err := lutron.DialConfigured(ctx)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(10 * time.Second):
			}
			continue
		}

		// Fast pipelined initial level sync.
		levels := lip.GetOutputLevels(ids)
		s.mu.Lock()
		s.lip = lip
		s.lutronTop = top
		for id, lvl := range levels {
			if slug, ok := idToSlug[id]; ok {
				s.state.LutronLevels[slug] = math.Round(lvl)
			}
		}
		s.state.LutronSynced = true
		s.setUpdatedLocked()
		s.mu.Unlock()

		// Stream unsolicited ~OUTPUT and ~DEVICE (keypad button press) events until disconnect or shutdown.
		_ = lip.Watch(ctx, func(ev lutron.LIPEvent) {
			if ev.Kind == "DEVICE" {
				// LIP keypad button press format: ~DEVICE,<id>,<component/button>,3
				valParts := strings.Split(ev.Value, ",")
				if len(valParts) > 0 && strings.TrimSpace(valParts[0]) == "3" && s.events != nil {
					kpSlug, kpName, btnName, _ := lookupKeypadButton(top, ev.ID, ev.Action)
					s.events.Publish(HouseEvent{
						ID:      fmt.Sprintf("lutron-btn-%d-%d-%d", ev.ID, ev.Action, time.Now().UnixMilli()),
						Source:  "lutron",
						Kind:    "button",
						Device:  kpSlug,
						Name:    kpName + " · " + btnName,
						Message: fmt.Sprintf("%s pressed (%s)", btnName, kpName),
						Value:   strconv.Itoa(ev.Action),
					})
				}
				return
			}
			if ev.Kind != "OUTPUT" || ev.Action != 1 {
				return
			}
			slug, ok := idToSlug[ev.ID]
			if !ok {
				return
			}
			valStr := strings.Split(ev.Value, ",")[0]
			lvl, err := strconv.ParseFloat(strings.TrimSpace(valStr), 64)
			if err != nil {
				return
			}
			rounded := math.Round(lvl)
			s.mu.Lock()
			prev, existed := s.state.LutronLevels[slug]
			s.state.LutronLevels[slug] = rounded
			s.setUpdatedLocked()
			s.mu.Unlock()

			if (!existed || prev != rounded) && s.events != nil {
				s.events.Publish(HouseEvent{
					ID:     fmt.Sprintf("lutron-%d-%d", ev.ID, time.Now().UnixMilli()),
					Source: "lutron",
					Kind:   "output",
					Device: slug,
					Value:  fmt.Sprintf("%.0f", rounded),
				})
			}
		})
		s.clearLIP(lip)
		_ = lip.Close()

		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

// runZigbeeWatcher keeps a live MQTT session to Zigbee2MQTT and pushes state changes over SSE.
func (s *StateHub) runZigbeeWatcher(ctx context.Context) {
	wait := 5 * time.Second
	for ctx.Err() == nil {
		started := time.Now()
		// Reload everything on each connect, so renamed or regrouped lights show up.
		if cfg, err := zigbee.LoadConfig(); err == nil {
			if list, err := zigbee.Sync(ctx); err == nil {
				s.forgetZigbeeExcept(list)
				s.refreshInventory(ctx)
				if s.events != nil {
					s.events.Publish(HouseEvent{
						ID:     fmt.Sprintf("state-zigbee-%d", time.Now().UnixMilli()),
						Source: "state",
						Kind:   "updated",
						Device: "zigbee",
					})
				}
				if err := zigbee.Watch(ctx, cfg, list, s.applyZigbeeState); errors.Is(err, zigbee.ErrDevicesChanged) {
					wait = 5 * time.Second
				}
			}
		}
		// Back off while the broker is down or refuses the login.
		if time.Since(started) > time.Minute {
			wait = 5 * time.Second
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		wait = min(2*wait, time.Minute)
	}
}

// forgetZigbeeExcept drops the state of devices that were renamed or removed.
func (s *StateHub) forgetZigbeeExcept(list []zigbee.Device) {
	known := make(map[string]bool, len(list))
	for _, d := range list {
		known[d.Slug] = true
	}
	s.mu.Lock()
	maps.DeleteFunc(s.state.Zigbee, func(slug string, _ zigbee.State) bool { return !known[slug] })
	s.mu.Unlock()
}

func (s *StateHub) applyZigbeeState(st zigbee.State) {
	s.mu.Lock()
	prev, existed := s.state.Zigbee[st.Slug]
	if s.state.Zigbee == nil {
		s.state.Zigbee = map[string]zigbee.State{}
	}
	s.state.Zigbee[st.Slug] = st
	s.setUpdatedLocked()
	s.mu.Unlock()

	if s.events == nil || (existed && prev.Online == st.Online && prev.Level() == st.Level()) {
		return
	}
	value := "offline"
	if st.Online {
		value = strconv.Itoa(st.Level())
	}
	s.events.Publish(HouseEvent{
		ID:     fmt.Sprintf("zigbee-%s-%d", st.Slug, time.Now().UnixMilli()),
		Source: "state",
		Kind:   "zigbee",
		Device: st.Slug,
		Value:  value,
	})
}

var genericNestCamRe = regexp.MustCompile(`^(camera-\d+|cam-\d+)`)

// runNestSnapshotRotator politely refreshes cached Nest camera JPEGs in the background
// (~2 req/min, well below Google SDM's 10/min sandbox quota), yielding immediately to live
// WebRTC/on-demand requests and skipping turned-off cameras.
func (s *StateHub) runNestSnapshotRotator(ctx context.Context) {
	// Wait briefly after boot so initial LAN/cloud warmup completes first.
	select {
	case <-ctx.Done():
		return
	case <-time.After(12 * time.Second):
	}

	idx := 0
	for {
		if ctx.Err() != nil {
			return
		}
		// Yield whenever the user recently opened a live stream or snapshot.
		s.mu.RLock()
		idle := time.Since(s.lastNestInteractive)
		s.mu.RUnlock()
		if idle < 25*time.Second {
			select {
			case <-ctx.Done():
				return
			case <-time.After(10 * time.Second):
			}
			continue
		}

		cache, err := nest.LoadCache()
		if err != nil || len(cache.Devices) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(60 * time.Second):
			}
			continue
		}

		// Prioritize named cameras (skip generic spare/unnamed feeds unless nothing else exists).
		var cams []nest.Device
		for _, d := range cache.Devices {
			if (d.Category == "camera" || d.Category == "doorbell") && !genericNestCamRe.MatchString(d.Slug) {
				cams = append(cams, d)
			}
		}
		if len(cams) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(60 * time.Second):
			}
			continue
		}

		// Pick the next camera whose cache is missing or older than 8 minutes (and not known off).
		var target *nest.Device
		for tries := 0; tries < len(cams); tries++ {
			cand := cams[idx%len(cams)]
			idx++
			s.mu.RLock()
			offAt, isOff := s.nestOffCams[cand.Slug]
			snap, hasSnap := s.nestSnaps[cand.Slug]
			s.mu.RUnlock()
			if isOff && time.Since(offAt) < 15*time.Minute {
				continue
			}
			if hasSnap && time.Since(snap.at) < 8*time.Minute {
				continue
			}
			c := cand
			target = &c
			break
		}

		if target == nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(30 * time.Second):
			}
			continue
		}

		cctx, cancel := context.WithTimeout(ctx, 18*time.Second)
		_, jpg, err := nest.CaptureLiveSnapshot(cctx, target.Slug)
		cancel()

		wait := 28 * time.Second
		if err != nil {
			if errors.Is(err, nest.ErrCameraOff) {
				s.MarkNestCameraOff(target.Slug)
				wait = 8 * time.Second
			} else if errors.Is(err, nest.ErrRateLimited) {
				wait = 90 * time.Second
			}
		} else if len(jpg) > 0 {
			s.StoreNestSnapshot(target.Slug, jpg)
			if s.events != nil {
				s.events.Publish(HouseEvent{
					ID:     fmt.Sprintf("nest-snap-%s-%d", target.Slug, time.Now().UnixMilli()),
					Source: "state",
					Kind:   "nest_snap",
					Device: target.Slug,
				})
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}
