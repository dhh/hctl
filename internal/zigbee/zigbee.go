package zigbee

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/dhh/hctl/internal/config"
	"github.com/dhh/hctl/internal/output"
)

const (
	serviceName      = "zigbee"
	cacheName        = "zigbee.json"
	defaultBroker    = "mqtt://127.0.0.1:1883"
	defaultBaseTopic = "zigbee2mqtt"
	maxBrightness    = 254
)

// replyTimeout bounds how long a command waits for devices to answer.
var replyTimeout = 6 * time.Second

// groupSettle is how long Zigbee2MQTT gets to publish the states it assumes after a group command.
var groupSettle = 300 * time.Millisecond

type Config struct {
	Broker    string `json:"broker"`
	BaseTopic string `json:"base_topic"`
	Username  string `json:"username,omitempty"`
	Password  string `json:"password,omitempty"`
}

// Device is a Zigbee2MQTT device or group. Name is the friendly name used in MQTT topics.
type Device struct {
	Name     string   `json:"name"`
	Slug     string   `json:"slug"`
	Kind     string   `json:"kind"` // light, switch, group, other
	Model    string   `json:"model,omitempty"`
	Dimmable bool     `json:"dimmable,omitempty"`
	Members  []string `json:"members,omitempty"` // slugs, for groups
}

type State struct {
	Name       string `json:"name"`
	Slug       string `json:"slug"`
	Kind       string `json:"kind"`
	Online     bool   `json:"online"`
	State      string `json:"state,omitempty"`      // on, off
	Brightness *int   `json:"brightness,omitempty"` // percent
	// NoAnswer lists group members that didn't confirm a command.
	NoAnswer []string `json:"no_answer,omitempty"`
}

func IsConfigured() bool { return config.Exists(serviceName) }

func LoadConfig() (Config, error) {
	var cfg Config
	if err := config.Load(serviceName, &cfg); err != nil {
		return cfg, errors.New("zigbee is not configured (run 'hctl zigbee setup')")
	}
	return cfg, nil
}

func LoadDevices() ([]Device, error) {
	var list []Device
	err := config.LoadCacheJSON(cacheName, &list)
	return list, err
}

// Sync reads the device and group lists that Zigbee2MQTT keeps retained on the broker.
func Sync(ctx context.Context) ([]Device, error) {
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}
	list, err := fetchDevices(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return list, config.SaveCacheJSON(cacheName, list)
}

func fetchDevices(ctx context.Context, cfg Config) ([]Device, error) {
	ctx, cancel := context.WithTimeout(ctx, replyTimeout)
	defer cancel()
	c, err := dial(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer c.Close()

	devTopic, grpTopic := cfg.BaseTopic+"/bridge/devices", cfg.BaseTopic+"/bridge/groups"
	if err := c.subscribe(devTopic, grpTopic); err != nil {
		return nil, err
	}
	var devices, groups []byte
	for devices == nil || groups == nil {
		m, err := c.receive()
		if err != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("no device list on %q (is Zigbee2MQTT running with that base topic?)", devTopic)
			}
			return nil, err
		}
		switch m.topic {
		case devTopic:
			devices = m.payload
		case grpTopic:
			groups = m.payload
		}
	}
	return parseBridge(devices, groups)
}

type bridgeDevice struct {
	IEEE       string `json:"ieee_address"`
	Name       string `json:"friendly_name"`
	Type       string `json:"type"`
	Disabled   bool   `json:"disabled"`
	Definition *struct {
		Model   string   `json:"model"`
		Exposes []expose `json:"exposes"`
	} `json:"definition"`
}

type expose struct {
	Type     string   `json:"type"`
	Property string   `json:"property"`
	Features []expose `json:"features"`
}

type bridgeGroup struct {
	Name    string `json:"friendly_name"`
	Members []struct {
		IEEE string `json:"ieee_address"`
	} `json:"members"`
}

func parseBridge(devicesJSON, groupsJSON []byte) ([]Device, error) {
	var devs []bridgeDevice
	if err := json.Unmarshal(devicesJSON, &devs); err != nil {
		return nil, fmt.Errorf("parse Zigbee2MQTT devices: %w", err)
	}
	var groups []bridgeGroup
	if err := json.Unmarshal(groupsJSON, &groups); err != nil {
		return nil, fmt.Errorf("parse Zigbee2MQTT groups: %w", err)
	}

	list := []Device{}
	taken := map[string]bool{}
	// "Hall Lamp" and "hall_lamp" are different devices but share a slug.
	uniqueSlug := func(name string) string {
		base := output.Slug(name)
		slug := base
		for n := 2; taken[slug]; n++ {
			slug = fmt.Sprintf("%s-%d", base, n)
		}
		taken[slug] = true
		return slug
	}
	byIEEE := map[string]Device{}
	for _, d := range devs {
		if d.Type == "Coordinator" || d.Disabled || d.Definition == nil || !validName(d.Name) {
			continue
		}
		dev := Device{Name: d.Name, Slug: uniqueSlug(d.Name), Kind: "other", Model: d.Definition.Model}
		for _, e := range d.Definition.Exposes {
			if e.Type != "light" && e.Type != "switch" {
				continue
			}
			// Multi-gang devices expose state_left, state_l1 etc. and can't be driven as one target.
			if hasFeature(e, "state") {
				dev.Kind = e.Type
				dev.Dimmable = hasFeature(e, "brightness")
				break
			}
		}
		list = append(list, dev)
		byIEEE[d.IEEE] = dev
	}
	for _, g := range groups {
		if !validName(g.Name) {
			continue
		}
		grp := Device{Name: g.Name, Kind: "group"}
		for _, m := range g.Members {
			if d := byIEEE[m.IEEE]; d.Kind == "light" || d.Kind == "switch" {
				grp.Members = append(grp.Members, d.Slug)
				grp.Dimmable = grp.Dimmable || d.Dimmable
			}
		}
		if len(grp.Members) == 0 {
			continue // empty, or only blinds, sensors and the like
		}
		grp.Slug = uniqueSlug(g.Name)
		list = append(list, grp)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Slug < list[j].Slug })
	return list, nil
}

func hasFeature(e expose, property string) bool {
	for _, f := range e.Features {
		if f.Property == property {
			return true
		}
	}
	return false
}

// validName rejects names that would act as MQTT wildcards when used in a topic.
func validName(name string) bool {
	return output.Slug(name) != "" && !strings.ContainsAny(name, "+#\x00")
}

func (d Device) controllable() bool { return d.Kind != "other" }

// resolve finds one controllable target. A slug as listed wins, then an exact name, then a name
// that gives the same slug; anything looser must match only one.
func resolve(list []Device, query string) (Device, error) {
	for _, same := range []func(Device) bool{
		func(d Device) bool { return d.Slug == query },
		func(d Device) bool { return d.Name == query },
	} {
		if i := slices.IndexFunc(list, func(d Device) bool { return d.controllable() && same(d) }); i >= 0 {
			return list[i], nil
		}
	}
	q := output.Slug(query)
	var exact, partial []Device
	for _, d := range list {
		if !d.controllable() {
			continue
		}
		if d.Slug == q {
			exact = append(exact, d)
		} else if output.MatchesQuery(query, d.Name) {
			partial = append(partial, d)
		}
	}
	matches := exact
	if len(matches) == 0 {
		matches = partial
	}
	switch len(matches) {
	case 0:
		return Device{}, fmt.Errorf("no zigbee light, switch or group matching %q (run 'hctl zigbee sync' if it is new)", query)
	case 1:
		return matches[0], nil
	}
	names := make([]string, len(matches))
	for i, d := range matches {
		names[i] = d.Slug
	}
	return Device{}, fmt.Errorf("%q is ambiguous: %s", query, strings.Join(names, ", "))
}

type command struct {
	State      string `json:"state"` // ON, OFF
	Brightness *int   `json:"brightness,omitempty"`
}

func levelCommand(percent int) command {
	if percent == 0 {
		return command{State: "OFF"}
	}
	b := max(1, int(math.Round(float64(percent)*maxBrightness/100)))
	return command{State: "ON", Brightness: &b}
}

type report struct {
	State      string   `json:"state"`
	Brightness *float64 `json:"brightness"`
}

// confirms reports whether r shows that cmd took effect. Bulbs may round brightness slightly.
func (cmd command) confirms(r report) bool {
	if r.State == "" || r.State != cmd.State {
		return false
	}
	return cmd.Brightness == nil || (r.Brightness != nil && math.Abs(*r.Brightness-float64(*cmd.Brightness)) <= 3)
}

// Level is the brightness in percent, with 0 for off and 100 for on without dimming.
func (st State) Level() int {
	switch {
	case st.State != "on":
		return 0
	case st.Brightness != nil:
		return *st.Brightness
	default:
		return 100
	}
}

func (d Device) state(r report) State {
	st := State{Name: d.Name, Slug: d.Slug, Kind: d.Kind, Online: true, State: strings.ToLower(r.State)}
	if r.State == "ON" && d.Dimmable && r.Brightness != nil {
		p := max(1, int(math.Round(*r.Brightness*100/maxBrightness)))
		st.Brightness = &p
	}
	return st
}

// Toggle turns d off if it is on and on if it is off. It asks for the live state first, because a
// state published for another reason, such as a power reading, would look like the result.
func Toggle(ctx context.Context, cfg Config, all []Device, d Device) (State, error) {
	now, err := Status(ctx, cfg, all, []Device{d})
	if err != nil {
		return State{}, err
	}
	if !now[0].Online {
		return State{}, notConfirmed(d)
	}
	if now[0].State == "on" {
		return Send(ctx, cfg, all, d, command{State: "OFF"})
	}
	return Send(ctx, cfg, all, d, command{State: "ON"})
}

// Send issues cmd and returns once the device reports the resulting state. Bulbs don't answer
// group commands, so Zigbee2MQTT just assumes they worked; the members are asked instead, and at
// least one must confirm that it is on or off. Their brightness is only what Zigbee2MQTT assumes.
func Send(ctx context.Context, cfg Config, all []Device, d Device, cmd command) (State, error) {
	st, err := send(ctx, cfg, d, cmd)
	if err != nil || d.Kind != "group" {
		return st, err
	}
	select {
	case <-time.After(groupSettle): // let the assumed member states pass
	case <-ctx.Done():
		return State{}, ctx.Err()
	}
	live, err := query(ctx, cfg, membersOf(cfg, all, d), replyTimeout/2)
	if err != nil {
		return State{}, err
	}
	var silent []string
	for _, m := range d.Members {
		if live[m].State != strings.ToLower(cmd.State) {
			silent = append(silent, m)
			delete(live, m)
		}
	}
	if len(live) == 0 {
		return State{}, notConfirmed(d)
	}
	st = groupState(d, live)
	st.NoAnswer = silent
	return st, nil
}

func notConfirmed(d Device) error {
	return fmt.Errorf("%s did not confirm the command (is it powered on?)", d.Slug)
}

func send(ctx context.Context, cfg Config, d Device, cmd command) (State, error) {
	payload, err := json.Marshal(cmd)
	if err != nil {
		return State{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, replyTimeout)
	defer cancel()
	c, err := dial(ctx, cfg)
	if err != nil {
		return State{}, err
	}
	defer c.Close()

	topic := cfg.BaseTopic + "/" + d.Name
	if err := c.subscribe(topic); err != nil {
		return State{}, err
	}
	if err := c.publish(topic+"/set", payload); err != nil {
		return State{}, err
	}
	for {
		m, err := c.receive()
		if err != nil {
			if ctx.Err() != nil {
				return State{}, notConfirmed(d)
			}
			return State{}, err
		}
		var r report
		// A retained state predates the command and confirms nothing.
		if !m.retained && json.Unmarshal(m.payload, &r) == nil && cmd.confirms(r) {
			return d.state(r), nil
		}
	}
}

// Status asks every light and switch in targets for its live state. Group state is derived from
// its members. Devices that don't answer, such as bulbs cut off at the wall, are marked offline.
func Status(ctx context.Context, cfg Config, all, targets []Device) ([]State, error) {
	ask := map[string]Device{} // by topic
	for _, t := range targets {
		if t.Kind != "group" {
			ask[cfg.BaseTopic+"/"+t.Name] = t
			continue
		}
		maps.Copy(ask, membersOf(cfg, all, t))
	}
	live, err := query(ctx, cfg, ask, replyTimeout)
	if err != nil {
		return nil, err
	}

	out := make([]State, 0, len(targets))
	for _, t := range targets {
		if t.Kind != "group" {
			if st, ok := live[t.Slug]; ok {
				out = append(out, st)
			} else {
				out = append(out, State{Name: t.Name, Slug: t.Slug, Kind: t.Kind})
			}
			continue
		}
		out = append(out, groupState(t, live))
	}
	return out, nil
}

// membersOf returns the members of group g by topic.
func membersOf(cfg Config, all []Device, g Device) map[string]Device {
	members := map[string]Device{}
	for _, d := range all {
		if slices.Contains(g.Members, d.Slug) {
			members[cfg.BaseTopic+"/"+d.Name] = d
		}
	}
	return members
}

// groupState is on when any member is on, at the average brightness of the members that are.
func groupState(g Device, live map[string]State) State {
	st := State{Name: g.Name, Slug: g.Slug, Kind: g.Kind}
	sum, n := 0, 0
	for _, m := range g.Members {
		ms, ok := live[m]
		if !ok {
			continue
		}
		st.Online = true
		if ms.State == "on" {
			st.State = "on"
			if ms.Brightness != nil {
				sum += *ms.Brightness
				n++
			}
		} else if st.State == "" {
			st.State = "off"
		}
	}
	if n > 0 {
		avg := int(math.Round(float64(sum) / float64(n)))
		st.Brightness = &avg
	}
	return st
}

// query asks devices, by topic, for their live state. Those that don't answer in time are left out.
func query(ctx context.Context, cfg Config, ask map[string]Device, wait time.Duration) (map[string]State, error) {
	live := map[string]State{}
	if len(ask) == 0 {
		return live, nil
	}
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	c, err := dial(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer c.Close()

	topics := make([]string, 0, len(ask))
	for t := range ask {
		topics = append(topics, t)
	}
	if err := c.subscribe(topics...); err != nil {
		return nil, err
	}
	for _, t := range topics {
		if err := c.publish(t+"/get", []byte(`{"state":""}`)); err != nil {
			return nil, err
		}
	}
	for len(live) < len(ask) {
		m, err := c.receive()
		if err != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				break // whoever hasn't answered by now is offline
			}
			return nil, err
		}
		var r report
		if d, ok := ask[m.topic]; ok && !m.retained && json.Unmarshal(m.payload, &r) == nil && r.State != "" {
			live[d.Slug] = d.state(r)
		}
	}
	return live, nil
}
