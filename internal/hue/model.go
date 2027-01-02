package hue

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/dhh/hctl/internal/config"
	"github.com/dhh/hctl/internal/output"
)

type ref struct {
	RID   string `json:"rid"`
	RType string `json:"rtype"`
}

// resource is the subset of CLIP v2 fields hctl uses, across all resource types.
type resource struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Owner    *ref   `json:"owner"`
	Group    *ref   `json:"group"`
	Children []ref  `json:"children"`
	Services []ref  `json:"services"`
	BridgeID string `json:"bridge_id"`
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
	On *struct {
		On bool `json:"on"`
	} `json:"on"`
	Dimming *struct {
		Brightness float64 `json:"brightness"`
	} `json:"dimming"`
	Color            *struct{} `json:"color"`
	ColorTemperature *struct{} `json:"color_temperature"`
	Motion           *struct {
		Motion bool `json:"motion"`
		Report *struct {
			Motion bool `json:"motion"`
		} `json:"motion_report"`
	} `json:"motion"`
	Temperature *struct {
		Temperature float64 `json:"temperature"`
		Report      *struct {
			Temperature float64 `json:"temperature"`
		} `json:"temperature_report"`
	} `json:"temperature"`
	PowerState *struct {
		BatteryLevel *int `json:"battery_level"`
	} `json:"power_state"`
}

// Target is a light, room or zone (or the whole home) that accepts light commands.
type Target struct {
	ID         string  `json:"id"` // light or grouped_light resource ID
	Kind       string  `json:"kind"`
	Slug       string  `json:"slug"`
	Name       string  `json:"name"`
	Room       string  `json:"room,omitempty"`
	On         bool    `json:"on"`
	Brightness float64 `json:"brightness"`
	Color      bool    `json:"color,omitempty"`
	ColorTemp  bool    `json:"color_temp,omitempty"`
}

type Scene struct {
	ID   string `json:"id"`
	Slug string `json:"slug"`
	Name string `json:"name"`
	Room string `json:"room"`
}

type Sensor struct {
	Name        string   `json:"name"`
	Slug        string   `json:"slug"`
	Room        string   `json:"room,omitempty"`
	Motion      *bool    `json:"motion,omitempty"`
	Temperature *float64 `json:"temperature_c,omitempty"`
	Battery     *int     `json:"battery,omitempty"`
}

type Cache struct {
	BridgeID string   `json:"bridge_id,omitempty"`
	Home     *Target  `json:"home,omitempty"`
	Rooms    []Target `json:"rooms"` // rooms and zones
	Lights   []Target `json:"lights"`
	Scenes   []Scene  `json:"scenes"`
	Sensors  []Sensor `json:"sensors"`
	SyncedAt string   `json:"synced_at"`
}

func LoadCache() (Cache, error) {
	var c Cache
	err := config.LoadCacheJSON(cacheName, &c)
	return c, err
}

// Sync reads the full bridge state and refreshes the local cache.
func Sync(ctx context.Context) (Cache, error) {
	cfg, err := loadConfig()
	if err != nil {
		return Cache{}, err
	}
	return syncWith(ctx, cfg)
}

func syncWith(ctx context.Context, cfg Config) (Cache, error) {
	var all []resource
	if err := call(ctx, cfg, http.MethodGet, "", nil, &all); err != nil {
		return Cache{}, err
	}
	c := build(all)
	c.SyncedAt = time.Now().UTC().Format(time.RFC3339)
	return c, config.SaveCacheJSON(cacheName, c)
}

func (t *Target) setState(r resource) {
	if r.On != nil {
		t.On = r.On.On
	}
	if r.Dimming != nil {
		t.Brightness = math.Round(r.Dimming.Brightness)
	}
}

func build(all []resource) Cache {
	byID := make(map[string]resource, len(all))
	roomOf := map[string]string{} // device ID -> room name
	for _, r := range all {
		byID[r.ID] = r
		if r.Type == "room" {
			for _, ch := range r.Children {
				roomOf[ch.RID] = r.Metadata.Name
			}
		}
	}
	c := Cache{Rooms: []Target{}, Lights: []Target{}, Scenes: []Scene{}, Sensors: []Sensor{}}
	sensors := map[string]*Sensor{}
	for _, r := range all {
		switch r.Type {
		case "bridge":
			c.BridgeID = r.BridgeID
		case "room", "zone", "bridge_home":
			for _, s := range r.Services {
				if s.RType != "grouped_light" {
					continue
				}
				t := Target{ID: s.RID, Kind: r.Type, Name: r.Metadata.Name, Slug: output.Slug(r.Metadata.Name)}
				t.setState(byID[s.RID])
				if r.Type == "bridge_home" {
					t.Kind, t.Name, t.Slug = "home", "All lights", "all"
					c.Home = &t
				} else {
					c.Rooms = append(c.Rooms, t)
				}
			}
		case "light":
			t := Target{ID: r.ID, Kind: "light", Name: r.Metadata.Name, Slug: output.Slug(r.Metadata.Name),
				Color: r.Color != nil, ColorTemp: r.ColorTemperature != nil}
			if r.Owner != nil {
				t.Room = roomOf[r.Owner.RID]
			}
			t.setState(r)
			c.Lights = append(c.Lights, t)
		case "scene":
			if r.Group != nil {
				c.Scenes = append(c.Scenes, Scene{ID: r.ID, Name: r.Metadata.Name, Slug: output.Slug(r.Metadata.Name),
					Room: byID[r.Group.RID].Metadata.Name})
			}
		case "motion", "temperature", "device_power":
			if r.Owner == nil {
				continue
			}
			s := sensors[r.Owner.RID]
			if s == nil {
				name := byID[r.Owner.RID].Metadata.Name
				s = &Sensor{Name: name, Slug: output.Slug(name), Room: roomOf[r.Owner.RID]}
				sensors[r.Owner.RID] = s
			}
			if r.Motion != nil {
				m := r.Motion.Motion
				if r.Motion.Report != nil {
					m = r.Motion.Report.Motion
				}
				s.Motion = &m
			}
			if r.Temperature != nil {
				t := r.Temperature.Temperature
				if r.Temperature.Report != nil {
					t = r.Temperature.Report.Temperature
				}
				s.Temperature = &t
			}
			if r.PowerState != nil {
				s.Battery = r.PowerState.BatteryLevel
			}
		}
	}
	for _, s := range sensors {
		c.Sensors = append(c.Sensors, *s)
	}
	uniqueSlugs(c.Rooms)
	uniqueSlugs(c.Lights)
	sort.Slice(c.Scenes, func(i, j int) bool {
		if c.Scenes[i].Room != c.Scenes[j].Room {
			return c.Scenes[i].Room < c.Scenes[j].Room
		}
		return c.Scenes[i].Slug < c.Scenes[j].Slug
	})
	sort.Slice(c.Sensors, func(i, j int) bool { return c.Sensors[i].Slug < c.Sensors[j].Slug })
	return c
}

// uniqueSlugs prefixes repeated names with their room, then numbers what still collides.
func uniqueSlugs(ts []Target) {
	sort.Slice(ts, func(i, j int) bool {
		if ts[i].Slug != ts[j].Slug {
			return ts[i].Slug < ts[j].Slug
		}
		return ts[i].ID < ts[j].ID
	})
	count := map[string]int{}
	for _, t := range ts {
		count[t.Slug]++
	}
	used := map[string]bool{}
	for i := range ts {
		base := ts[i].Slug
		if base == "" {
			base = ts[i].Kind
		}
		if count[ts[i].Slug] > 1 && ts[i].Room != "" {
			base = output.Slug(ts[i].Room) + "-" + base
		}
		slug := base
		for n := 2; used[slug]; n++ {
			slug = fmt.Sprintf("%s-%d", base, n)
		}
		used[slug] = true
		ts[i].Slug = slug
	}
}

var umlauts = strings.NewReplacer("ä", "ae", "ö", "oe", "ü", "ue", "ß", "ss")

// fold makes "Küche" and "kueche" compare equal.
func fold(s string) string { return umlauts.Replace(output.Slug(s)) }

// pick returns the exact slug/name match, else the only partial match.
func pick[T any](kind, query string, items []T, slug, name func(T) string) (T, error) {
	var zero T
	q := fold(query)
	if q == "" {
		return zero, fmt.Errorf("%s name required", kind)
	}
	var exact, partial []T
	for _, it := range items {
		s, n := fold(slug(it)), fold(name(it))
		if s == q {
			return it, nil
		}
		if n == q {
			exact = append(exact, it)
		} else if strings.Contains(s, q) {
			partial = append(partial, it)
		}
	}
	found := exact
	if len(found) == 0 {
		found = partial
	}
	switch len(found) {
	case 1:
		return found[0], nil
	case 0:
		return zero, fmt.Errorf("no hue %s matches %q", kind, query)
	}
	names := make([]string, len(found))
	for i, it := range found {
		names[i] = slug(it)
	}
	return zero, fmt.Errorf("%q matches several hue %ss: %s", query, kind, strings.Join(names, ", "))
}

func targetSlug(t Target) string { return t.Slug }
func targetName(t Target) string { return t.Name }

// resolve finds a target. Rooms win over lights when both have exactly the same name.
func (c Cache) resolve(query, kind string) (Target, error) {
	if kind == "" && c.Home != nil && (strings.EqualFold(query, "all") || strings.EqualFold(query, "alle")) {
		return *c.Home, nil
	}
	switch kind {
	case "room":
		return pick("room", query, c.Rooms, targetSlug, targetName)
	case "light":
		return pick("light", query, c.Lights, targetSlug, targetName)
	}
	q := fold(query)
	for _, t := range c.Rooms {
		if fold(t.Slug) == q {
			return t, nil
		}
	}
	return pick("target", query, append(append([]Target{}, c.Rooms...), c.Lights...), targetSlug, targetName)
}

func (c Cache) scenesIn(room string) []Scene {
	var out []Scene
	for _, s := range c.Scenes {
		if s.Room == room {
			out = append(out, s)
		}
	}
	return out
}

// hexToXY converts sRGB "#rrggbb" to CIE xy chromaticity.
func hexToXY(hexColor string) (x, y float64, err error) {
	h := strings.TrimPrefix(strings.TrimSpace(hexColor), "#")
	var r, g, b uint8
	if len(h) != 6 {
		return 0, 0, fmt.Errorf("invalid color %q (use #rrggbb)", hexColor)
	}
	if _, err := fmt.Sscanf(h, "%02x%02x%02x", &r, &g, &b); err != nil {
		return 0, 0, fmt.Errorf("invalid color %q (use #rrggbb)", hexColor)
	}
	lin := func(v uint8) float64 {
		f := float64(v) / 255
		if f <= 0.04045 {
			return f / 12.92
		}
		return math.Pow((f+0.055)/1.055, 2.4)
	}
	R, G, B := lin(r), lin(g), lin(b)
	X := 0.4124*R + 0.3576*G + 0.1805*B
	Y := 0.2126*R + 0.7152*G + 0.0722*B
	Z := 0.0193*R + 0.1192*G + 0.9505*B
	if sum := X + Y + Z; sum > 0 {
		return X / sum, Y / sum, nil
	}
	return 0, 0, fmt.Errorf("black is not a light color (use 'off')")
}
