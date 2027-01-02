package hue

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/dhh/hctl/internal/complete"
	"github.com/dhh/hctl/internal/config"
	"github.com/dhh/hctl/internal/output"
)

func printUsage() {
	fmt.Print(`hue — Philips Hue lights, rooms, scenes & sensors (local API v2)

Usage:
  hue pair [ip] [--wait <seconds>]           Pair with the bridge (press its link button)
  hue sync | status | rooms | lights [room]  Read live state
  hue scenes [room] | sensors                List scenes, or motion/temperature/battery
  hue on|off|toggle <room|light|all>
  hue set <room|light|all> <0-100|+N|-N>     Brightness in percent (0 = off)
  hue temp <room|light|all> <2000-6500>      White temperature in kelvin
  hue color <room|light|all> <#rrggbb>
  hue scene <room> <scene>
  hue room <room> <on|off|toggle|0-100|+N|-N>
  hue light <light> <on|off|toggle|0-100|+N|-N>

Add --json to any command.
`)
}

func Run(ctx context.Context, args []string) error {
	args, asJSON := output.ExtractJSONFlag(args)
	if len(args) == 0 {
		printUsage()
		return nil
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "-h", "--help", "help":
		printUsage()
		return nil
	case "pair":
		return runPair(ctx, rest, asJSON)
	case "sync", "status", "rooms", "lights", "list", "scenes", "sensors":
		return runList(ctx, cmd, rest, asJSON)
	case "on", "off", "toggle":
		if len(rest) != 1 {
			return fmt.Errorf("usage: hctl hue %s <room|light|all>", cmd)
		}
		return runChange(ctx, "", rest[0], cmd, asJSON)
	case "set":
		if len(rest) != 2 {
			return errors.New("usage: hctl hue set <room|light|all> <0-100|+N|-N>")
		}
		return runChange(ctx, "", rest[0], rest[1], asJSON)
	case "room", "light":
		if len(rest) != 2 {
			return fmt.Errorf("usage: hctl hue %s <name> <on|off|toggle|0-100|+N|-N>", cmd)
		}
		return runChange(ctx, cmd, rest[0], rest[1], asJSON)
	case "temp", "color":
		if len(rest) != 2 {
			return fmt.Errorf("usage: hctl hue %s <room|light|all> <value>", cmd)
		}
		return runColor(ctx, cmd, rest[0], rest[1], asJSON)
	case "scene":
		if len(rest) != 2 {
			return errors.New("usage: hctl hue scene <room> <scene>")
		}
		return runScene(ctx, rest[0], rest[1], asJSON)
	}
	return fmt.Errorf("unknown hue command %q (run 'hctl hue help')", cmd)
}

func runPair(ctx context.Context, args []string, asJSON bool) error {
	host, wait := "", 60
	for i := 0; i < len(args); i++ {
		if args[i] == "--wait" && i+1 < len(args) {
			n, err := strconv.Atoi(args[i+1])
			if err != nil || n < 0 {
				return fmt.Errorf("invalid --wait %q", args[i+1])
			}
			wait = n
			i++
		} else if strings.HasPrefix(args[i], "-") || host != "" {
			return errors.New("usage: hctl hue pair [ip] [--wait <seconds>]")
		} else {
			host = args[i]
		}
	}
	if host == "" {
		var err error
		if host, err = discover(ctx); err != nil {
			return err
		}
	}
	fmt.Fprintf(os.Stderr, "Press the round link button on the Hue bridge (%s). Waiting up to %ds...\n", host, wait)
	deadline := time.Now().Add(time.Duration(wait) * time.Second)
	pin := ""
	for {
		cfg, err := pairOnce(ctx, host, pin)
		if err == nil {
			if err := config.Save("hue", cfg); err != nil {
				return err
			}
			c, err := syncWith(ctx, cfg)
			if err != nil {
				return fmt.Errorf("paired, but sync failed: %w", err)
			}
			cfg.BridgeID = c.BridgeID
			if err := config.Save("hue", cfg); err != nil {
				return err
			}
			if asJSON {
				return output.PrintJSON(os.Stdout, map[string]any{"paired": true, "host": host, "bridge_id": c.BridgeID})
			}
			fmt.Printf("Paired with %s: %d rooms/zones, %d lights, %d scenes.\n", host, len(c.Rooms), len(c.Lights), len(c.Scenes))
			return nil
		}
		if !errors.Is(err, errLinkButton) || time.Now().After(deadline) {
			return err
		}
		pin = cfg.CertSHA256 // the bridge must not change while we wait
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

func runList(ctx context.Context, cmd string, args []string, asJSON bool) error {
	c, err := Sync(ctx)
	if err != nil {
		return err
	}
	room := ""
	if len(args) > 0 {
		if cmd != "lights" && cmd != "list" && cmd != "scenes" {
			return fmt.Errorf("usage: hctl hue %s", cmd)
		}
		t, err := c.resolve(strings.Join(args, " "), "room")
		if err != nil {
			return err
		}
		room = t.Name
	}
	switch cmd {
	case "sync":
		if asJSON {
			return output.PrintJSON(os.Stdout, c)
		}
		fmt.Printf("Synced %d rooms/zones, %d lights, %d scenes, %d sensors.\n", len(c.Rooms), len(c.Lights), len(c.Scenes), len(c.Sensors))
	case "status", "rooms":
		return printTargets(c.Rooms, asJSON)
	case "lights", "list":
		lights := []Target{}
		for _, l := range c.Lights {
			if room == "" || l.Room == room {
				lights = append(lights, l)
			}
		}
		return printTargets(lights, asJSON)
	case "scenes":
		scenes := c.Scenes
		if room != "" {
			scenes = append([]Scene{}, c.scenesIn(room)...)
		}
		if asJSON {
			return output.PrintJSON(os.Stdout, scenes)
		}
		var rows [][]string
		for _, s := range scenes {
			rows = append(rows, []string{s.Room, s.Slug, s.Name})
		}
		output.Table(os.Stdout, []string{"ROOM", "SCENE", "NAME"}, rows)
	case "sensors":
		if asJSON {
			return output.PrintJSON(os.Stdout, c.Sensors)
		}
		var rows [][]string
		for _, s := range c.Sensors {
			motion, temp, bat := "-", "-", "-"
			if s.Motion != nil {
				motion = "no"
				if *s.Motion {
					motion = "yes"
				}
			}
			if s.Temperature != nil {
				temp = fmt.Sprintf("%.1f°C", *s.Temperature)
			}
			if s.Battery != nil {
				bat = fmt.Sprintf("%d%%", *s.Battery)
			}
			rows = append(rows, []string{s.Slug, s.Room, motion, temp, bat})
		}
		output.Table(os.Stdout, []string{"SENSOR", "ROOM", "MOTION", "TEMP", "BATTERY"}, rows)
	}
	return nil
}

func printTargets(ts []Target, asJSON bool) error {
	if asJSON {
		return output.PrintJSON(os.Stdout, ts)
	}
	rows := make([][]string, 0, len(ts))
	for _, t := range ts {
		state := "off"
		if t.On {
			state = fmt.Sprintf("%.0f%%", t.Brightness)
		}
		rows = append(rows, []string{t.Slug, t.Name, t.Kind, t.Room, state})
	}
	output.Table(os.Stdout, []string{"SLUG", "NAME", "KIND", "ROOM", "STATE"}, rows)
	return nil
}

// lightBody translates "on", "off", "40", "+10" or "-10" to a CLIP v2 light update.
func lightBody(value string) (map[string]any, error) {
	on := func(v bool) map[string]any { return map[string]any{"on": map[string]any{"on": v}} }
	switch strings.ToLower(value) {
	case "on":
		return on(true), nil
	case "off":
		return on(false), nil
	}
	n, err := strconv.ParseFloat(strings.TrimSuffix(value, "%"), 64)
	if err != nil || math.IsNaN(n) || n < -100 || n > 100 {
		return nil, fmt.Errorf("invalid value %q (use on, off, 0-100, +N or -N)", value)
	}
	if strings.HasPrefix(value, "+") || strings.HasPrefix(value, "-") {
		body, action := map[string]any{}, "down"
		if n >= 0 {
			body, action = on(true), "up"
		}
		body["dimming_delta"] = map[string]any{"action": action, "brightness_delta": math.Abs(n)}
		return body, nil
	}
	if n == 0 {
		return on(false), nil
	}
	body := on(true)
	body["dimming"] = map[string]any{"brightness": n}
	return body, nil
}

func put(ctx context.Context, t Target, body map[string]any) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	path := "/grouped_light/"
	if t.Kind == "light" {
		path = "/light/"
	}
	return call(ctx, cfg, http.MethodPut, path+t.ID, body, nil)
}

// lookup resolves from the cache for speed, and from the bridge when that fails.
func lookup(ctx context.Context, find func(Cache) error) error {
	if !IsConfigured() {
		return errNotPaired
	}
	if c, err := LoadCache(); err == nil && find(c) == nil {
		return nil
	}
	c, err := Sync(ctx)
	if err != nil {
		return err
	}
	return find(c)
}

func runChange(ctx context.Context, kind, query, value string, asJSON bool) error {
	toggle := strings.EqualFold(value, "toggle")
	var body map[string]any
	if !toggle {
		var err error
		if body, err = lightBody(value); err != nil {
			return err
		}
	}
	var t Target
	find := func(c Cache) (err error) { t, err = c.resolve(query, kind); return err }
	if toggle { // needs live state
		c, err := Sync(ctx)
		if err != nil {
			return err
		}
		if err := find(c); err != nil {
			return err
		}
		value = "on"
		if t.On {
			value = "off"
		}
		body, _ = lightBody(value)
	} else if err := lookup(ctx, find); err != nil {
		return err
	}
	if err := put(ctx, t, body); err != nil {
		return err
	}
	return report(t, value, asJSON)
}

func runColor(ctx context.Context, cmd, query, value string, asJSON bool) error {
	body, _ := lightBody("on")
	if cmd == "temp" {
		k, err := strconv.Atoi(strings.TrimSuffix(strings.ToLower(value), "k"))
		if err != nil || k < 2000 || k > 6500 {
			return fmt.Errorf("invalid color temperature %q (use 2000-6500 kelvin)", value)
		}
		mirek := min(max(int(math.Round(1e6/float64(k))), 153), 500)
		body["color_temperature"] = map[string]any{"mirek": mirek}
	} else {
		x, y, err := hexToXY(value)
		if err != nil {
			return err
		}
		body["color"] = map[string]any{"xy": map[string]any{"x": x, "y": y}}
	}
	var t Target
	if err := lookup(ctx, func(c Cache) (err error) { t, err = c.resolve(query, ""); return err }); err != nil {
		return err
	}
	if t.Kind == "light" && ((cmd == "temp" && !t.ColorTemp) || (cmd == "color" && !t.Color)) {
		return fmt.Errorf("light %q does not support %s", t.Slug, cmd)
	}
	if err := put(ctx, t, body); err != nil {
		return err
	}
	return report(t, cmd+" "+value, asJSON)
}

func runScene(ctx context.Context, roomQuery, sceneQuery string, asJSON bool) error {
	var t Target
	var s Scene
	err := lookup(ctx, func(c Cache) (err error) {
		if t, err = c.resolve(roomQuery, "room"); err != nil {
			return err
		}
		s, err = pick("scene", sceneQuery, c.scenesIn(t.Name),
			func(s Scene) string { return s.Slug }, func(s Scene) string { return s.Name })
		return err
	})
	if err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	body := map[string]any{"recall": map[string]any{"action": "active"}}
	if err := call(ctx, cfg, http.MethodPut, "/scene/"+s.ID, body, nil); err != nil {
		return err
	}
	return report(t, "scene "+s.Name, asJSON)
}

func report(t Target, action string, asJSON bool) error {
	if asJSON {
		return output.PrintJSON(os.Stdout, map[string]any{"ok": true, "target": t.Slug, "kind": t.Kind, "action": action})
	}
	fmt.Printf("%s -> %s\n", t.Name, action)
	return nil
}

func Complete(args []string) {
	prefix := ""
	if len(args) > 0 {
		prefix = args[len(args)-1]
	}
	if len(args) <= 1 {
		complete.Print(os.Stdout, prefix, []complete.Candidate{
			{Value: "status", Desc: "Live state of rooms and zones"},
			{Value: "lights", Desc: "List lights"},
			{Value: "scenes", Desc: "List scenes"},
			{Value: "sensors", Desc: "Motion, temperature and battery"},
			{Value: "on", Desc: "Turn on"}, {Value: "off", Desc: "Turn off"}, {Value: "toggle", Desc: "Toggle"},
			{Value: "set", Desc: "Set brightness"},
			{Value: "temp", Desc: "Set white temperature in kelvin"},
			{Value: "color", Desc: "Set color as #rrggbb"},
			{Value: "scene", Desc: "Activate a scene"},
			{Value: "room", Desc: "Control a room"}, {Value: "light", Desc: "Control a light"},
			{Value: "sync", Desc: "Refresh the cache"}, {Value: "pair", Desc: "Pair with the bridge"},
		})
		return
	}
	c, err := LoadCache()
	if err != nil {
		return
	}
	var cands []complete.Candidate
	add := func(ts []Target) {
		for _, t := range ts {
			cands = append(cands, complete.Candidate{Value: t.Slug, Desc: t.Name + " (" + t.Kind + ")"})
		}
	}
	switch {
	case len(args) == 2:
		switch args[0] {
		case "on", "off", "toggle", "set", "temp", "color":
			cands = append(cands, complete.Candidate{Value: "all", Desc: "All lights"})
			add(c.Rooms)
			add(c.Lights)
		case "light":
			add(c.Lights)
		case "room", "scene", "scenes", "lights":
			add(c.Rooms)
		}
	case len(args) == 3 && args[0] == "scene":
		if t, err := c.resolve(args[1], "room"); err == nil {
			for _, s := range c.scenesIn(t.Name) {
				cands = append(cands, complete.Candidate{Value: s.Slug, Desc: s.Name})
			}
		}
	}
	complete.Print(os.Stdout, prefix, cands)
}
