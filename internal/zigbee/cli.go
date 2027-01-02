package zigbee

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/dhh/hctl/internal/complete"
	"github.com/dhh/hctl/internal/config"
	"github.com/dhh/hctl/internal/output"
)

func Run(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] == "__complete" {
		Complete(args[1:])
		return nil
	}
	args, asJSON := output.ExtractJSONFlag(args)
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printUsage()
		return nil
	}

	switch args[0] {
	case "setup":
		return runSetup(ctx, args[1:], asJSON)
	case "sync":
		list, err := Sync(ctx)
		if err != nil {
			return err
		}
		return printDevices(list, asJSON)
	case "list", "ls":
		list, err := cachedOrSync(ctx)
		if err != nil {
			return err
		}
		return printDevices(list, asJSON)
	case "status":
		return runStatus(ctx, args[1:], asJSON)
	case "on", "off", "toggle":
		if len(args) < 2 {
			return fmt.Errorf("usage: hctl zigbee %s <light|switch|group>", args[0])
		}
		target := strings.Join(args[1:], " ")
		if args[0] == "toggle" {
			return runSend(ctx, target, nil, asJSON)
		}
		return runSend(ctx, target, &command{State: strings.ToUpper(args[0])}, asJSON)
	case "set":
		if len(args) < 3 {
			return errors.New("usage: hctl zigbee set <light|group> <0-100>")
		}
		last := len(args) - 1
		level, err := strconv.Atoi(strings.TrimSuffix(args[last], "%"))
		if err != nil || level < 0 || level > 100 {
			return fmt.Errorf("invalid level %q (use 0-100)", args[last])
		}
		cmd := levelCommand(level)
		return runSend(ctx, strings.Join(args[1:last], " "), &cmd, asJSON)
	default:
		return fmt.Errorf("unknown zigbee command %q (run 'hctl zigbee help')", args[0])
	}
}

func printUsage() {
	fmt.Print(`zigbee — Zigbee lights, switches & groups via Zigbee2MQTT (local MQTT)

Usage:
  hctl zigbee setup [mqtt://host:1883] [--base-topic <topic>] [--username <user>] [--password <pass|op://...>]
  hctl zigbee sync [--json]                       Refresh devices & groups from Zigbee2MQTT
  hctl zigbee list [--json]                       List devices & groups
  hctl zigbee status [light|switch|group] [--json]  Ask devices for their live state
  hctl zigbee on|off|toggle <light|switch|group>
  hctl zigbee set <light|group> <0-100>           Dim to a level (0 turns off)
`)
}

func runSetup(ctx context.Context, args []string, asJSON bool) error {
	cfg := Config{Broker: defaultBroker, BaseTopic: defaultBaseTopic}
	for i := 0; i < len(args); i++ {
		var dst *string
		switch args[i] {
		case "--base-topic":
			dst = &cfg.BaseTopic
		case "--username":
			dst = &cfg.Username
		case "--password":
			dst = &cfg.Password
		default:
			if strings.HasPrefix(args[i], "-") {
				return fmt.Errorf("unknown flag %q", args[i])
			}
			cfg.Broker = args[i]
			continue
		}
		if i+1 >= len(args) {
			return fmt.Errorf("%s needs a value", args[i])
		}
		i++
		*dst = args[i]
	}
	cfg.BaseTopic = strings.Trim(cfg.BaseTopic, "/")
	if cfg.BaseTopic == "" || strings.ContainsAny(cfg.BaseTopic, "+#") {
		return errors.New("invalid base topic")
	}
	if cfg.Username != "" && cfg.Password == "" {
		pw, err := config.PromptPassword("MQTT password for " + cfg.Username)
		if err != nil {
			return err
		}
		cfg.Password = pw
	}

	// Only save settings that work.
	list, err := fetchDevices(ctx, cfg)
	if err != nil {
		return err
	}
	if err := config.Save(serviceName, cfg); err != nil {
		return err
	}
	if err := config.SaveCacheJSON(cacheName, list); err != nil {
		return err
	}
	return printDevices(list, asJSON)
}

func cachedOrSync(ctx context.Context) ([]Device, error) {
	if list, err := LoadDevices(); err == nil && len(list) > 0 {
		return list, nil
	}
	return Sync(ctx)
}

// runSend toggles the target when cmd is nil.
func runSend(ctx context.Context, target string, cmd *command, asJSON bool) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	list, err := cachedOrSync(ctx)
	if err != nil {
		return err
	}
	d, err := resolve(list, target)
	if err != nil {
		return err
	}
	if cmd != nil && cmd.Brightness != nil && !d.Dimmable {
		return fmt.Errorf("%s is not dimmable (use on or off)", d.Slug)
	}
	var st State
	if cmd == nil {
		st, err = Toggle(ctx, cfg, list, d)
	} else {
		st, err = Send(ctx, cfg, list, d, *cmd)
	}
	if err != nil {
		return err
	}
	if asJSON {
		return output.PrintJSON(os.Stdout, st)
	}
	fmt.Printf("%s: %s\n", st.Slug, st.label())
	if len(st.NoAnswer) > 0 {
		fmt.Printf("  not confirmed by %s\n", strings.Join(st.NoAnswer, ", "))
	}
	return nil
}

func runStatus(ctx context.Context, args []string, asJSON bool) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	list, err := cachedOrSync(ctx)
	if err != nil {
		return err
	}
	var targets []Device
	if len(args) > 0 {
		d, err := resolve(list, strings.Join(args, " "))
		if err != nil {
			return err
		}
		targets = []Device{d}
	} else {
		for _, d := range list {
			if d.controllable() {
				targets = append(targets, d)
			}
		}
	}
	states, err := Status(ctx, cfg, list, targets)
	if err != nil {
		return err
	}
	if asJSON {
		return output.PrintJSON(os.Stdout, states)
	}
	rows := make([][]string, 0, len(states))
	for _, st := range states {
		rows = append(rows, []string{st.Slug, st.Kind, st.label()})
	}
	output.Table(os.Stdout, []string{"SLUG", "KIND", "STATE"}, rows)
	return nil
}

func (st State) label() string {
	switch {
	case !st.Online:
		return "offline"
	case st.Brightness != nil:
		return fmt.Sprintf("%s %d%%", st.State, *st.Brightness)
	default:
		return st.State
	}
}

func printDevices(list []Device, asJSON bool) error {
	if asJSON {
		return output.PrintJSON(os.Stdout, list)
	}
	rows := make([][]string, 0, len(list))
	for _, d := range list {
		detail := d.Model
		if d.Kind == "group" {
			detail = strings.Join(d.Members, ", ")
		}
		rows = append(rows, []string{d.Slug, d.Kind, detail})
	}
	output.Table(os.Stdout, []string{"SLUG", "KIND", "MODEL / MEMBERS"}, rows)
	return nil
}

func Complete(args []string) {
	prefix := ""
	if len(args) > 0 {
		prefix = args[len(args)-1]
	}
	if len(args) <= 1 {
		complete.Print(os.Stdout, prefix, []complete.Candidate{
			{Value: "on", Desc: "Turn on"},
			{Value: "off", Desc: "Turn off"},
			{Value: "toggle", Desc: "Toggle"},
			{Value: "set", Desc: "Dim to 0-100"},
			{Value: "status", Desc: "Live state"},
			{Value: "list", Desc: "List devices & groups"},
			{Value: "sync", Desc: "Refresh from Zigbee2MQTT"},
			{Value: "setup", Desc: "Connect to the MQTT broker"},
		})
		return
	}
	if len(args) != 2 {
		return
	}
	switch args[0] {
	case "on", "off", "toggle", "set", "status":
		list, err := LoadDevices()
		if err != nil {
			return
		}
		var cands []complete.Candidate
		for _, d := range list {
			if d.controllable() && (args[0] != "set" || d.Dimmable) {
				cands = append(cands, complete.Candidate{Value: d.Slug, Desc: d.Kind})
			}
		}
		complete.Print(os.Stdout, prefix, cands)
	}
}
