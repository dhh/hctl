package ha

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"

	"github.com/dhh/hctl/internal/complete"
	"github.com/dhh/hctl/internal/output"
)

const usage = `hctl ha sync
hctl ha status [domain|entity_id]
hctl ha health
hctl ha verify <entity_id=state> ...
hctl ha on|off <light.*|switch.*|fan.*>
hctl ha run <scene.*|script.*>

Set HCTL_HA_URL and HCTL_HA_TOKEN. Writes require exact entity IDs in
HCTL_HA_CONTROL (comma-separated). All commands accept --json.`

func Run(ctx context.Context, args []string) error {
	return run(ctx, args, os.Stdout)
}

func run(ctx context.Context, args []string, out io.Writer) error {
	args, asJSON := output.ExtractJSONFlag(args)
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Fprintln(out, usage)
		return nil
	}
	if args[0] == "sync" && len(args) == 1 {
		if err := Sync(ctx); err != nil {
			return err
		}
		if asJSON {
			return output.PrintJSON(out, map[string]bool{"synced": true})
		}
		fmt.Fprintln(out, "Home Assistant inventory updated")
		return nil
	}
	c, err := newClient()
	if err != nil {
		return err
	}
	switch args[0] {
	case "verify":
		return c.verify(ctx, args[1:], out, asJSON)
	case "status", "health":
		if len(args) > 2 || (args[0] == "health" && len(args) != 1) {
			return errors.New(usage)
		}
		filter := ""
		if len(args) == 2 {
			filter = args[1]
		}
		states, err := c.states(ctx, filter)
		if err != nil {
			return err
		}
		if args[0] == "health" {
			states = c.issues(states)
		}
		if asJSON {
			return output.PrintJSON(out, states)
		}
		rows := make([][]string, 0, len(states))
		for _, s := range states {
			rows = append(rows, []string{s.ID, output.SanitizeLabel(s.Name), output.SanitizeLabel(s.State + " " + s.Unit), s.LastChanged})
		}
		output.Table(out, []string{"ENTITY", "NAME", "STATE", "LAST CHANGED"}, rows)
		return nil
	case "on", "off", "run":
		if len(args) != 2 || !c.control[args[1]] || !slices.Contains(actions(domain(args[1])), args[0]) {
			return errors.New("expected one compatible entity ID explicitly listed in HCTL_HA_CONTROL")
		}
		if err := c.call(ctx, args[0], args[1]); err != nil {
			return err
		}
		if asJSON {
			return output.PrintJSON(out, map[string]string{"entity_id": args[1], "action": args[0], "status": "accepted"})
		}
		fmt.Fprintf(out, "Accepted: %s %s\n", args[0], args[1])
		return nil
	}
	return errors.New(usage)
}

// A renamed or removed target disappears from /states entirely. Compare
// against the explicit control list so a broken routine remains visible.
func (c client) issues(states []State) []State {
	missing := maps.Clone(c.control)
	issues := []State{}
	for _, s := range states {
		delete(missing, s.ID)
		if s.State == "unavailable" || s.State == "unknown" {
			issues = append(issues, s)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(missing)) {
		issues = append(issues, State{Entity: Entity{ID: id}, State: "missing"})
	}
	return issues
}

func (c client) call(ctx context.Context, action, id string) error {
	service := "turn_on"
	if action == "off" {
		service = "turn_off"
	}
	payload, err := json.Marshal(map[string]string{"entity_id": id})
	if err != nil {
		return err
	}
	body, err := c.request(ctx, "services/"+domain(id)+"/"+service, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	defer body.Close()
	// Changed states may include unrelated entities. Never print them or
	// interpret an empty change set as failure (or a reason to retry).
	data, err := io.ReadAll(io.LimitReader(body, 8<<20))
	if err != nil || !json.Valid(data) || bytes.TrimSpace(data)[0] != '[' {
		return errors.New("unexpected Home Assistant response; check state before retrying")
	}
	return nil
}

func Complete(args []string) {
	prefix := ""
	if len(args) > 0 {
		prefix = args[len(args)-1]
	}
	if len(args) <= 1 {
		complete.Print(os.Stdout, prefix, []complete.Candidate{
			{Value: "sync", Desc: "Refresh entity names"},
			{Value: "status", Desc: "Read live states"},
			{Value: "verify", Desc: "Check expected states in one snapshot"},
			{Value: "health", Desc: "Unavailable, unknown and missing targets"},
			{Value: "on", Desc: "Turn on"},
			{Value: "off", Desc: "Turn off"},
			{Value: "run", Desc: "Start a script or activate a scene"},
		})
		return
	}
	if len(args) != 2 && args[0] != "verify" {
		return
	}
	c, err := newClient()
	if err != nil {
		return
	}
	var items []complete.Candidate
	if args[0] == "status" || args[0] == "verify" {
		entities, _ := LoadCache()
		for _, e := range entities {
			if args[0] == "verify" {
				items = append(items, complete.Candidate{Value: e.ID + "=", Desc: e.Name})
			} else {
				items = append(items, complete.Candidate{Value: e.ID, Desc: e.Name}, complete.Candidate{Value: domain(e.ID)})
			}
		}
	} else {
		for id := range c.control {
			if slices.Contains(actions(domain(id)), args[0]) {
				items = append(items, complete.Candidate{Value: id})
			}
		}
	}
	complete.Print(os.Stdout, prefix, items)
}
