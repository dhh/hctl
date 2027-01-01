package myq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/dhh/hctl/internal/complete"
	"github.com/dhh/hctl/internal/config"
	"github.com/dhh/hctl/internal/output"
)

const (
	serviceName = "myq"
	// Standard HomeKit Garage Door Opener service & characteristic UUID short prefixes.
	uuidGarageDoorService = "41"
	uuidAccessoryInfo     = "3E"
	uuidCurrentDoorState  = "E"
	uuidTargetDoorState   = "32"
	uuidObstruction       = "24"
	uuidName              = "23"
	uuidSerial            = "30"
	uuidModel             = "21"
)

// PairingConfig stores the local HomeKit HAP pairing credentials & discovered doors.
type PairingConfig struct {
	AccessoryPairingID string `json:"AccessoryPairingID"`
	AccessoryLTPK      string `json:"AccessoryLTPK"`
	IOSPairingID       string `json:"iOSPairingId"`
	IOSDeviceLTSK      string `json:"iOSDeviceLTSK"`
	IOSDeviceLTPK      string `json:"iOSDeviceLTPK"`
	AccessoryIP        string `json:"AccessoryIP"`
	AccessoryPort      int    `json:"AccessoryPort"`
	Doors              []Door `json:"doors,omitempty"`
}

type Door struct {
	AID           int    `json:"aid"`
	Name          string `json:"name"`
	Slug          string `json:"slug"`
	Serial        string `json:"serial,omitempty"`
	Model         string `json:"model,omitempty"`
	CurrentIID    int    `json:"current_iid"`
	TargetIID     int    `json:"target_iid"`
	ObstructionID int    `json:"obstruction_iid,omitempty"`
}

type DoorStatus struct {
	AID         int    `json:"aid"`
	Name        string `json:"name"`
	Slug        string `json:"slug"`
	Serial      string `json:"serial,omitempty"`
	State       string `json:"state"`  // open, closed, opening, closing, stopped
	Target      string `json:"target"` // open, closed
	Obstruction bool   `json:"obstruction"`
	Online      bool   `json:"online"`
	Error       string `json:"error,omitempty"`
}

func IsConfigured() bool {
	cfg, err := LoadConfig()
	return err == nil && cfg.AccessoryIP != "" && cfg.AccessoryLTPK != "" && cfg.IOSDeviceLTSK != ""
}

func LoadConfig() (PairingConfig, error) {
	var cfg PairingConfig
	if err := config.Load(serviceName, &cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func SaveConfig(cfg PairingConfig) error {
	return config.Save(serviceName, cfg)
}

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
	case "pair", "login":
		return runPair(ctx, args[1:], asJSON)
	case "sync":
		return runSync(ctx, asJSON)
	case "rename":
		return runRename(args[1:], asJSON)
	case "list", "ls":
		return runList(asJSON)
	case "status":
		return runStatus(ctx, args[1:], asJSON)
	case "open", "close":
		return runSetDoor(ctx, args[0], args[1:], asJSON)
	default:
		return fmt.Errorf("unknown myq command %q (run 'hctl myq help')", args[0])
	}
}

func printUsage() {
	fmt.Print(`myq — LiftMaster / Chamberlain MyQ Home Bridge (local HomeKit HAP)

Usage:
  hctl myq pair --host <ip> --pin XXX-XX-XXX [--port 80]   Pair with an unpaired 819LMB bridge
  hctl myq sync [--json]                                   Discover garage doors on the bridge
  hctl myq rename <door-slug> <new-name>                   Give a door a friendly name
  hctl myq list [--json]                                   List cached garage doors
  hctl myq status [door] [--json]                          Live door state (open/closed/opening/closing)
  hctl myq open <door> [--json]                            Open a garage door
  hctl myq close <door> [--json]                           Close a garage door
`)
}

func shortUUID(u string) string {
	u = strings.ToUpper(strings.TrimSpace(u))
	if idx := strings.IndexByte(u, '-'); idx > 0 {
		u = u[:idx]
	}
	u = strings.TrimLeft(u, "0")
	if u == "" {
		return "0"
	}
	return u
}

func doorStateString(v int) string {
	switch v {
	case 0:
		return "open"
	case 1:
		return "closed"
	case 2:
		return "opening"
	case 3:
		return "closing"
	case 4:
		return "stopped"
	default:
		return fmt.Sprintf("unknown(%d)", v)
	}
}

func targetStateString(v int) string {
	if v == 0 {
		return "open"
	}
	return "closed"
}

type hapAccessoriesResp struct {
	Accessories []struct {
		AID      int `json:"aid"`
		Services []struct {
			Type            string `json:"type"`
			IID             int    `json:"iid"`
			Characteristics []struct {
				IID   int    `json:"iid"`
				Type  string `json:"type"`
				Value any    `json:"value"`
			} `json:"characteristics"`
		} `json:"services"`
	} `json:"accessories"`
}

func discoverDoors(sess *hapSession, existing []Door) ([]Door, error) {
	var resp hapAccessoriesResp
	code, raw, err := sess.doJSON(http.MethodGet, "/accessories", nil, &resp)
	if err != nil {
		return nil, fmt.Errorf("fetch accessories: %w", err)
	}
	if code != 200 {
		return nil, fmt.Errorf("GET /accessories http %d: %s", code, string(raw))
	}

	byAID := map[int]Door{}
	for _, d := range existing {
		byAID[d.AID] = d
	}

	var doors []Door
	for _, acc := range resp.Accessories {
		var name, serial, model string
		var curIID, tgtIID, obsIID int
		hasGarage := false
		for _, svc := range acc.Services {
			su := shortUUID(svc.Type)
			if su == uuidAccessoryInfo {
				for _, ch := range svc.Characteristics {
					switch shortUUID(ch.Type) {
					case uuidName:
						if s, ok := ch.Value.(string); ok && name == "" {
							name = s
						}
					case uuidSerial:
						if s, ok := ch.Value.(string); ok {
							serial = s
						}
					case uuidModel:
						if s, ok := ch.Value.(string); ok {
							model = s
						}
					}
				}
			}
			if su == uuidGarageDoorService {
				hasGarage = true
				for _, ch := range svc.Characteristics {
					switch shortUUID(ch.Type) {
					case uuidCurrentDoorState:
						curIID = ch.IID
					case uuidTargetDoorState:
						tgtIID = ch.IID
					case uuidObstruction:
						obsIID = ch.IID
					case uuidName:
						if s, ok := ch.Value.(string); ok && s != "" {
							name = s
						}
					}
				}
			}
		}
		if !hasGarage || curIID == 0 || tgtIID == 0 {
			continue
		}
		if prev, ok := byAID[acc.AID]; ok && prev.Name != "" {
			name = prev.Name
		}
		if name == "" {
			name = fmt.Sprintf("Garage Door %d", len(doors)+1)
		}
		doors = append(doors, Door{
			AID:           acc.AID,
			Name:          name,
			Slug:          output.Slug(name),
			Serial:        serial,
			Model:         model,
			CurrentIID:    curIID,
			TargetIID:     tgtIID,
			ObstructionID: obsIID,
		})
	}

	// Disambiguate duplicate names/slugs (e.g., two openers both named "Garage Door").
	counts := map[string]int{}
	for _, d := range doors {
		counts[d.Slug]++
	}
	seen := map[string]int{}
	for i := range doors {
		if counts[doors[i].Slug] > 1 {
			seen[doors[i].Slug]++
			n := seen[doors[i].Slug]
			doors[i].Name = fmt.Sprintf("%s %d", doors[i].Name, n)
			doors[i].Slug = output.Slug(doors[i].Name)
		}
	}
	sort.Slice(doors, func(i, j int) bool { return doors[i].AID < doors[j].AID })
	return doors, nil
}

func Sync(ctx context.Context) ([]Door, error) {
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}
	sess, err := pairVerify(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer sess.Close()
	doors, err := discoverDoors(sess, cfg.Doors)
	if err != nil {
		return nil, err
	}
	cfg.Doors = doors
	if err := SaveConfig(cfg); err != nil {
		return nil, err
	}
	return doors, nil
}

func runPair(ctx context.Context, args []string, asJSON bool) error {
	var host, pin string
	port := 80
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--host":
			if i+1 < len(args) {
				host = args[i+1]
				i++
			}
		case "--pin":
			if i+1 < len(args) {
				pin = args[i+1]
				i++
			}
		case "--port":
			if i+1 < len(args) {
				if p, err := strconv.Atoi(args[i+1]); err == nil {
					port = p
				}
				i++
			}
		}
	}
	var err error
	if host == "" {
		if host, err = config.PromptLine("MyQ Home Bridge IP address", ""); err != nil {
			return err
		}
	}
	if pin == "" {
		if pin, err = config.PromptLine("HomeKit setup code (XXX-XX-XXX)", ""); err != nil {
			return err
		}
	}
	if host == "" || pin == "" {
		return errors.New("usage: hctl myq pair --host <ip> --pin XXX-XX-XXX")
	}
	cfg, err := pairSetup(ctx, host, port, pin)
	if err != nil {
		return err
	}
	if err := SaveConfig(cfg); err != nil {
		return err
	}
	doors, err := Sync(ctx)
	if err != nil {
		return fmt.Errorf("paired, but door discovery failed: %w", err)
	}
	if asJSON {
		return output.PrintJSON(os.Stdout, map[string]any{"paired": true, "ip": cfg.AccessoryIP, "doors": doors})
	}
	fmt.Printf("Paired MyQ Home Bridge (%s) — found %d door(s).\n", cfg.AccessoryIP, len(doors))
	return printDoors(doors)
}

func runSync(ctx context.Context, asJSON bool) error {
	doors, err := Sync(ctx)
	if err != nil {
		return err
	}
	if asJSON {
		return output.PrintJSON(os.Stdout, doors)
	}
	return printDoors(doors)
}

func runRename(args []string, asJSON bool) error {
	if len(args) < 2 {
		return errors.New("usage: hctl myq rename <door-slug> <new-name>")
	}
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	q := output.Slug(args[0])
	newName := strings.TrimSpace(strings.Join(args[1:], " "))
	found := false
	for i := range cfg.Doors {
		if cfg.Doors[i].Slug == q || strconv.Itoa(cfg.Doors[i].AID) == args[0] || strings.EqualFold(cfg.Doors[i].Serial, args[0]) {
			cfg.Doors[i].Name = newName
			cfg.Doors[i].Slug = output.Slug(newName)
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("no MyQ door matching %q", args[0])
	}
	if err := SaveConfig(cfg); err != nil {
		return err
	}
	if asJSON {
		return output.PrintJSON(os.Stdout, cfg.Doors)
	}
	return printDoors(cfg.Doors)
}

func runList(asJSON bool) error {
	cfg, err := LoadConfig()
	if err != nil {
		return errors.New("MyQ not paired (run 'hctl myq pair')")
	}
	if asJSON {
		return output.PrintJSON(os.Stdout, cfg.Doors)
	}
	return printDoors(cfg.Doors)
}

func printDoors(doors []Door) error {
	rows := make([][]string, 0, len(doors))
	for _, d := range doors {
		rows = append(rows, []string{strconv.Itoa(d.AID), d.Slug, d.Name, d.Serial})
	}
	output.Table(os.Stdout, []string{"AID", "SLUG", "NAME", "SERIAL"}, rows)
	return nil
}

func asInt(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		return int(n), true
	case int:
		return n, true
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return int(i), true
		}
	}
	return 0, false
}

// FetchAll returns live states for every garage door on the paired MyQ bridge.
func FetchAll(ctx context.Context) ([]DoorStatus, error) {
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}
	sess, err := pairVerify(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer sess.Close()

	if len(cfg.Doors) == 0 {
		doors, err := discoverDoors(sess, nil)
		if err != nil {
			return nil, err
		}
		cfg.Doors = doors
		_ = SaveConfig(cfg)
	}
	var ids []string
	for _, d := range cfg.Doors {
		ids = append(ids, fmt.Sprintf("%d.%d", d.AID, d.CurrentIID), fmt.Sprintf("%d.%d", d.AID, d.TargetIID))
		if d.ObstructionID > 0 {
			ids = append(ids, fmt.Sprintf("%d.%d", d.AID, d.ObstructionID))
		}
	}
	var resp struct {
		Characteristics []struct {
			AID   int `json:"aid"`
			IID   int `json:"iid"`
			Value any `json:"value"`
		} `json:"characteristics"`
	}
	code, raw, err := sess.doJSON(http.MethodGet, "/characteristics?id="+strings.Join(ids, ","), nil, &resp)
	if err != nil {
		return nil, err
	}
	if code != 200 {
		return nil, fmt.Errorf("GET /characteristics http %d: %s", code, string(raw))
	}
	vals := map[string]any{}
	for _, c := range resp.Characteristics {
		vals[fmt.Sprintf("%d.%d", c.AID, c.IID)] = c.Value
	}

	out := make([]DoorStatus, 0, len(cfg.Doors))
	for _, d := range cfg.Doors {
		st := DoorStatus{
			AID:    d.AID,
			Name:   d.Name,
			Slug:   d.Slug,
			Serial: d.Serial,
			Online: true,
		}
		if cur, ok := asInt(vals[fmt.Sprintf("%d.%d", d.AID, d.CurrentIID)]); ok {
			st.State = doorStateString(cur)
		}
		if tgt, ok := asInt(vals[fmt.Sprintf("%d.%d", d.AID, d.TargetIID)]); ok {
			st.Target = targetStateString(tgt)
		}
		if d.ObstructionID > 0 {
			if b, ok := vals[fmt.Sprintf("%d.%d", d.AID, d.ObstructionID)].(bool); ok {
				st.Obstruction = b
			}
		}
		out = append(out, st)
	}
	return out, nil
}

func resolveDoor(doors []Door, query string) (Door, error) {
	if len(doors) == 0 {
		return Door{}, errors.New("no MyQ doors configured (run 'hctl myq sync')")
	}
	if query == "" {
		if len(doors) == 1 {
			return doors[0], nil
		}
		var slugs []string
		for _, d := range doors {
			slugs = append(slugs, d.Slug)
		}
		return Door{}, fmt.Errorf("specify which door (%s)", strings.Join(slugs, ", "))
	}
	q := output.Slug(query)
	var matches []Door
	for _, d := range doors {
		if d.Slug == q || strconv.Itoa(d.AID) == query || strings.EqualFold(d.Serial, query) {
			return d, nil
		}
		if strings.Contains(d.Slug, q) {
			matches = append(matches, d)
		}
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) > 1 {
		var slugs []string
		for _, d := range matches {
			slugs = append(slugs, d.Slug)
		}
		return Door{}, fmt.Errorf("ambiguous door %q matches: %s", query, strings.Join(slugs, ", "))
	}
	return Door{}, fmt.Errorf("no MyQ door matching %q", query)
}

func runStatus(ctx context.Context, args []string, asJSON bool) error {
	statuses, err := FetchAll(ctx)
	if err != nil {
		return err
	}
	if len(args) > 0 {
		q := output.Slug(strings.Join(args, " "))
		var filtered []DoorStatus
		for _, s := range statuses {
			if s.Slug == q || strconv.Itoa(s.AID) == args[0] || strings.Contains(s.Slug, q) {
				filtered = append(filtered, s)
			}
		}
		if len(filtered) == 0 {
			return fmt.Errorf("no MyQ door matching %q", strings.Join(args, " "))
		}
		statuses = filtered
	}
	if asJSON {
		return output.PrintJSON(os.Stdout, statuses)
	}
	rows := make([][]string, 0, len(statuses))
	for _, s := range statuses {
		obs := "no"
		if s.Obstruction {
			obs = "YES"
		}
		rows = append(rows, []string{s.Slug, s.Name, s.State, s.Target, obs, s.Serial})
	}
	output.Table(os.Stdout, []string{"SLUG", "NAME", "STATE", "TARGET", "OBSTRUCTION", "SERIAL"}, rows)
	return nil
}

func runSetDoor(ctx context.Context, action string, args []string, asJSON bool) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	door, err := resolveDoor(cfg.Doors, strings.Join(args, " "))
	if err != nil {
		return err
	}
	targetVal := 1 // closed
	if action == "open" {
		targetVal = 0
	}
	sess, err := pairVerify(ctx, cfg)
	if err != nil {
		return err
	}
	defer sess.Close()
	payload := map[string]any{
		"characteristics": []map[string]any{
			{"aid": door.AID, "iid": door.TargetIID, "value": targetVal},
		},
	}
	code, raw, err := sess.doJSON(http.MethodPut, "/characteristics", payload, nil)
	if err != nil {
		return err
	}
	if code != 204 && code != 200 {
		return fmt.Errorf("PUT /characteristics http %d: %s", code, string(raw))
	}
	if asJSON {
		return output.PrintJSON(os.Stdout, map[string]any{"door": door.Slug, "name": door.Name, "action": action})
	}
	fmt.Printf("%s -> %s\n", door.Name, action)
	return nil
}

func Complete(args []string) {
	prefix := ""
	if len(args) > 0 {
		prefix = args[len(args)-1]
	}
	if len(args) <= 1 {
		complete.Print(os.Stdout, prefix, []complete.Candidate{
			{Value: "status", Desc: "Live garage door state"},
			{Value: "open", Desc: "Open a garage door"},
			{Value: "close", Desc: "Close a garage door"},
			{Value: "list", Desc: "List cached doors"},
			{Value: "sync", Desc: "Discover doors on bridge"},
			{Value: "rename", Desc: "Rename a door"},
			{Value: "pair", Desc: "Pair with a MyQ Home Bridge"},
		})
		return
	}
	if cfg, err := LoadConfig(); err == nil {
		var cands []complete.Candidate
		for _, d := range cfg.Doors {
			cands = append(cands, complete.Candidate{Value: d.Slug, Desc: d.Name})
		}
		complete.Print(os.Stdout, prefix, cands)
	}
}
