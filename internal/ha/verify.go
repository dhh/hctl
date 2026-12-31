package ha

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/dhh/hctl/internal/output"
)

type check struct {
	ID       string  `json:"entity_id"`
	Expected string  `json:"expected"`
	Actual   *string `json:"actual"` // null if the entity is absent
	Match    bool    `json:"match"`
}

// verify compares a single snapshot in argument order. Never replay a script
// to compensate for a mismatch: it may be asynchronous or non-idempotent.
func (c client) verify(ctx context.Context, args []string, out io.Writer, asJSON bool) error {
	if len(args) == 0 {
		return errors.New("expected entity_id=state")
	}
	checks := make([]check, len(args))
	index := make(map[string]int, len(args))
	for i, arg := range args {
		id, expected, _ := strings.Cut(arg, "=")
		if !validID.MatchString(id) || !readable(domain(id)) || expected == "" {
			return errors.New("expected a supported entity_id=state")
		}
		if _, duplicate := index[id]; duplicate {
			return fmt.Errorf("duplicate entity %s", id)
		}
		index[id] = i
		checks[i] = check{ID: id, Expected: expected}
	}

	// /states also represents absent entities consistently for a single check.
	states, err := c.states(ctx, "")
	if err != nil {
		return err
	}
	for i := range states {
		s := &states[i]
		if j, ok := index[s.ID]; ok {
			checks[j].Actual = &s.State
			checks[j].Match = s.State == checks[j].Expected
		}
	}
	failed := 0
	for _, ch := range checks {
		if !ch.Match {
			failed++
		}
		if !asJSON {
			actual := "<missing>"
			if ch.Actual != nil {
				actual = *ch.Actual
			}
			fmt.Fprintf(out, "%s expected %q, got %q\n", ch.ID, ch.Expected, actual)
		}
	}
	if asJSON {
		if err := output.PrintJSON(out, checks); err != nil {
			return err
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d Home Assistant checks failed", failed, len(checks))
	}
	return nil
}
