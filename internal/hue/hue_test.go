package hue

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const sample = `{"errors":[],"data":[
{"id":"br","type":"bridge","bridge_id":"abc"},
{"id":"home","type":"bridge_home","services":[{"rid":"g0","rtype":"grouped_light"}]},
{"id":"r1","type":"room","metadata":{"name":"Küche"},"children":[{"rid":"d1","rtype":"device"}],"services":[{"rid":"g1","rtype":"grouped_light"}]},
{"id":"r2","type":"room","metadata":{"name":"Wohnzimmer"},"children":[{"rid":"d2","rtype":"device"},{"rid":"d3","rtype":"device"}],"services":[{"rid":"g2","rtype":"grouped_light"}]},
{"id":"g0","type":"grouped_light","on":{"on":true}},
{"id":"g1","type":"grouped_light","on":{"on":false},"dimming":{"brightness":0}},
{"id":"g2","type":"grouped_light","on":{"on":true},"dimming":{"brightness":41.7}},
{"id":"l1","type":"light","owner":{"rid":"d1","rtype":"device"},"metadata":{"name":"Decke"},"on":{"on":false}},
{"id":"l2","type":"light","owner":{"rid":"d2","rtype":"device"},"metadata":{"name":"Decke"},"on":{"on":true},"color":{}},
{"id":"s1","type":"scene","metadata":{"name":"Kino"},"group":{"rid":"r2","rtype":"room"}},
{"id":"s2","type":"scene","metadata":{"name":"Hell"},"group":{"rid":"r1","rtype":"room"}},
{"id":"d3","type":"device","metadata":{"name":"Melder"}},
{"id":"m1","type":"motion","owner":{"rid":"d3","rtype":"device"},"motion":{"motion":false,"motion_report":{"motion":true}}},
{"id":"t1","type":"temperature","owner":{"rid":"d3","rtype":"device"},"temperature":{"temperature":20.5}},
{"id":"p1","type":"device_power","owner":{"rid":"d3","rtype":"device"},"power_state":{"battery_level":80}}
]}`

type recorded struct{ method, path, body string }

func fakeBridge(t *testing.T) (host string, calls *[]recorded) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HCTL_CONFIG_DIR", home+"/config")
	t.Setenv("HCTL_CACHE_DIR", home+"/cache")
	calls = &[]recorded{}
	presses := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/api" {
			if presses++; presses == 1 {
				_, _ = io.WriteString(w, `[{"error":{"type":101,"description":"link button not pressed"}}]`)
				return
			}
			_, _ = io.WriteString(w, `[{"success":{"username":"key"}}]`)
			return
		}
		if r.Header.Get("hue-application-key") != "key" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, sample)
			return
		}
		*calls = append(*calls, recorded{r.Method, r.URL.Path, string(b)})
		_, _ = io.WriteString(w, `{"errors":[],"data":[]}`)
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "https://"), calls
}

func TestPairAndControl(t *testing.T) {
	host, calls := fakeBridge(t)
	ctx := context.Background()
	if err := Run(ctx, []string{"on", "all"}); err == nil {
		t.Fatal("expected an error before pairing")
	}
	if err := Run(ctx, []string{"pair", host}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ cmd, path, body string }{
		{"room wohnzimmer 30", "/grouped_light/g2", `{"dimming":{"brightness":30},"on":{"on":true}}`},
		{"on kueche", "/grouped_light/g1", `{"on":{"on":true}}`},
		{"toggle wohnzimmer", "/grouped_light/g2", `{"on":{"on":false}}`},
		{"off all", "/grouped_light/g0", `{"on":{"on":false}}`},
		{"set küche-decke 0", "/light/l1", `{"on":{"on":false}}`},
		{"set wohnzimmer -10", "/grouped_light/g2", `{"dimming_delta":{"action":"down","brightness_delta":10}}`},
		{"temp wohnzimmer 2700", "/grouped_light/g2", `{"color_temperature":{"mirek":370},"on":{"on":true}}`},
		{"scene wohnzimmer kino", "/scene/s1", `{"recall":{"action":"active"}}`},
	} {
		*calls = nil
		if err := Run(ctx, strings.Fields(tc.cmd)); err != nil {
			t.Errorf("%s: %v", tc.cmd, err)
			continue
		}
		if len(*calls) != 1 || (*calls)[0].path != "/clip/v2/resource"+tc.path || (*calls)[0].body != tc.body {
			t.Errorf("%s: got %+v", tc.cmd, *calls)
		}
	}
	*calls = nil
	for _, bad := range []string{"set wohnzimmer 101", "set wohnzimmer warm", "light decke on", "scene kueche kino", "on garage", "color kueche-decke #ff0000", "temp wohnzimmer 100"} {
		if err := Run(ctx, strings.Fields(bad)); err == nil {
			t.Errorf("%s: expected an error", bad)
		}
	}
	if len(*calls) != 0 {
		t.Errorf("invalid commands reached the bridge: %+v", *calls)
	}
}

func TestCertificatePin(t *testing.T) {
	host, _ := fakeBridge(t)
	err := call(context.Background(), Config{Host: host, AppKey: "key", CertSHA256: strings.Repeat("0", 64)}, http.MethodGet, "", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "certificate changed") {
		t.Fatalf("expected a pin failure, got %v", err)
	}
}

func TestBuild(t *testing.T) {
	var env struct {
		Data []resource `json:"data"`
	}
	if err := json.Unmarshal([]byte(sample), &env); err != nil {
		t.Fatal(err)
	}
	c := build(env.Data)
	if len(c.Rooms) != 2 || len(c.Lights) != 2 || len(c.Scenes) != 2 || len(c.Sensors) != 1 {
		t.Fatalf("unexpected cache: %+v", c)
	}
	s := c.Sensors[0]
	if s.Room != "Wohnzimmer" || !*s.Motion || *s.Temperature != 20.5 || *s.Battery != 80 {
		t.Errorf("sensor: %+v", s)
	}
}

func TestHexToXY(t *testing.T) {
	x, y, err := hexToXY("#ff0000")
	if err != nil || math.Abs(x-0.64) > 0.001 || math.Abs(y-0.33) > 0.001 {
		t.Errorf("red = %v,%v,%v", x, y, err)
	}
	for _, bad := range []string{"", "red", "#12345", "#zzzzzz", "#000000"} {
		if _, _, err := hexToXY(bad); err == nil {
			t.Errorf("%q: expected an error", bad)
		}
	}
}
