package zigbee

import (
	"bufio"
	"context"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

const devicesJSON = `[
 {"ieee_address":"0x0","friendly_name":"Coordinator","type":"Coordinator"},
 {"ieee_address":"0x1","friendly_name":"office_desk","type":"Router","definition":{"model":"LED1","exposes":[{"type":"light","features":[{"property":"state"},{"property":"brightness"}]}]}},
 {"ieee_address":"0x2","friendly_name":"office_window","type":"Router","definition":{"model":"LED1","exposes":[{"type":"light","features":[{"property":"state"},{"property":"brightness"}]}]}},
 {"ieee_address":"0x3","friendly_name":"Coffee Plug","type":"Router","definition":{"model":"PLUG","exposes":[{"type":"switch","features":[{"property":"state"}]}]}},
 {"ieee_address":"0x4","friendly_name":"office_motion","type":"EndDevice","definition":{"model":"PIR","exposes":[{"type":"binary","property":"occupancy"}]}},
 {"ieee_address":"0x5","friendly_name":"two_gang","type":"Router","definition":{"model":"SW2","exposes":[{"type":"switch","features":[{"property":"state_left"}]}]}},
 {"ieee_address":"0x6","friendly_name":"retired","type":"Router","disabled":true,"definition":{"model":"LED1","exposes":[]}},
 {"ieee_address":"0x7","friendly_name":"unknown","type":"Router","definition":null}
]`

const groupsJSON = `[{"friendly_name":"office","members":[{"ieee_address":"0x1"},{"ieee_address":"0x2"}]},{"friendly_name":"køkken","members":[{"ieee_address":"0x3"}]},{"friendly_name":"empty","members":[]},{"friendly_name":"sensors","members":[{"ieee_address":"0x4"}]}]`

func testDevices(t *testing.T) []Device {
	t.Helper()
	list, err := parseBridge([]byte(devicesJSON), []byte(groupsJSON))
	if err != nil {
		t.Fatal(err)
	}
	return list
}

func TestParseBridge(t *testing.T) {
	want := []Device{
		{Name: "Coffee Plug", Slug: "coffee-plug", Kind: "switch", Model: "PLUG"},
		{Name: "køkken", Slug: "køkken", Kind: "group", Members: []string{"coffee-plug"}},
		{Name: "office", Slug: "office", Kind: "group", Dimmable: true, Members: []string{"office-desk", "office-window"}},
		{Name: "office_desk", Slug: "office-desk", Kind: "light", Model: "LED1", Dimmable: true},
		{Name: "office_motion", Slug: "office-motion", Kind: "other", Model: "PIR"},
		{Name: "office_window", Slug: "office-window", Kind: "light", Model: "LED1", Dimmable: true},
		{Name: "two_gang", Slug: "two-gang", Kind: "other", Model: "SW2"},
	}
	if got := testDevices(t); !reflect.DeepEqual(got, want) {
		t.Fatalf("parseBridge:\n got %+v\nwant %+v", got, want)
	}
}

func TestResolve(t *testing.T) {
	list := testDevices(t)
	for query, want := range map[string]string{"office": "office", "desk": "office-desk", "Office Window": "office-window", "KØKKEN": "køkken"} {
		if d, err := resolve(list, query); err != nil || d.Slug != want {
			t.Errorf("resolve(%q) = %q, %v; want %q", query, d.Slug, err, want)
		}
	}
	for query, want := range map[string]string{"offic": "ambiguous", "office-motion": "no zigbee", "": "no zigbee"} {
		if _, err := resolve(list, query); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("resolve(%q) error = %v; want %q", query, err, want)
		}
	}
}

func TestLevelRoundTrip(t *testing.T) {
	d := Device{Dimmable: true}
	for p := 1; p <= 100; p++ {
		cmd := levelCommand(p)
		b := float64(*cmd.Brightness)
		if b < 1 || b > maxBrightness {
			t.Fatalf("level %d gave brightness %v", p, b)
		}
		if got := *d.state(report{State: "ON", Brightness: &b}).Brightness; got != p {
			t.Errorf("level %d reads back as %d", p, got)
		}
	}
	if cmd := levelCommand(0); cmd.State != "OFF" || cmd.Brightness != nil {
		t.Errorf("level 0 = %+v, want OFF", cmd)
	}
}

func TestParseBroker(t *testing.T) {
	for in, want := range map[string]string{"mqtt://hub": "hub:1883", "mqtts://hub": "hub:8883", "mqtt://[::1]:1999": "[::1]:1999"} {
		if addr, _, err := parseBroker(in); err != nil || addr != want {
			t.Errorf("parseBroker(%q) = %q, %v; want %q", in, addr, err, want)
		}
	}
	for _, in := range []string{"hub", "hub:1883", "http://hub", "mqtt://user:pw@hub"} {
		if _, _, err := parseBroker(in); err == nil {
			t.Errorf("parseBroker(%q) should fail", in)
		}
	}
}

// fakeBroker accepts sessions and answers each publish with the messages reply returns.
// Subscribing to a topic in retained delivers that message before the SUBACK.
func fakeBroker(t *testing.T, connack byte, retained map[string]string, reply func(topic, payload string) []message) Config {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				c := &mqttClient{conn: conn, r: bufio.NewReader(conn)}
				send := func(typ byte, m message) { _ = c.write(typ, append(appendString(nil, m.topic), m.payload...)) }
				for {
					typ, body, err := c.read()
					if err != nil {
						return
					}
					switch typ & 0xF0 {
					case pktConnect:
						_ = c.write(pktConnack, []byte{0, connack})
					case pktSubscribe & 0xF0:
						ack := body[:2:2]
						for rest := body[2:]; len(rest) > 0; {
							n := int(rest[0])<<8 | int(rest[1])
							topic := string(rest[2 : 2+n])
							rest = rest[3+n:]
							ack = append(ack, 0)
							if p, ok := retained[topic]; ok {
								send(pktPublish|1, message{topic: topic, payload: []byte(p)})
							}
						}
						_ = c.write(pktSuback, ack)
					case pktPublish:
						m, _ := parsePublish(typ, body)
						for _, out := range reply(m.topic, string(m.payload)) {
							send(pktPublish, out)
						}
					case pktDisconnect:
						return
					}
				}
			}()
		}
	}()
	return Config{Broker: "mqtt://" + ln.Addr().String(), BaseTopic: "z2m"}
}

func shortTimeout(t *testing.T) {
	old := replyTimeout
	replyTimeout = 300 * time.Millisecond
	t.Cleanup(func() { replyTimeout = old })
}

func TestFetchDevices(t *testing.T) {
	// Pad the device list so its length needs several bytes in the MQTT header.
	big := devicesJSON + strings.Repeat(" ", 200_000)
	cfg := fakeBroker(t, 0, map[string]string{"z2m/bridge/devices": big, "z2m/bridge/groups": groupsJSON}, nil)
	list, err := fetchDevices(context.Background(), cfg)
	if err != nil || !reflect.DeepEqual(list, testDevices(t)) {
		t.Fatalf("fetchDevices = %+v, %v", list, err)
	}

	shortTimeout(t)
	cfg.BaseTopic = "wrong"
	if _, err := fetchDevices(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), "base topic") {
		t.Errorf("wrong base topic error = %v", err)
	}
	cfg = fakeBroker(t, 5, nil, nil)
	if _, err := fetchDevices(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), "username or password") {
		t.Errorf("rejected login error = %v", err)
	}
}

func TestSendWaitsForMatchingState(t *testing.T) {
	desk := Device{Name: "office_desk", Slug: "office-desk", Kind: "light", Dimmable: true}
	cfg := fakeBroker(t, 0, map[string]string{"z2m/office_desk": `{"state":"ON","brightness":102}`}, func(topic, payload string) []message {
		if topic != "z2m/office_desk/set" || payload != `{"state":"ON","brightness":102}` {
			t.Errorf("unexpected publish %s %s", topic, payload)
		}
		return []message{
			{topic: "z2m/office_desk", payload: []byte(`{"linkquality":90}`)},
			{topic: "z2m/office_desk", payload: []byte(`{"state":"ON","brightness":254}`)},
			{topic: "z2m/office_desk", payload: []byte(`{"state":"ON","brightness":101}`)},
		}
	})
	st, err := Send(context.Background(), cfg, nil, desk, levelCommand(40))
	if err != nil || st.State != "on" || st.Brightness == nil || *st.Brightness != 40 {
		t.Fatalf("Send = %+v, %v", st, err)
	}
}

func TestSendFailsWithoutConfirmation(t *testing.T) {
	shortTimeout(t)
	desk := Device{Name: "office_desk", Slug: "office-desk", Kind: "light"}
	// The retained state already matches, but predates the command.
	cfg := fakeBroker(t, 0, map[string]string{"z2m/office_desk": `{"state":"OFF"}`}, func(string, string) []message { return nil })
	if _, err := Send(context.Background(), cfg, nil, desk, command{State: "OFF"}); err == nil || !strings.Contains(err.Error(), "did not confirm") {
		t.Fatalf("Send error = %v", err)
	}
}

func TestStatusMarksSilentDevicesOffline(t *testing.T) {
	shortTimeout(t)
	list := testDevices(t)
	cfg := fakeBroker(t, 0, nil, func(topic, _ string) []message {
		if topic == "z2m/office_desk/get" {
			return []message{{topic: "z2m/office_desk", payload: []byte(`{"state":"ON","brightness":127}`)}}
		}
		return nil
	})
	office, _ := resolve(list, "office")
	window, _ := resolve(list, "office-window")
	got, err := Status(context.Background(), cfg, list, []Device{office, window})
	if err != nil {
		t.Fatal(err)
	}
	half := 50
	want := []State{
		{Name: "office", Slug: "office", Kind: "group", Online: true, State: "on", Brightness: &half},
		{Name: "office_window", Slug: "office-window", Kind: "light"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Status:\n got %+v\nwant %+v", got, want)
	}
}

func TestWatchReportsChangesAndSilence(t *testing.T) {
	shortTimeout(t)
	old := pingInterval
	pingInterval = 20 * time.Millisecond // the fake broker must tolerate pings mid-stream
	t.Cleanup(func() { pingInterval = old })

	retained := map[string]string{"z2m/bridge/devices": devicesJSON, "z2m/office_desk": `{"state":"OFF"}`}
	cfg := fakeBroker(t, 0, retained, func(topic, _ string) []message {
		if topic != "z2m/office_desk/get" {
			return nil
		}
		return []message{{topic: "z2m/office_desk", payload: []byte(`{"state":"ON","brightness":254}`)}}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := map[string]State{}
	err := Watch(ctx, cfg, testDevices(t), func(st State) {
		if got[st.Slug] = st; len(got) == 3 {
			cancel()
		}
	})
	if err != context.Canceled {
		t.Fatalf("Watch = %v", err)
	}
	if st := got["office-desk"]; !st.Online || st.Level() != 100 {
		t.Errorf("office-desk = %+v", st)
	}
	for _, slug := range []string{"office-window", "coffee-plug"} {
		if st, ok := got[slug]; !ok || st.Online {
			t.Errorf("%s = %+v, %v; want offline", slug, st, ok)
		}
	}
}

func TestWatchStopsWhenDevicesChange(t *testing.T) {
	retained := map[string]string{"z2m/bridge/devices": devicesJSON, "z2m/bridge/groups": groupsJSON}
	cfg := fakeBroker(t, 0, retained, func(string, string) []message {
		return []message{{topic: "z2m/bridge/groups", payload: []byte(`[]`)}}
	})
	if err := Watch(context.Background(), cfg, testDevices(t), func(State) {}); err != ErrDevicesChanged {
		t.Fatalf("Watch = %v, want ErrDevicesChanged", err)
	}
}

func TestNamesThatShareASlug(t *testing.T) {
	list, err := parseBridge([]byte(devicesJSON), []byte(`[{"friendly_name":"Office Desk","members":[{"ieee_address":"0x1"}]}]`))
	if err != nil {
		t.Fatal(err)
	}
	for slug, name := range map[string]string{"office-desk": "office_desk", "office-desk-2": "Office Desk", "office_desk": "office_desk", "Office Desk": "Office Desk"} {
		if d, err := resolve(list, slug); err != nil || d.Name != name {
			t.Errorf("resolve(%q) = %q, %v; want %q", slug, d.Name, err, name)
		}
	}
}

// z2mGroups acts like Zigbee2MQTT: group commands are assumed to work for every member, and only
// devices in live answer when asked.
func z2mGroups(t *testing.T, live map[string]string) Config {
	return fakeBroker(t, 0, nil, func(topic, payload string) []message {
		if topic == "z2m/office/set" {
			return []message{
				{topic: "z2m/office", payload: []byte(payload)},
				{topic: "z2m/office_desk", payload: []byte(payload)},
				{topic: "z2m/office_window", payload: []byte(payload)},
			}
		}
		name := strings.TrimSuffix(topic, "/get")
		if p, ok := live[name]; ok && name != topic {
			return []message{{topic: name, payload: []byte(p)}}
		}
		return nil
	})
}

func TestGroupCommandsAreConfirmedByMembers(t *testing.T) {
	shortTimeout(t)
	list := testDevices(t)
	office, _ := resolve(list, "office")

	cfg := z2mGroups(t, map[string]string{"z2m/office_desk": `{"state":"OFF"}`})
	st, err := Send(context.Background(), cfg, list, office, command{State: "OFF"})
	if err != nil || st.State != "off" || !reflect.DeepEqual(st.NoAnswer, []string{"office-window"}) {
		t.Errorf("one member answers: %+v, %v", st, err)
	}

	cfg = z2mGroups(t, nil)
	if _, err := Send(context.Background(), cfg, list, office, command{State: "OFF"}); err == nil || !strings.Contains(err.Error(), "did not confirm") {
		t.Errorf("no member answers: %v", err)
	}
}

func TestToggleIgnoresUnrelatedReports(t *testing.T) {
	shortTimeout(t)
	plug := Device{Name: "plug", Slug: "plug", Kind: "switch"}
	cfg := fakeBroker(t, 0, nil, func(topic, payload string) []message {
		off := message{topic: "z2m/plug", payload: []byte(`{"state":"OFF","power":0}`)}
		if topic == "z2m/plug/get" {
			return []message{off}
		}
		if payload != `{"state":"ON"}` {
			t.Errorf("toggle sent %s", payload)
		}
		return []message{off, {topic: "z2m/plug", payload: []byte(`{"state":"ON"}`)}}
	})
	if st, err := Toggle(context.Background(), cfg, []Device{plug}, plug); err != nil || st.State != "on" {
		t.Errorf("Toggle = %+v, %v", st, err)
	}
}

func TestWatchSurvivesRepeatedDeviceListAndRechecksGroups(t *testing.T) {
	shortTimeout(t)
	old := settleDelay
	settleDelay = 50 * time.Millisecond
	t.Cleanup(func() { settleDelay = old })

	list := testDevices(t)
	retained := map[string]string{"z2m/bridge/devices": devicesJSON, "z2m/bridge/groups": groupsJSON}
	first := true
	cfg := fakeBroker(t, 0, retained, func(topic, _ string) []message {
		if topic != "z2m/office_desk/get" {
			return nil
		}
		out := []message{{topic: "z2m/office_desk", payload: []byte(`{"state":"ON"}`)}}
		if first { // a bulb announces itself, then someone switches the group
			first = false
			out = append(out, message{topic: "z2m/bridge/devices", payload: []byte(devicesJSON)},
				message{topic: "z2m/office/set", payload: []byte(`{"state":"ON"}`)},
				message{topic: "z2m/office_window", payload: []byte(`{"state":"ON"}`)})
		}
		return out
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var window []bool
	err := Watch(ctx, cfg, list, func(st State) {
		if st.Slug == "office-window" {
			if window = append(window, st.Online); !st.Online {
				cancel()
			}
		}
	})
	if err != context.Canceled || !reflect.DeepEqual(window, []bool{true, false}) {
		t.Errorf("Watch = %v, window online = %v; want assumed on, then offline", err, window)
	}
}

func TestSilentBroker(t *testing.T) {
	shortTimeout(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0") // accepts connections but never replies
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	_, err = fetchDevices(context.Background(), Config{Broker: "mqtt://" + ln.Addr().String(), BaseTopic: "z2m"})
	if err == nil || !strings.Contains(err.Error(), "did not answer") {
		t.Errorf("silent broker error = %v", err)
	}
}
