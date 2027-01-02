package zigbee

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"time"
)

var (
	// pingInterval keeps the session alive; the broker drops clients silent for 1.5x the 60s keepalive.
	pingInterval = 30 * time.Second
	// pollInterval is how often every device is asked for its state. Changes are pushed as they
	// happen, so polling only serves to notice devices that lost power.
	pollInterval = 5 * time.Minute
	// settleDelay is the pause before asking devices again after a group command or a power cut.
	settleDelay = time.Second
)

// ErrDevicesChanged is returned by Watch when devices or groups were added, removed or changed.
var ErrDevicesChanged = errors.New("zigbee device list changed")

// Watch reports the live state of every light and switch in list until ctx ends or the
// connection drops. Devices that don't answer a poll are reported as offline.
func Watch(ctx context.Context, cfg Config, list []Device, notify func(State)) (err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Ending the context closes the connection, which may surface as a network error first.
	defer func() {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
	}()
	c, err := dial(ctx, cfg)
	if err != nil {
		return err
	}
	defer c.Close()

	devices := map[string]Device{} // by topic
	devTopic, grpTopic := cfg.BaseTopic+"/bridge/devices", cfg.BaseTopic+"/bridge/groups"
	topics := []string{devTopic, grpTopic}
	groupSets := map[string]Device{} // groups by command topic
	for _, d := range list {
		if d.Kind == "light" || d.Kind == "switch" {
			t := cfg.BaseTopic + "/" + d.Name
			devices[t] = d
			topics = append(topics, t)
		} else if d.Kind == "group" {
			t := cfg.BaseTopic + "/" + d.Name + "/set"
			groupSets[t] = d
			topics = append(topics, t)
		}
	}
	if err := c.subscribe(topics...); err != nil {
		return err
	}

	messages := make(chan message)
	failed := make(chan error, 1)
	go func() {
		for {
			m, err := c.receive()
			if err != nil {
				failed <- err
				return
			}
			select {
			case messages <- m:
			case <-ctx.Done():
				return
			}
		}
	}()

	offline := map[string]Device{}
	silent := map[string]Device{} // devices yet to answer since they were last asked
	giveUp := time.NewTimer(replyTimeout)
	defer giveUp.Stop()
	poll := func(ask map[string]Device) error {
		for t, d := range ask {
			silent[t] = d
			if err := c.publish(t+"/get", []byte(`{"state":""}`)); err != nil {
				return err
			}
		}
		giveUp.Reset(replyTimeout)
		return nil
	}
	if err := poll(devices); err != nil {
		return err
	}
	pollTick := time.NewTicker(pollInterval)
	defer pollTick.Stop()
	pingTick := time.NewTicker(pingInterval)
	defer pingTick.Stop()

	// Devices to ask once things have settled.
	due := map[string]Device{}
	settled := time.NewTimer(time.Hour)
	defer settled.Stop()
	askSoon := func(ask map[string]Device) {
		if len(ask) == 0 {
			return
		}
		maps.Copy(due, ask)
		settled.Reset(settleDelay)
	}

	var devicesJSON, groupsJSON []byte
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-failed:
			return err
		case m := <-messages:
			if m.topic == devTopic || m.topic == grpTopic {
				if m.topic == devTopic {
					devicesJSON = m.payload
				} else {
					groupsJSON = m.payload
				}
				if devicesJSON == nil || groupsJSON == nil {
					continue
				}
				if now, err := parseBridge(devicesJSON, groupsJSON); err != nil || !reflect.DeepEqual(now, list) {
					return ErrDevicesChanged
				}
				if !m.retained {
					// The same list is published again when a device gets its power back.
					askSoon(offline)
				}
				continue
			}
			if m.retained {
				continue
			}
			if g, ok := groupSets[m.topic]; ok {
				// Zigbee2MQTT assumes every member obeys, even those without power.
				askSoon(membersOf(cfg, list, g))
				continue
			}
			var r report
			if d, ok := devices[m.topic]; ok && json.Unmarshal(m.payload, &r) == nil && r.State != "" {
				delete(silent, m.topic)
				delete(offline, m.topic)
				notify(d.state(r))
			}
		case <-giveUp.C:
			for t, d := range silent {
				offline[t] = d
				notify(State{Name: d.Name, Slug: d.Slug, Kind: d.Kind})
			}
			clear(silent)
		case <-settled.C:
			if err := poll(due); err != nil {
				return err
			}
			clear(due)
		case <-pollTick.C:
			if err := poll(devices); err != nil {
				return err
			}
		case <-pingTick.C:
			if err := c.write(pktPing, nil); err != nil {
				return err
			}
		}
	}
}
