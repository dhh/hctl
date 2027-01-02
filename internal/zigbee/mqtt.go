package zigbee

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"time"

	"github.com/dhh/hctl/internal/config"
)

// A minimal MQTT 3.1.1 client: QoS 0, clean sessions.
// Commands are confirmed by the state Zigbee2MQTT publishes back, not by MQTT acks.

const (
	pktConnect    = 0x10
	pktConnack    = 0x20
	pktPublish    = 0x30
	pktSubscribe  = 0x82
	pktSuback     = 0x90
	pktPing       = 0xC0
	pktDisconnect = 0xE0

	// bridge/devices carries full device definitions and can run to megabytes on large networks.
	maxPacket = 16 << 20

	readTimeout = 75 * time.Second
)

type message struct {
	topic    string
	payload  []byte
	retained bool // stored on the broker from before we subscribed
}

type mqttClient struct {
	conn    net.Conn
	r       *bufio.Reader
	stop    func() bool // detaches the connection from its context
	pending []message   // messages that arrived while waiting for a SUBACK
	nextID  uint16
}

func parseBroker(broker string) (addr string, useTLS bool, err error) {
	u, err := url.Parse(broker)
	if err != nil || u.Hostname() == "" {
		return "", false, errors.New("broker must look like mqtt://host:1883")
	}
	if u.User != nil {
		return "", false, errors.New("pass broker credentials with --username and --password, not in the URL")
	}
	port := u.Port()
	switch u.Scheme {
	case "mqtt":
		if port == "" {
			port = "1883"
		}
	case "mqtts":
		useTLS = true
		if port == "" {
			port = "8883"
		}
	default:
		return "", false, fmt.Errorf("unsupported broker scheme %q (use mqtt or mqtts)", u.Scheme)
	}
	return net.JoinHostPort(u.Hostname(), port), useTLS, nil
}

func dial(ctx context.Context, cfg Config) (*mqttClient, error) {
	addr, useTLS, err := parseBroker(cfg.Broker)
	if err != nil {
		return nil, err
	}
	var conn net.Conn
	nd := &net.Dialer{Timeout: 5 * time.Second}
	if useTLS {
		conn, err = (&tls.Dialer{NetDialer: nd}).DialContext(ctx, "tcp", addr)
	} else {
		conn, err = nd.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, fmt.Errorf("connect to MQTT broker: %w", err)
	}
	// Resolved only once the broker answers, so a hub waiting for it doesn't keep prompting 1Password.
	password, err := config.ResolveSecret(cfg.Password)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	// Closing unblocks reads and writes as soon as the context ends.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })

	c := &mqttClient{conn: conn, r: bufio.NewReader(conn), stop: stop}
	if err := c.connect(cfg.Username, password); err != nil {
		c.Close()
		if ctx.Err() != nil {
			return nil, errors.New("MQTT broker did not answer")
		}
		return nil, err
	}
	return c, nil
}

func (c *mqttClient) connect(username, password string) error {
	flags := byte(0x02) // clean session
	body := appendString(nil, "MQTT")
	payload := appendString(nil, "hctl-"+config.NewUUID()[:8])
	if username != "" {
		flags |= 0x80
		payload = appendString(payload, username)
		if password != "" {
			flags |= 0x40
			payload = appendString(payload, password)
		}
	}
	body = append(body, 4, flags, 0, 60) // protocol level 4, 60s keepalive
	if err := c.write(pktConnect, append(body, payload...)); err != nil {
		return err
	}
	typ, ack, err := c.read()
	if err != nil {
		return err
	}
	if typ&0xF0 != pktConnack || len(ack) != 2 {
		return errors.New("unexpected reply from MQTT broker")
	}
	switch ack[1] {
	case 0:
		return nil
	case 4, 5:
		return errors.New("MQTT broker rejected the username or password")
	default:
		return fmt.Errorf("MQTT broker refused the connection (code %d)", ack[1])
	}
}

func (c *mqttClient) Close() {
	c.stop()
	_ = c.write(pktDisconnect, nil)
	_ = c.conn.Close()
}

func (c *mqttClient) subscribe(topics ...string) error {
	c.nextID++
	body := binary.BigEndian.AppendUint16(nil, c.nextID)
	for _, t := range topics {
		body = append(appendString(body, t), 0)
	}
	if err := c.write(pktSubscribe, body); err != nil {
		return err
	}
	for {
		typ, pkt, err := c.read()
		if err != nil {
			return err
		}
		switch typ & 0xF0 {
		case pktPublish:
			m, err := parsePublish(typ, pkt)
			if err != nil {
				return err
			}
			c.pending = append(c.pending, m)
		case pktSuback:
			if len(pkt) != 2+len(topics) {
				return errors.New("malformed MQTT subscribe reply")
			}
			for i, code := range pkt[2:] {
				if code == 0x80 {
					return fmt.Errorf("MQTT broker refused subscription to %q", topics[i])
				}
			}
			return nil
		}
	}
}

func (c *mqttClient) publish(topic string, payload []byte) error {
	return c.write(pktPublish, append(appendString(nil, topic), payload...))
}

func (c *mqttClient) receive() (message, error) {
	if len(c.pending) > 0 {
		m := c.pending[0]
		c.pending = c.pending[1:]
		return m, nil
	}
	for {
		typ, pkt, err := c.read()
		if err != nil {
			return message{}, err
		}
		if typ&0xF0 == pktPublish {
			return parsePublish(typ, pkt)
		}
	}
}

func (c *mqttClient) write(typ byte, body []byte) error {
	pkt := append([]byte{typ}, encodeLength(len(body))...)
	_, err := c.conn.Write(append(pkt, body...))
	return err
}

func (c *mqttClient) read() (byte, []byte, error) {
	// Every session either ends within seconds or is pinged, so a longer silence means a dead link.
	_ = c.conn.SetReadDeadline(time.Now().Add(readTimeout))
	typ, err := c.r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	n, shift := 0, 0
	for {
		b, err := c.r.ReadByte()
		if err != nil {
			return 0, nil, err
		}
		n |= int(b&0x7F) << shift
		if b&0x80 == 0 {
			break
		}
		if shift += 7; shift > 21 {
			return 0, nil, errors.New("malformed MQTT packet length")
		}
	}
	if n > maxPacket {
		return 0, nil, fmt.Errorf("MQTT packet of %d bytes is too large", n)
	}
	body := make([]byte, n)
	_, err = io.ReadFull(c.r, body)
	return typ, body, err
}

func parsePublish(typ byte, body []byte) (message, error) {
	if len(body) < 2 {
		return message{}, errors.New("malformed MQTT publish")
	}
	end := 2 + int(binary.BigEndian.Uint16(body))
	start := end
	if typ&0x06 != 0 { // QoS > 0 carries a packet ID
		start += 2
	}
	if len(body) < start {
		return message{}, errors.New("malformed MQTT publish")
	}
	return message{topic: string(body[2:end]), payload: body[start:], retained: typ&0x01 != 0}, nil
}

func appendString(b []byte, s string) []byte {
	b = binary.BigEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

func encodeLength(n int) []byte {
	var out []byte
	for {
		b := byte(n & 0x7F)
		if n >>= 7; n > 0 {
			out = append(out, b|0x80)
			continue
		}
		return append(out, b)
	}
}
