// Package hue controls Philips Hue bridges through the local CLIP v2 API.
package hue

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/dhh/hctl/internal/config"
)

const (
	cacheName    = "hue-cache.json"
	discoveryURL = "https://discovery.meethue.com"
)

var (
	errLinkButton = errors.New("press the round link button on the Hue bridge, then retry")
	errNotPaired  = errors.New("hue bridge not paired (run 'hctl hue pair')")
)

// Config is stored in ~/.config/hctl/hue.json.
type Config struct {
	Host     string `json:"host"`
	BridgeID string `json:"bridge_id,omitempty"`
	AppKey   string `json:"app_key"`
	// CertSHA256 pins the bridge certificate seen while pairing. Bridges do not
	// have a publicly trusted certificate, so this is trust-on-first-use.
	CertSHA256 string `json:"cert_sha256"`
}

func IsConfigured() bool {
	var cfg Config
	return config.Load("hue", &cfg) == nil && cfg.Host != "" && cfg.AppKey != ""
}

func loadConfig() (Config, error) {
	if !IsConfigured() {
		return Config{}, errNotPaired
	}
	var cfg Config
	if err := config.Load("hue", &cfg); err != nil {
		return Config{}, err
	}
	key, err := config.ResolveSecret(cfg.AppKey)
	if err != nil {
		return Config{}, err
	}
	cfg.AppKey = key
	return cfg, nil
}

// bridgeClient verifies the bridge by pinned fingerprint. With an empty pin it
// accepts any certificate and reports the fingerprint through seen.
func bridgeClient(pin string, seen *string) *http.Client {
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true, // replaced by the fingerprint check below
				VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
					if len(raw) == 0 {
						return errors.New("hue bridge sent no certificate")
					}
					sum := sha256.Sum256(raw[0])
					got := hex.EncodeToString(sum[:])
					if seen != nil {
						*seen = got
					}
					if pin != "" && subtle.ConstantTimeCompare([]byte(pin), []byte(got)) != 1 {
						return errors.New("hue bridge certificate changed since pairing (run 'hctl hue pair' again if you trust this)")
					}
					return nil
				},
			},
		},
	}
}

func discover(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, discoveryURL, nil)
	if err != nil {
		return "", err
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return "", fmt.Errorf("discover hue bridge: %w (pass the IP: hctl hue pair <ip>)", err)
	}
	defer resp.Body.Close()
	var found []struct {
		IP string `json:"internalipaddress"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&found); err != nil {
		return "", fmt.Errorf("discover hue bridge: http %d (pass the IP: hctl hue pair <ip>)", resp.StatusCode)
	}
	switch len(found) {
	case 0:
		return "", errors.New("no hue bridge found (pass the IP: hctl hue pair <ip>)")
	case 1:
		return found[0].IP, nil
	}
	ips := make([]string, len(found))
	for i, f := range found {
		ips[i] = f.IP
	}
	return "", fmt.Errorf("several hue bridges found, pick one with 'hctl hue pair <ip>': %s", strings.Join(ips, ", "))
}

// pairOnce asks the bridge for an application key. It returns errLinkButton until the button is pressed.
func pairOnce(ctx context.Context, host, pin string) (Config, error) {
	cfg := Config{Host: host}
	client := bridgeClient(pin, &cfg.CertSHA256)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+host+"/api",
		strings.NewReader(`{"devicetype":"hctl#cli","generateclientkey":true}`))
	if err != nil {
		return cfg, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return cfg, err
	}
	defer resp.Body.Close()
	var out []struct {
		Success *struct {
			Username string `json:"username"`
		} `json:"success"`
		Error *struct {
			Type        int    `json:"type"`
			Description string `json:"description"`
		} `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return cfg, fmt.Errorf("hue pair: unexpected reply (http %d)", resp.StatusCode)
	}
	for _, o := range out {
		if o.Success != nil && o.Success.Username != "" {
			cfg.AppKey = o.Success.Username
			return cfg, nil
		}
		if o.Error != nil {
			if o.Error.Type == 101 {
				return cfg, errLinkButton
			}
			return cfg, fmt.Errorf("hue pair: %s", o.Error.Description)
		}
	}
	return cfg, errors.New("hue pair: empty reply")
}

// call performs a CLIP v2 request and decodes the "data" array into dst.
func call(ctx context.Context, cfg Config, method, path string, body, dst any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://"+cfg.Host+"/clip/v2/resource"+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("hue-application-key", cfg.AppKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := bridgeClient(cfg.CertSHA256, nil).Do(req)
	if err != nil {
		return fmt.Errorf("hue bridge %s: %w", cfg.Host, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return errors.New("hue bridge rejected the application key (run 'hctl hue pair')")
	}
	var env struct {
		Errors []struct {
			Description string `json:"description"`
		} `json:"errors"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return fmt.Errorf("hue bridge: unexpected reply (http %d)", resp.StatusCode)
	}
	if len(env.Errors) > 0 {
		msgs := make([]string, len(env.Errors))
		for i, e := range env.Errors {
			msgs[i] = e.Description
		}
		return fmt.Errorf("hue bridge: %s", strings.Join(msgs, "; "))
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("hue bridge: http %d", resp.StatusCode)
	}
	if dst != nil {
		return json.Unmarshal(env.Data, dst)
	}
	return nil
}
