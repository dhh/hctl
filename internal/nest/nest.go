package nest

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/dhh/hctl/internal/complete"
	"github.com/dhh/hctl/internal/config"
	"github.com/dhh/hctl/internal/output"
)

const (
	sdmAPIBase    = "https://smartdevicemanagement.googleapis.com/v1"
	pubsubAPIBase = "https://pubsub.googleapis.com/v1"
	oauthTokenURL = "https://www.googleapis.com/oauth2/v4/token"
	defaultRedir  = "http://127.0.0.1:8789/callback"
	oauthScopes   = "https://www.googleapis.com/auth/sdm.service https://www.googleapis.com/auth/pubsub"
)

type Config struct {
	ProjectID          string `json:"project_id"`
	ClientID           string `json:"client_id"`
	ClientSecret       string `json:"client_secret"`
	PubSubSubscription string `json:"pubsub_subscription,omitempty"`
	AccessToken        string `json:"access_token,omitempty"`
	RefreshToken       string `json:"refresh_token,omitempty"`
	ExpiresAt          int64  `json:"expires_at,omitempty"`
}

type Device struct {
	ID         string   `json:"id"`
	ShortID    string   `json:"short_id"`
	Slug       string   `json:"slug"`
	Name       string   `json:"name"`
	Room       string   `json:"room,omitempty"`
	Type       string   `json:"type"`
	Category   string   `json:"category"` // camera, doorbell, display, thermostat, other
	Protocols  []string `json:"protocols,omitempty"`
	EventImage bool     `json:"event_image,omitempty"`
}

type Cache struct {
	Devices  []Device `json:"devices"`
	SyncedAt string   `json:"synced_at"`
}

type WebRTCStream struct {
	Device         string `json:"device"`
	AnswerSDP      string `json:"answer_sdp"`
	MediaSessionID string `json:"media_session_id"`
	ExpiresAt      string `json:"expires_at,omitempty"`
}

type Event struct {
	EventID    string `json:"event_id"`
	ThreadID   string `json:"thread_id,omitempty"` // shared by repeated updates of one event
	DeviceID   string `json:"device_id"`
	DeviceSlug string `json:"device_slug"`
	DeviceName string `json:"device_name"`
	Kind       string `json:"kind"` // motion, person, sound, chime
	ImageID    string `json:"image_id,omitempty"`
	Timestamp  string `json:"timestamp"`
}

var (
	ErrCameraOff   = errors.New("camera is turned off or unavailable for streaming")
	ErrRateLimited = errors.New("google nest rate limit reached")
)

var httpClient = &http.Client{Timeout: 20 * time.Second}

func IsConfigured() bool {
	cfg, err := LoadConfig()
	return err == nil && cfg.ProjectID != "" && cfg.ClientID != "" && cfg.RefreshToken != ""
}

func LoadConfig() (Config, error) {
	var cfg Config
	if err := config.LoadOptional("nest", &cfg); err != nil {
		return cfg, err
	}
	cfg.ProjectID = config.EnvOr("NEST_PROJECT_ID", cfg.ProjectID)
	cfg.ClientID = config.EnvOr("NEST_CLIENT_ID", cfg.ClientID)
	cfg.ClientSecret = config.EnvOr("NEST_CLIENT_SECRET", cfg.ClientSecret)
	cfg.PubSubSubscription = config.EnvOr("NEST_PUBSUB_SUBSCRIPTION", cfg.PubSubSubscription)
	if cfg.ClientSecret != "" {
		if resolved, err := config.ResolveSecret(cfg.ClientSecret); err == nil {
			cfg.ClientSecret = resolved
		}
	}
	return cfg, nil
}

func LoadCache() (Cache, error) {
	var c Cache
	err := config.LoadCacheJSON("nest-devices.json", &c)
	return c, err
}

func saveCache(c Cache) error {
	c.SyncedAt = time.Now().UTC().Format(time.RFC3339)
	return config.SaveCacheJSON("nest-devices.json", c)
}

func ConsentURL(projectID, clientID, redirectURI string) string {
	if redirectURI == "" {
		redirectURI = defaultRedir
	}
	q := url.Values{
		"redirect_uri":  {redirectURI},
		"access_type":   {"offline"},
		"prompt":        {"consent"},
		"client_id":     {clientID},
		"response_type": {"code"},
		"scope":         {oauthScopes},
	}
	return fmt.Sprintf("https://nestservices.google.com/partnerconnections/%s/auth?%s",
		url.PathEscape(projectID), q.Encode())
}

func exchangeCode(ctx context.Context, cfg Config, code, redirectURI string) (Config, error) {
	if redirectURI == "" {
		redirectURI = defaultRedir
	}
	form := url.Values{
		"client_id":     {cfg.ClientID},
		"client_secret": {cfg.ClientSecret},
		"code":          {strings.TrimSpace(code)},
		"grant_type":    {"authorization_code"},
		"redirect_uri":  {redirectURI},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, oauthTokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return cfg, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := httpClient.Do(req)
	if err != nil {
		return cfg, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 400 {
		return cfg, fmt.Errorf("oauth token exchange failed (http %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var tok struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &tok); err != nil {
		return cfg, err
	}
	if tok.AccessToken == "" {
		return cfg, errors.New("oauth token exchange returned empty access_token")
	}
	cfg.AccessToken = tok.AccessToken
	if tok.RefreshToken != "" {
		cfg.RefreshToken = tok.RefreshToken
	}
	if tok.ExpiresIn <= 0 {
		tok.ExpiresIn = 3500
	}
	cfg.ExpiresAt = time.Now().Unix() + tok.ExpiresIn
	return cfg, nil
}

func ensureAccessToken(ctx context.Context) (Config, string, error) {
	var outCfg Config
	var token string
	err := config.WithLock("nest-auth", func() error {
		cfg, err := LoadConfig()
		if err != nil {
			return err
		}
		if cfg.ProjectID == "" || cfg.ClientID == "" || cfg.RefreshToken == "" {
			return errors.New("nest not configured (run 'hctl nest login')")
		}
		if cfg.AccessToken != "" && time.Now().Unix() < cfg.ExpiresAt-60 {
			outCfg = cfg
			token = cfg.AccessToken
			return nil
		}
		form := url.Values{
			"client_id":     {cfg.ClientID},
			"client_secret": {cfg.ClientSecret},
			"refresh_token": {cfg.RefreshToken},
			"grant_type":    {"refresh_token"},
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, oauthTokenURL, strings.NewReader(form.Encode()))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		resp, err := httpClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if resp.StatusCode >= 400 {
			return fmt.Errorf("nest token refresh failed (http %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		var tok struct {
			AccessToken string `json:"access_token"`
			ExpiresIn   int64  `json:"expires_in"`
		}
		if err := json.Unmarshal(body, &tok); err != nil {
			return err
		}
		if tok.AccessToken == "" {
			return errors.New("nest token refresh returned empty access_token")
		}
		if tok.ExpiresIn <= 0 {
			tok.ExpiresIn = 3500
		}
		// Persist refreshed token while keeping any op:// ref in stored config untouched.
		var stored Config
		_ = config.LoadOptional("nest", &stored)
		stored.AccessToken = tok.AccessToken
		stored.ExpiresAt = time.Now().Unix() + tok.ExpiresIn
		if stored.ProjectID == "" {
			stored.ProjectID = cfg.ProjectID
		}
		if stored.ClientID == "" {
			stored.ClientID = cfg.ClientID
		}
		if stored.RefreshToken == "" {
			stored.RefreshToken = cfg.RefreshToken
		}
		_ = config.Save("nest", stored)
		cfg.AccessToken = tok.AccessToken
		cfg.ExpiresAt = stored.ExpiresAt
		outCfg = cfg
		token = tok.AccessToken
		return nil
	})
	return outCfg, token, err
}

func sdmRequest(ctx context.Context, method, path string, reqBody any, dst any) error {
	cfg, token, err := ensureAccessToken(ctx)
	if err != nil {
		return err
	}
	endpoint := path
	if !strings.HasPrefix(path, "https://") {
		endpoint = sdmAPIBase + "/" + strings.TrimLeft(path, "/")
		endpoint = strings.ReplaceAll(endpoint, "{project}", url.PathEscape(cfg.ProjectID))
	}
	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 400 {
		var apiErr struct {
			Error struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
				Status  string `json:"status"`
			} `json:"error"`
		}
		if json.Unmarshal(raw, &apiErr) == nil && apiErr.Error.Message != "" {
			if resp.StatusCode == http.StatusTooManyRequests || apiErr.Error.Status == "RESOURCE_EXHAUSTED" {
				return fmt.Errorf("%w: %s", ErrRateLimited, apiErr.Error.Message)
			}
			if apiErr.Error.Status == "FAILED_PRECONDITION" || strings.Contains(strings.ToLower(apiErr.Error.Message), "not available for streaming") {
				return fmt.Errorf("%w: %s", ErrCameraOff, apiErr.Error.Message)
			}
			return fmt.Errorf("nest sdm: %s (%s)", apiErr.Error.Message, apiErr.Error.Status)
		}
		return fmt.Errorf("nest sdm api %s failed (http %d): %s", method, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if dst != nil && len(raw) > 0 {
		return json.Unmarshal(raw, dst)
	}
	return nil
}

func parseSDMDevice(raw struct {
	Name            string         `json:"name"`
	Type            string         `json:"type"`
	Traits          map[string]any `json:"traits"`
	ParentRelations []struct {
		Parent      string `json:"parent"`
		DisplayName string `json:"displayName"`
	} `json:"parentRelations"`
}) Device {
	shortID := raw.Name
	if idx := strings.LastIndex(raw.Name, "/"); idx >= 0 {
		shortID = raw.Name[idx+1:]
	}
	room := ""
	if len(raw.ParentRelations) > 0 {
		room = strings.TrimSpace(raw.ParentRelations[0].DisplayName)
	}
	displayName := ""
	if info, ok := raw.Traits["sdm.devices.traits.Info"].(map[string]any); ok {
		if cn, ok := info["customName"].(string); ok {
			displayName = strings.TrimSpace(cn)
		}
	}
	if displayName == "" {
		displayName = room
	}
	if displayName == "" {
		displayName = shortID
	}

	cat := "other"
	switch {
	case strings.HasSuffix(raw.Type, ".DOORBELL"):
		cat = "doorbell"
	case strings.HasSuffix(raw.Type, ".CAMERA"):
		cat = "camera"
	case strings.HasSuffix(raw.Type, ".DISPLAY"):
		cat = "display"
	case strings.HasSuffix(raw.Type, ".THERMOSTAT"):
		cat = "thermostat"
	}

	var protocols []string
	if ls, ok := raw.Traits["sdm.devices.traits.CameraLiveStream"].(map[string]any); ok {
		if sp, ok := ls["supportedProtocols"].([]any); ok {
			for _, p := range sp {
				if ps, ok := p.(string); ok {
					protocols = append(protocols, ps)
				}
			}
		}
	}
	_, hasEventImg := raw.Traits["sdm.devices.traits.CameraEventImage"]

	return Device{
		ID:         raw.Name,
		ShortID:    shortID,
		Slug:       output.Slug(displayName),
		Name:       displayName,
		Room:       room,
		Type:       raw.Type,
		Category:   cat,
		Protocols:  protocols,
		EventImage: hasEventImg,
	}
}

func assignUniqueSlugs(devs []Device) []Device {
	counts := map[string]int{}
	for _, d := range devs {
		counts[d.Slug]++
	}
	// If multiple cameras share the same generic name (e.g. "Home") across distinct rooms,
	// promote the room name to the primary display name and slug.
	roomCounts := map[string]int{}
	for _, d := range devs {
		if d.Room != "" {
			roomCounts[output.Slug(d.Room)]++
		}
	}
	used := map[string]bool{}
	for i := range devs {
		base := devs[i].Slug
		if base == "" {
			base = output.Slug(devs[i].ShortID)
		}
		cand := base
		if counts[base] > 1 {
			if devs[i].Room != "" {
				rslug := output.Slug(devs[i].Room)
				if rslug != "" && rslug != base {
					if roomCounts[rslug] == 1 {
						devs[i].Name = devs[i].Room
						cand = rslug
					} else {
						devs[i].Name = devs[i].Room + " " + devs[i].Name
						cand = rslug + "-" + base
					}
				}
			}
			if used[cand] || cand == base {
				tail := devs[i].ShortID
				if len(tail) > 4 {
					tail = tail[len(tail)-4:]
				}
				cand = base + "-" + strings.ToLower(tail)
			}
		}
		if used[cand] {
			cand = fmt.Sprintf("%s-%d", cand, i+1)
		}
		devs[i].Slug = cand
		used[cand] = true
	}
	sort.Slice(devs, func(i, j int) bool { return devs[i].Slug < devs[j].Slug })
	return devs
}

func Sync(ctx context.Context) error {
	var resp struct {
		Devices []struct {
			Name            string         `json:"name"`
			Type            string         `json:"type"`
			Traits          map[string]any `json:"traits"`
			ParentRelations []struct {
				Parent      string `json:"parent"`
				DisplayName string `json:"displayName"`
			} `json:"parentRelations"`
		} `json:"devices"`
	}
	if err := sdmRequest(ctx, http.MethodGet, "enterprises/{project}/devices", nil, &resp); err != nil {
		return err
	}
	devs := make([]Device, 0, len(resp.Devices))
	for _, raw := range resp.Devices {
		devs = append(devs, parseSDMDevice(raw))
	}
	devs = assignUniqueSlugs(devs)
	return saveCache(Cache{Devices: devs})
}

func resolveDevice(ctx context.Context, query string) (Device, error) {
	c, err := LoadCache()
	if err != nil || len(c.Devices) == 0 {
		if err := Sync(ctx); err != nil {
			return Device{}, err
		}
		c, err = LoadCache()
		if err != nil {
			return Device{}, err
		}
	}
	q := strings.TrimSpace(query)
	if q == "" {
		for _, d := range c.Devices {
			if d.Category == "camera" || d.Category == "doorbell" {
				return d, nil
			}
		}
		if len(c.Devices) > 0 {
			return c.Devices[0], nil
		}
		return Device{}, errors.New("no Google Nest devices found")
	}
	qSlug := output.Slug(q)
	for _, d := range c.Devices {
		if d.Slug == qSlug || d.ID == q || d.ShortID == q || strings.EqualFold(d.Name, q) {
			return d, nil
		}
	}
	var matches []Device
	for _, d := range c.Devices {
		if strings.Contains(d.Slug, qSlug) || strings.Contains(strings.ToLower(d.Name), strings.ToLower(q)) {
			matches = append(matches, d)
		}
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) > 1 {
		var slugs []string
		for _, m := range matches {
			slugs = append(slugs, m.Slug)
		}
		return Device{}, fmt.Errorf("ambiguous device %q matches: %s", query, strings.Join(slugs, ", "))
	}
	return Device{}, fmt.Errorf("no Google Nest device matching %q", query)
}

func GenerateWebRTCStream(ctx context.Context, deviceQuery, offerSDP string) (WebRTCStream, error) {
	if strings.TrimSpace(offerSDP) == "" {
		return WebRTCStream{}, errors.New("offer_sdp is required")
	}
	dev, err := resolveDevice(ctx, deviceQuery)
	if err != nil {
		return WebRTCStream{}, err
	}
	var resp struct {
		Results struct {
			AnswerSDP      string `json:"answerSdp"`
			MediaSessionID string `json:"mediaSessionId"`
			ExpiresAt      string `json:"expiresAt"`
		} `json:"results"`
	}
	payload := map[string]any{
		"command": "sdm.devices.commands.CameraLiveStream.GenerateWebRtcStream",
		"params":  map[string]any{"offerSdp": offerSDP},
	}
	if err := sdmRequest(ctx, http.MethodPost, dev.ID+":executeCommand", payload, &resp); err != nil {
		return WebRTCStream{}, err
	}
	return WebRTCStream{
		Device:         dev.Slug,
		AnswerSDP:      resp.Results.AnswerSDP,
		MediaSessionID: resp.Results.MediaSessionID,
		ExpiresAt:      resp.Results.ExpiresAt,
	}, nil
}

func ExtendWebRTCStream(ctx context.Context, deviceQuery, mediaSessionID string) (WebRTCStream, error) {
	if strings.TrimSpace(mediaSessionID) == "" {
		return WebRTCStream{}, errors.New("media_session_id is required")
	}
	dev, err := resolveDevice(ctx, deviceQuery)
	if err != nil {
		return WebRTCStream{}, err
	}
	var resp struct {
		Results struct {
			MediaSessionID string `json:"mediaSessionId"`
			ExpiresAt      string `json:"expiresAt"`
		} `json:"results"`
	}
	payload := map[string]any{
		"command": "sdm.devices.commands.CameraLiveStream.ExtendWebRtcStream",
		"params":  map[string]any{"mediaSessionId": mediaSessionID},
	}
	if err := sdmRequest(ctx, http.MethodPost, dev.ID+":executeCommand", payload, &resp); err != nil {
		return WebRTCStream{}, err
	}
	return WebRTCStream{
		Device:         dev.Slug,
		MediaSessionID: resp.Results.MediaSessionID,
		ExpiresAt:      resp.Results.ExpiresAt,
	}, nil
}

func StopWebRTCStream(ctx context.Context, deviceQuery, mediaSessionID string) error {
	if strings.TrimSpace(mediaSessionID) == "" {
		return nil
	}
	dev, err := resolveDevice(ctx, deviceQuery)
	if err != nil {
		return err
	}
	payload := map[string]any{
		"command": "sdm.devices.commands.CameraLiveStream.StopWebRtcStream",
		"params":  map[string]any{"mediaSessionId": mediaSessionID},
	}
	return sdmRequest(ctx, http.MethodPost, dev.ID+":executeCommand", payload, nil)
}

// FetchEventImage exchanges an SDM eventId for a JPEG snapshot via CameraEventImage.GenerateImage.
func FetchEventImage(ctx context.Context, deviceIDOrSlug, eventID string) ([]byte, error) {
	if strings.TrimSpace(eventID) == "" {
		return nil, errors.New("event_id is required")
	}
	devID := deviceIDOrSlug
	if !strings.HasPrefix(devID, "enterprises/") {
		dev, err := resolveDevice(ctx, deviceIDOrSlug)
		if err != nil {
			return nil, err
		}
		devID = dev.ID
	}
	var resp struct {
		Results struct {
			URL   string `json:"url"`
			Token string `json:"token"`
		} `json:"results"`
	}
	payload := map[string]any{
		"command": "sdm.devices.commands.CameraEventImage.GenerateImage",
		"params":  map[string]any{"eventId": eventID},
	}
	if err := sdmRequest(ctx, http.MethodPost, devID+":executeCommand", payload, &resp); err != nil {
		return nil, err
	}
	if resp.Results.URL == "" {
		return nil, errors.New("sdm returned empty event image URL")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, resp.Results.URL, nil)
	if err != nil {
		return nil, err
	}
	// SDM event image download uses Authorization: Basic <eventToken>.
	if resp.Results.Token != "" {
		req.Header.Set("Authorization", "Basic "+resp.Results.Token)
	}
	imgResp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer imgResp.Body.Close()
	jpg, err := io.ReadAll(io.LimitReader(imgResp.Body, 10<<20))
	if err != nil {
		return nil, err
	}
	if imgResp.StatusCode >= 400 {
		return nil, fmt.Errorf("download nest event image failed (http %d)", imgResp.StatusCode)
	}
	return jpg, nil
}

// PullEvents pulls and acknowledges pending SDM camera/doorbell events from Cloud Pub/Sub.
func PullEvents(ctx context.Context) ([]Event, error) {
	cfg, token, err := ensureAccessToken(ctx)
	if err != nil {
		return nil, err
	}
	sub := strings.TrimSpace(cfg.PubSubSubscription)
	if sub == "" {
		return nil, nil
	}
	pullURL := fmt.Sprintf("%s/%s:pull", pubsubAPIBase, strings.TrimLeft(sub, "/"))
	body := bytes.NewBufferString(`{"maxMessages":10}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, pullURL, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	pullClient := &http.Client{Timeout: 35 * time.Second}
	resp, err := pullClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("pubsub pull failed (http %d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var pulled struct {
		ReceivedMessages []struct {
			AckID   string `json:"ackId"`
			Message struct {
				Data string `json:"data"`
			} `json:"message"`
		} `json:"receivedMessages"`
	}
	if err := json.Unmarshal(raw, &pulled); err != nil {
		return nil, err
	}
	if len(pulled.ReceivedMessages) == 0 {
		return nil, nil
	}

	ackIDs := make([]string, 0, len(pulled.ReceivedMessages))
	cache, _ := LoadCache()
	byID := map[string]Device{}
	for _, d := range cache.Devices {
		byID[d.ID] = d
	}

	var events []Event
	for _, rm := range pulled.ReceivedMessages {
		if rm.AckID != "" {
			ackIDs = append(ackIDs, rm.AckID)
		}
		decoded, err := base64.StdEncoding.DecodeString(rm.Message.Data)
		if err != nil {
			continue
		}
		events = append(events, parsePubSubEvent(decoded, byID)...)
	}

	if len(ackIDs) > 0 {
		ackPayload, _ := json.Marshal(map[string]any{"ackIds": ackIDs})
		ackURL := fmt.Sprintf("%s/%s:acknowledge", pubsubAPIBase, strings.TrimLeft(sub, "/"))
		ackReq, err := http.NewRequestWithContext(ctx, http.MethodPost, ackURL, bytes.NewReader(ackPayload))
		if err == nil {
			ackReq.Header.Set("Authorization", "Bearer "+token)
			ackReq.Header.Set("Content-Type", "application/json")
			if ackResp, err := httpClient.Do(ackReq); err == nil {
				_ = ackResp.Body.Close()
			}
		}
	}

	return events, nil
}

func parsePubSubEvent(data []byte, byID map[string]Device) []Event {
	var msg struct {
		EventID        string `json:"eventId"`
		EventThreadID  string `json:"eventThreadId"`
		Timestamp      string `json:"timestamp"`
		ResourceUpdate struct {
			Name   string                    `json:"name"`
			Events map[string]map[string]any `json:"events"`
		} `json:"resourceUpdate"`
	}
	if json.Unmarshal(data, &msg) != nil || len(msg.ResourceUpdate.Events) == 0 {
		return nil
	}
	dev := byID[msg.ResourceUpdate.Name]
	devName := dev.Name
	devSlug := dev.Slug
	if devSlug == "" {
		devSlug = output.Slug(msg.ResourceUpdate.Name)
	}
	if devName == "" {
		devName = devSlug
	}
	var out []Event
	for evType, body := range msg.ResourceUpdate.Events {
		kind := ""
		switch evType {
		case "sdm.devices.events.DoorbellChime.Chime":
			kind = "chime"
		case "sdm.devices.events.CameraPerson.Person":
			kind = "person"
		case "sdm.devices.events.CameraMotion.Motion":
			kind = "motion"
		case "sdm.devices.events.CameraSound.Sound":
			kind = "sound"
		default:
			continue
		}
		imgID, _ := body["eventId"].(string)
		out = append(out, Event{
			EventID:    msg.EventID,
			ThreadID:   msg.EventThreadID,
			DeviceID:   msg.ResourceUpdate.Name,
			DeviceSlug: devSlug,
			DeviceName: devName,
			Kind:       kind,
			ImageID:    imgID,
			Timestamp:  msg.Timestamp,
		})
	}
	return out
}

/* ---------- CLI ---------- */

func Run(ctx context.Context, args []string) error {
	args, asJSON := output.ExtractJSONFlag(args)
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printUsage()
		return nil
	}
	switch args[0] {
	case "login":
		return runLogin(ctx, args[1:], asJSON)
	case "sync":
		if err := Sync(ctx); err != nil {
			return err
		}
		c, err := LoadCache()
		if err != nil {
			return err
		}
		if asJSON {
			return output.PrintJSON(os.Stdout, c)
		}
		fmt.Printf("Synced %d Google Nest device(s).\n", len(c.Devices))
		return printDevices(c.Devices, false)
	case "list", "ls", "devices":
		c, err := LoadCache()
		if err != nil || len(c.Devices) == 0 {
			if err := Sync(ctx); err != nil {
				return err
			}
			c, err = LoadCache()
			if err != nil {
				return err
			}
		}
		return printDevices(c.Devices, asJSON)
	case "status":
		if len(args) > 1 {
			dev, err := resolveDevice(ctx, args[1])
			if err != nil {
				return err
			}
			var raw map[string]any
			if err := sdmRequest(ctx, http.MethodGet, dev.ID, nil, &raw); err != nil {
				return err
			}
			if asJSON {
				return output.PrintJSON(os.Stdout, raw)
			}
			return printDevices([]Device{dev}, false)
		}
		if err := Sync(ctx); err != nil {
			return err
		}
		c, err := LoadCache()
		if err != nil {
			return err
		}
		return printDevices(c.Devices, asJSON)
	case "watch":
		return runWatch(ctx, asJSON)
	case "snapshot", "snap":
		return runSnapshot(ctx, args[1:], asJSON)
	default:
		return fmt.Errorf("unknown nest command %q (run 'hctl nest help')", args[0])
	}
}

func printUsage() {
	fmt.Print(`nest — Google Home / Nest cameras & devices via SDM API

Usage:
  nest login [--project ID --client-id ID --client-secret SEC --subscription PATH --code CODE]
  nest sync [--json]                   Refresh Google Nest devices from SDM API
  nest list [--json]                   List cached Google Nest devices
  nest status [device] [--json]        Fetch live device traits from SDM API
  nest watch [--json]                  Stream live motion/person/chime events from Pub/Sub
  nest snapshot <device> [-o file.jpg] Grab a live JPEG snapshot (or --event-id ID for event image)
`)
}

func printDevices(devs []Device, asJSON bool) error {
	if asJSON {
		return output.PrintJSON(os.Stdout, devs)
	}
	if len(devs) == 0 {
		fmt.Println("No Google Nest devices found.")
		return nil
	}
	rows := make([][]string, 0, len(devs))
	for _, d := range devs {
		rows = append(rows, []string{d.Slug, d.Name, d.Room, d.Category, strings.Join(d.Protocols, ",")})
	}
	output.Table(os.Stdout, []string{"SLUG", "NAME", "ROOM", "CATEGORY", "PROTOCOLS"}, rows)
	return nil
}

func extractAuthCode(raw string) string {
	s := strings.TrimSpace(raw)
	if strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") {
		if u, err := url.Parse(s); err == nil {
			if c := u.Query().Get("code"); c != "" {
				return c
			}
		}
	}
	return s
}

func runLogin(ctx context.Context, args []string, asJSON bool) error {
	// Load raw stored config without resolving op:// refs so existing refs are preserved.
	var cfg Config
	_ = config.Load("nest", &cfg)
	var code, redirectURI string
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--project":
			if i+1 < len(args) {
				cfg.ProjectID = args[i+1]
				i++
			}
		case "--client-id":
			if i+1 < len(args) {
				cfg.ClientID = args[i+1]
				i++
			}
		case "--client-secret":
			if i+1 < len(args) {
				cfg.ClientSecret = args[i+1]
				i++
			}
		case "--subscription":
			if i+1 < len(args) {
				cfg.PubSubSubscription = args[i+1]
				i++
			}
		case "--code":
			if i+1 < len(args) {
				code = args[i+1]
				i++
			}
		case "--redirect-uri":
			if i+1 < len(args) {
				redirectURI = args[i+1]
				i++
			}
		}
	}
	if redirectURI == "" {
		redirectURI = defaultRedir
	}

	var err error
	if cfg.ProjectID == "" {
		if cfg.ProjectID, err = config.PromptLine("Device Access Project ID (UUID)", cfg.ProjectID); err != nil {
			return err
		}
	}
	if cfg.ClientID == "" {
		if cfg.ClientID, err = config.PromptLine("Google OAuth Client ID", cfg.ClientID); err != nil {
			return err
		}
	}
	if cfg.ClientSecret == "" {
		if cfg.ClientSecret, err = config.PromptPassword("Google OAuth Client Secret (or op:// ref)"); err != nil {
			return err
		}
	}
	if cfg.PubSubSubscription == "" && code == "" {
		cfg.PubSubSubscription, _ = config.PromptLine("Pub/Sub Subscription path (optional, for events)", cfg.PubSubSubscription)
	}

	if code == "" {
		codeCh := make(chan string, 1)
		ln, listenErr := net.Listen("tcp", "127.0.0.1:8789")
		if listenErr == nil {
			mux := http.NewServeMux()
			mux.HandleFunc("/callback", func(w http.ResponseWriter, r *http.Request) {
				c := r.URL.Query().Get("code")
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				if c == "" {
					_, _ = fmt.Fprint(w, "<h3>Missing code parameter.</h3>")
					return
				}
				_, _ = fmt.Fprint(w, "<h3>Google Home connected to hctl. You can close this tab.</h3>")
				select {
				case codeCh <- c:
				default:
				}
			})
			srv := &http.Server{Handler: mux}
			go func() { _ = srv.Serve(ln) }()
			defer srv.Close()
		}

		consent := ConsentURL(cfg.ProjectID, cfg.ClientID, redirectURI)
		fmt.Printf("\nOpen this URL in your browser to authorize Google Home:\n\n  %s\n\n", consent)
		if listenErr == nil {
			fmt.Println("Waiting for callback on http://127.0.0.1:8789/callback ...")
			select {
			case code = <-codeCh:
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Minute):
				return errors.New("timed out waiting for Google OAuth callback")
			}
		} else {
			pasted, err := config.PromptLine("Paste redirected URL or auth code", "")
			if err != nil {
				return err
			}
			code = pasted
		}
	}

	code = extractAuthCode(code)
	if code == "" {
		return errors.New("authorization code is required")
	}
	// Resolve secret only for the HTTP call, keep stored secret as provided (supports op://).
	secretRef := cfg.ClientSecret
	if resolved, err := config.ResolveSecret(cfg.ClientSecret); err == nil {
		cfg.ClientSecret = resolved
	}
	cfg, err = exchangeCode(ctx, cfg, code, redirectURI)
	if err != nil {
		return err
	}
	cfg.ClientSecret = secretRef
	if err := config.Save("nest", cfg); err != nil {
		return err
	}
	if err := Sync(ctx); err != nil {
		return fmt.Errorf("saved nest credentials, but sync failed: %w", err)
	}
	c, _ := LoadCache()
	if asJSON {
		return output.PrintJSON(os.Stdout, map[string]any{"ok": true, "devices": c.Devices})
	}
	fmt.Printf("Connected Google Nest (%d device(s) synced).\n", len(c.Devices))
	return printDevices(c.Devices, false)
}

func runWatch(ctx context.Context, asJSON bool) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	if cfg.PubSubSubscription == "" {
		return errors.New("nest pubsub_subscription not configured in ~/.config/hctl/nest.json")
	}
	if !asJSON {
		fmt.Printf("Watching Google Nest events on %s (Ctrl-C to stop)...\n", cfg.PubSubSubscription)
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		events, err := PullEvents(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			fmt.Fprintf(os.Stderr, "nest watch error: %v\n", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(5 * time.Second):
			}
			continue
		}
		for _, ev := range events {
			if asJSON {
				_ = output.PrintJSON(os.Stdout, ev)
			} else {
				fmt.Printf("[%s] %s · %s (image_id=%s)\n", ev.Timestamp, ev.DeviceName, ev.Kind, ev.ImageID)
			}
		}
	}
}

func runSnapshot(ctx context.Context, args []string, asJSON bool) error {
	var target, eventID, outFile string
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--event-id":
			if i+1 < len(args) {
				eventID = args[i+1]
				i++
			}
		case "-o", "--out":
			if i+1 < len(args) {
				outFile = args[i+1]
				i++
			}
		default:
			if target == "" {
				target = args[i]
			}
		}
	}
	var (
		dev Device
		jpg []byte
		err error
	)
	if eventID != "" {
		dev, _ = resolveDevice(ctx, target)
		jpg, err = FetchEventImage(ctx, target, eventID)
	} else {
		dev, jpg, err = CaptureLiveSnapshot(ctx, target)
	}
	if err != nil {
		return err
	}
	if outFile == "" {
		name := dev.Slug
		if name == "" {
			name = output.Slug(target)
		}
		if name == "" {
			name = "camera"
		}
		outFile = filepath.Join(os.TempDir(), fmt.Sprintf("nest-%s.jpg", name))
	}
	if err := config.WriteFileAtomic(outFile, jpg, 0o600, 0o755); err != nil {
		return err
	}
	if asJSON {
		return output.PrintJSON(os.Stdout, map[string]any{
			"device": dev.Slug,
			"name":   dev.Name,
			"path":   outFile,
			"bytes":  len(jpg),
		})
	}
	fmt.Printf("Saved snapshot -> %s (%d bytes)\n", outFile, len(jpg))
	return nil
}

func Complete(args []string) {
	prefix := ""
	if len(args) > 0 {
		prefix = args[len(args)-1]
	}
	if len(args) <= 1 {
		complete.Print(os.Stdout, prefix, []complete.Candidate{
			{Value: "login", Desc: "Authorize Google Home / Nest SDM OAuth"},
			{Value: "sync", Desc: "Refresh Google Nest devices"},
			{Value: "list", Desc: "List cached Google Nest devices"},
			{Value: "status", Desc: "Fetch live device traits"},
			{Value: "watch", Desc: "Stream live Pub/Sub camera/doorbell events"},
			{Value: "snapshot", Desc: "Fetch an event JPEG snapshot"},
		})
		return
	}
	if len(args) == 2 && (args[0] == "status" || args[0] == "snapshot") {
		if c, err := LoadCache(); err == nil {
			var cands []complete.Candidate
			for _, d := range c.Devices {
				cands = append(cands, complete.Candidate{Value: d.Slug, Desc: d.Name})
			}
			complete.Print(os.Stdout, prefix, cands)
		}
	}
}
