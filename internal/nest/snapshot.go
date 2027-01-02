package nest

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
)

var annexBStart = []byte{0x00, 0x00, 0x00, 0x01}

// CaptureLiveSnapshot grabs a live JPEG frame on demand from a Google Nest camera
// (using WebRTC H.264 keyframe capture for WEB_RTC cameras or RTSP for legacy RTSP cameras).
func CaptureLiveSnapshot(ctx context.Context, deviceQuery string) (Device, []byte, error) {
	dev, err := resolveDevice(ctx, deviceQuery)
	if err != nil {
		return Device{}, nil, err
	}
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		return dev, nil, errors.New("ffmpeg is required on PATH to decode live Nest snapshots")
	}

	cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	// Check if device only supports RTSP (e.g. legacy Nest Cam).
	hasWebRTC := len(dev.Protocols) == 0
	hasRTSP := false
	for _, p := range dev.Protocols {
		if p == "WEB_RTC" {
			hasWebRTC = true
		}
		if p == "RTSP" {
			hasRTSP = true
		}
	}
	if !hasWebRTC && hasRTSP {
		jpg, err := captureRTSPSnapshot(cctx, dev)
		return dev, jpg, err
	}
	jpg, err := captureWebRTCSnapshot(cctx, dev)
	return dev, jpg, err
}

func captureRTSPSnapshot(ctx context.Context, dev Device) ([]byte, error) {
	var resp struct {
		Results struct {
			StreamURLs struct {
				RTSPURL string `json:"rtspUrl"`
			} `json:"streamUrls"`
		} `json:"results"`
	}
	payload := map[string]any{
		"command": "sdm.devices.commands.CameraLiveStream.GenerateRtspStream",
		"params":  map[string]any{},
	}
	if err := sdmRequest(ctx, http.MethodPost, dev.ID+":executeCommand", payload, &resp); err != nil {
		return nil, err
	}
	rtspURL := strings.TrimSpace(resp.Results.StreamURLs.RTSPURL)
	if rtspURL == "" {
		return nil, errors.New("nest sdm returned empty rtspUrl")
	}
	cmd := exec.CommandContext(ctx, "ffmpeg",
		"-hide_banner", "-loglevel", "error",
		"-rtsp_transport", "tcp",
		"-i", rtspURL,
		"-frames:v", "1",
		"-q:v", "2",
		"-f", "image2", "-vcodec", "mjpeg", "pipe:1",
	)
	var out, errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("ffmpeg rtsp snapshot failed: %w (%s)", err, strings.TrimSpace(errBuf.String()))
	}
	if out.Len() == 0 {
		return nil, errors.New("ffmpeg produced empty JPEG")
	}
	return out.Bytes(), nil
}

func captureWebRTCSnapshot(ctx context.Context, dev Device) ([]byte, error) {
	me := &webrtc.MediaEngine{}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
		},
		PayloadType: 96,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypeOpus,
			ClockRate: 48000,
			Channels:  2,
		},
		PayloadType: 111,
	}, webrtc.RTPCodecTypeAudio); err != nil {
		return nil, err
	}

	api := webrtc.NewAPI(webrtc.WithMediaEngine(me))
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil, err
	}
	defer pc.Close()

	// Google SDM WebRTC requires audio recvonly, video recvonly, and a data channel.
	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionRecvonly,
	}); err != nil {
		return nil, err
	}
	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionRecvonly,
	}); err != nil {
		return nil, err
	}
	if _, err := pc.CreateDataChannel("dataSendChannel", nil); err != nil {
		return nil, err
	}

	h264Ch := make(chan []byte, 8) // keyframes; the first ones are often damaged
	errCh := make(chan error, 1)
	var once sync.Once
	finishErr := func(e error) {
		once.Do(func() { errCh <- e })
	}

	var sdpParamSets []byte
	var sdpMu sync.Mutex

	pc.OnConnectionStateChange(func(st webrtc.PeerConnectionState) {
		if st == webrtc.PeerConnectionStateFailed {
			finishErr(errors.New("webrtc connection failed"))
		}
	})

	pc.OnTrack(func(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		if track.Kind() != webrtc.RTPCodecTypeVideo {
			// Drain audio so buffers don't stall.
			go func() {
				buf := make([]byte, 1500)
				for {
					if _, _, err := track.Read(buf); err != nil {
						return
					}
				}
			}()
			return
		}

		// Request an immediate IDR keyframe via RTCP PLI until we finish.
		pliDone := make(chan struct{})
		go func() {
			sendPLI := func() {
				_ = pc.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: uint32(track.SSRC())}})
			}
			sendPLI()
			t := time.NewTicker(600 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-pliDone:
					return
				case <-ctx.Done():
					return
				case <-t.C:
					sendPLI()
				}
			}
		}()

		go func() {
			defer close(pliDone)
			var depkt codecs.H264Packet
			var sps, pps []byte
			var idr bytes.Buffer
			inIDR := false

			sdpMu.Lock()
			if len(sdpParamSets) > 0 {
				sps = append([]byte(nil), sdpParamSets...)
			}
			sdpMu.Unlock()

			for {
				pkt, _, err := track.ReadRTP()
				if err != nil {
					finishErr(fmt.Errorf("read video RTP: %w", err))
					return
				}
				if len(pkt.Payload) == 0 {
					continue
				}
				chunk, err := depkt.Unmarshal(pkt.Payload)
				if err != nil || len(chunk) == 0 {
					continue
				}

				if bytes.HasPrefix(chunk, annexBStart) {
					nals := splitAnnexBNALs(chunk)
					for _, nal := range nals {
						if len(nal) == 0 {
							continue
						}
						nalType := nal[0] & 0x1f
						switch nalType {
						case 7:
							sps = append(append([]byte(nil), annexBStart...), nal...)
						case 8:
							pps = append(append([]byte(nil), annexBStart...), nal...)
						case 5:
							if !inIDR {
								idr.Reset()
								inIDR = true
							}
							idr.Write(annexBStart)
							idr.Write(nal)
						default:
							if inIDR {
								idr.Write(annexBStart)
								idr.Write(nal)
							}
						}
					}
				} else if inIDR {
					// Continuation fragment of an active FU-A IDR NAL unit.
					idr.Write(chunk)
				}

				if inIDR && pkt.Marker {
					inIDR = false
					if idr.Len() == 0 || len(sps) == 0 {
						continue
					}
					var full bytes.Buffer
					full.Write(sps)
					if len(pps) > 0 {
						full.Write(pps)
					}
					full.Write(idr.Bytes())
					select {
					case h264Ch <- full.Bytes():
					default: // still decoding earlier ones
					}
				}
			}
		}()
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		return nil, err
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		return nil, err
	}

	stream, err := GenerateWebRTCStream(ctx, dev.Slug, offer.SDP)
	if err != nil {
		return nil, err
	}

	if ps := extractSpropParameterSets(stream.AnswerSDP); len(ps) > 0 {
		sdpMu.Lock()
		sdpParamSets = ps
		sdpMu.Unlock()
	}

	if err := pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeAnswer,
		SDP:  stream.AnswerSDP,
	}); err != nil {
		return nil, fmt.Errorf("set remote SDP answer: %w", err)
	}

	jpg, err := firstIntactFrame(ctx, h264Ch, errCh, decodeH264ToJPEG)
	if err != nil {
		return nil, fmt.Errorf("live video frame from %s: %w", dev.Name, err)
	}
	return jpg, nil
}

// firstIntactFrame decodes keyframes until one is undamaged. Joining a stream midway, or a change of
// its resolution, leaves keyframes with missing parts.
func firstIntactFrame(ctx context.Context, frames <-chan []byte, errs <-chan error, decode func(context.Context, []byte) ([]byte, error)) ([]byte, error) {
	var lastErr error
	for {
		select {
		case f := <-frames:
			jpg, err := decode(ctx, f)
			if err == nil {
				return jpg, nil
			}
			lastErr = err
		case err := <-errs:
			return nil, errors.Join(err, lastErr)
		case <-ctx.Done():
			return nil, errors.Join(errors.New("timed out"), lastErr)
		}
	}
}

func splitAnnexBNALs(b []byte) [][]byte {
	var out [][]byte
	for {
		idx := bytes.Index(b, annexBStart)
		if idx < 0 {
			break
		}
		b = b[idx+len(annexBStart):]
		next := bytes.Index(b, annexBStart)
		if next < 0 {
			if len(b) > 0 {
				out = append(out, b)
			}
			break
		}
		if next > 0 {
			out = append(out, b[:next])
		}
		b = b[next:]
	}
	return out
}

func extractSpropParameterSets(sdp string) []byte {
	var out bytes.Buffer
	for _, line := range strings.Split(sdp, "\n") {
		idx := strings.Index(line, "sprop-parameter-sets=")
		if idx < 0 {
			continue
		}
		val := strings.TrimSpace(line[idx+len("sprop-parameter-sets="):])
		if semi := strings.IndexAny(val, "; \r"); semi >= 0 {
			val = val[:semi]
		}
		for _, part := range strings.Split(val, ",") {
			if dec, err := base64.StdEncoding.DecodeString(strings.TrimSpace(part)); err == nil && len(dec) > 0 {
				out.Write(annexBStart)
				out.Write(dec)
			}
		}
		if out.Len() > 0 {
			return out.Bytes()
		}
	}
	return nil
}

// decodeH264ToJPEG fails on a damaged frame, which ffmpeg would otherwise fill up with grey.
func decodeH264ToJPEG(ctx context.Context, annexB []byte) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "ffmpeg",
		"-hide_banner", "-loglevel", "error",
		"-xerror", "-err_detect", "explode",
		"-f", "h264", "-i", "pipe:0",
		"-frames:v", "1",
		"-q:v", "2",
		"-f", "image2", "-vcodec", "mjpeg", "pipe:1",
	)
	cmd.Stdin = bytes.NewReader(annexB)
	var out, errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("ffmpeg decode failed: %w (%s)", err, strings.TrimSpace(errBuf.String()))
	}
	if out.Len() == 0 {
		return nil, errors.New("ffmpeg produced empty JPEG")
	}
	return out.Bytes(), nil
}
