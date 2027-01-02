package nest

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"
)

func TestFirstIntactFrame(t *testing.T) {
	decode := func(_ context.Context, b []byte) ([]byte, error) {
		if string(b) == "bad" {
			return nil, errors.New("damaged")
		}
		return b, nil
	}
	frames := make(chan []byte, 3)
	frames <- []byte("bad")
	frames <- []byte("bad")
	frames <- []byte("good")
	if got, err := firstIntactFrame(context.Background(), frames, nil, decode); err != nil || string(got) != "good" {
		t.Errorf("got %q, %v", got, err)
	}

	errs := make(chan error, 1)
	errs <- errors.New("connection failed")
	if _, err := firstIntactFrame(context.Background(), nil, errs, decode); err == nil || !strings.Contains(err.Error(), "connection failed") {
		t.Errorf("stream error lost: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := firstIntactFrame(ctx, nil, nil, decode); err == nil {
		t.Error("no error without any frame")
	}
}

func TestDecodeH264RejectsDamagedFrames(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("needs ffmpeg")
	}
	h264, err := exec.Command("ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=384x512", "-frames:v", "1",
		"-c:v", "libx264", "-pix_fmt", "yuv420p", "-f", "h264", "pipe:1").Output()
	if err != nil {
		t.Skip("ffmpeg without libx264")
	}
	if jpg, err := decodeH264ToJPEG(t.Context(), h264); err != nil || !bytes.HasPrefix(jpg, []byte{0xff, 0xd8}) {
		t.Errorf("intact frame: %d bytes, %v", len(jpg), err)
	}
	if _, err := decodeH264ToJPEG(t.Context(), h264[:len(h264)/2]); err == nil {
		t.Error("a truncated frame must fail")
	}
}
