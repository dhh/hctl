package myq

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha512"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"time"

	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/curve25519"
	"golang.org/x/crypto/hkdf"
)

// TLV8 tag constants from HAP R2 Table 4-6.
const (
	tlvMethod        byte = 0x00
	tlvIdentifier    byte = 0x01
	tlvSalt          byte = 0x02
	tlvPublicKey     byte = 0x03
	tlvProof         byte = 0x04
	tlvEncryptedData byte = 0x05
	tlvState         byte = 0x06
	tlvError         byte = 0x07
	tlvSignature     byte = 0x0A
)

type tlvItem struct {
	Tag byte
	Val []byte
}

func encodeTLV(items ...tlvItem) []byte {
	var buf bytes.Buffer
	for _, it := range items {
		v := it.Val
		if len(v) == 0 {
			buf.WriteByte(it.Tag)
			buf.WriteByte(0)
			continue
		}
		for len(v) > 0 {
			chunk := v
			if len(chunk) > 255 {
				chunk = v[:255]
			}
			buf.WriteByte(it.Tag)
			buf.WriteByte(byte(len(chunk)))
			buf.Write(chunk)
			v = v[len(chunk):]
		}
	}
	return buf.Bytes()
}

func decodeTLV(b []byte) (map[byte][]byte, error) {
	out := map[byte][]byte{}
	for len(b) > 0 {
		if len(b) < 2 {
			return nil, errors.New("truncated TLV8")
		}
		tag := b[0]
		ln := int(b[1])
		b = b[2:]
		if len(b) < ln {
			return nil, errors.New("truncated TLV8 value")
		}
		out[tag] = append(out[tag], b[:ln]...)
		b = b[ln:]
	}
	return out, nil
}

func hkdfSHA512(secret, salt, info []byte) ([]byte, error) {
	r := hkdf.New(sha512.New, secret, salt, info)
	key := make([]byte, 32)
	if _, err := io.ReadFull(r, key); err != nil {
		return nil, err
	}
	return key, nil
}

func chachaSeal(key, nonce8, aad, plaintext []byte) ([]byte, error) {
	aead, err := chacha20poly1305.New(key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, 12)
	copy(nonce[4:], nonce8)
	return aead.Seal(nil, nonce, plaintext, aad), nil
}

func chachaOpen(key, nonce8, aad, ciphertext []byte) ([]byte, error) {
	aead, err := chacha20poly1305.New(key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, 12)
	copy(nonce[4:], nonce8)
	return aead.Open(nil, nonce, ciphertext, aad)
}

func hapHTTPExchange(conn net.Conn, host, method, path, contentType string, body []byte) (int, []byte, error) {
	var req bytes.Buffer
	fmt.Fprintf(&req, "%s %s HTTP/1.1\r\nHost: %s\r\n", method, path, host)
	if contentType != "" {
		fmt.Fprintf(&req, "Content-Type: %s\r\n", contentType)
	}
	if len(body) > 0 {
		fmt.Fprintf(&req, "Content-Length: %d\r\n", len(body))
	}
	req.WriteString("\r\n")
	req.Write(body)
	if _, err := conn.Write(req.Bytes()); err != nil {
		return 0, nil, err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, b, err
}

// hapSession wraps a verified HAP-IP TCP connection with ChaCha20-Poly1305 framing.
type hapSession struct {
	conn     net.Conn
	host     string
	writeKey []byte
	readKey  []byte
	writeCnt uint64
	readCnt  uint64
	rbuf     bytes.Buffer
}

func (s *hapSession) Close() error {
	if s.conn != nil {
		return s.conn.Close()
	}
	return nil
}

func (s *hapSession) writeEncrypted(plain []byte) error {
	for len(plain) > 0 {
		chunk := plain
		if len(chunk) > 1024 {
			chunk = plain[:1024]
		}
		var aad [2]byte
		binary.LittleEndian.PutUint16(aad[:], uint16(len(chunk)))
		var nonce [8]byte
		binary.LittleEndian.PutUint64(nonce[:], s.writeCnt)
		s.writeCnt++
		ct, err := chachaSeal(s.writeKey, nonce[:], aad[:], chunk)
		if err != nil {
			return err
		}
		frame := append(aad[:], ct...)
		if _, err := s.conn.Write(frame); err != nil {
			return err
		}
		plain = plain[len(chunk):]
	}
	return nil
}

func (s *hapSession) Read(p []byte) (int, error) {
	if s.rbuf.Len() > 0 {
		return s.rbuf.Read(p)
	}
	var aad [2]byte
	if _, err := io.ReadFull(s.conn, aad[:]); err != nil {
		return 0, err
	}
	ln := int(binary.LittleEndian.Uint16(aad[:]))
	ct := make([]byte, ln+16)
	if _, err := io.ReadFull(s.conn, ct); err != nil {
		return 0, err
	}
	var nonce [8]byte
	binary.LittleEndian.PutUint64(nonce[:], s.readCnt)
	s.readCnt++
	pt, err := chachaOpen(s.readKey, nonce[:], aad[:], ct)
	if err != nil {
		return 0, fmt.Errorf("hap decrypt frame: %w", err)
	}
	s.rbuf.Write(pt)
	return s.rbuf.Read(p)
}

func (s *hapSession) doJSON(method, path string, reqBody any, dst any) (int, []byte, error) {
	var body []byte
	if reqBody != nil {
		var err error
		body, err = json.Marshal(reqBody)
		if err != nil {
			return 0, nil, err
		}
	}
	var req bytes.Buffer
	fmt.Fprintf(&req, "%s %s HTTP/1.1\r\nHost: %s\r\n", method, path, s.host)
	if len(body) > 0 {
		fmt.Fprintf(&req, "Content-Type: application/hap+json\r\nContent-Length: %d\r\n", len(body))
	}
	req.WriteString("\r\n")
	req.Write(body)
	if err := s.writeEncrypted(req.Bytes()); err != nil {
		return 0, nil, err
	}
	resp, err := http.ReadResponse(bufio.NewReader(s), nil)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	if dst != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, dst); err != nil {
			return resp.StatusCode, raw, err
		}
	}
	return resp.StatusCode, raw, nil
}

// pairVerify establishes a verified, encrypted HAP-IP session using stored long-term keys.
func pairVerify(ctx context.Context, cfg PairingConfig) (*hapSession, error) {
	port := cfg.AccessoryPort
	if port == 0 {
		port = 80
	}
	addr := net.JoinHostPort(cfg.AccessoryIP, fmt.Sprintf("%d", port))
	d := net.Dialer{Timeout: 4 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", addr, err)
	}
	_ = conn.SetDeadline(time.Now().Add(8 * time.Second))
	cleanup := true
	defer func() {
		if cleanup {
			_ = conn.Close()
		}
	}()

	var ephPriv [32]byte
	if _, err := rand.Read(ephPriv[:]); err != nil {
		return nil, err
	}
	ephPub, err := curve25519.X25519(ephPriv[:], curve25519.Basepoint)
	if err != nil {
		return nil, err
	}

	// M1 -> M2
	m1 := encodeTLV(
		tlvItem{Tag: tlvState, Val: []byte{0x01}},
		tlvItem{Tag: tlvPublicKey, Val: ephPub},
	)
	code, rawM2, err := hapHTTPExchange(conn, addr, http.MethodPost, "/pair-verify", "application/pairing+tlv8", m1)
	if err != nil {
		return nil, fmt.Errorf("pair-verify M1: %w", err)
	}
	if code != 200 {
		return nil, fmt.Errorf("pair-verify M1 http %d", code)
	}
	m2, err := decodeTLV(rawM2)
	if err != nil {
		return nil, fmt.Errorf("decode M2: %w", err)
	}
	if e := m2[tlvError]; len(e) > 0 {
		return nil, fmt.Errorf("pair-verify M2 error 0x%02x", e[0])
	}
	accEphPub := m2[tlvPublicKey]
	if len(accEphPub) != 32 {
		return nil, errors.New("invalid accessory ephemeral public key")
	}

	shared, err := curve25519.X25519(ephPriv[:], accEphPub)
	if err != nil {
		return nil, err
	}
	verifyKey, err := hkdfSHA512(shared, []byte("Pair-Verify-Encrypt-Salt"), []byte("Pair-Verify-Encrypt-Info"))
	if err != nil {
		return nil, err
	}
	subPlain, err := chachaOpen(verifyKey, []byte("PV-Msg02"), nil, m2[tlvEncryptedData])
	if err != nil {
		return nil, fmt.Errorf("decrypt M2: %w", err)
	}
	sub, err := decodeTLV(subPlain)
	if err != nil {
		return nil, err
	}

	accLTPK, err := hex.DecodeString(strings.TrimSpace(cfg.AccessoryLTPK))
	if err != nil || len(accLTPK) != ed25519.PublicKeySize {
		return nil, errors.New("invalid stored AccessoryLTPK")
	}
	var accInfo bytes.Buffer
	accInfo.Write(accEphPub)
	accInfo.Write(sub[tlvIdentifier])
	accInfo.Write(ephPub)
	if !ed25519.Verify(ed25519.PublicKey(accLTPK), accInfo.Bytes(), sub[tlvSignature]) {
		return nil, errors.New("accessory signature verification failed")
	}

	// M3 -> M4
	iosSeed, err := hex.DecodeString(strings.TrimSpace(cfg.IOSDeviceLTSK))
	if err != nil || len(iosSeed) != ed25519.SeedSize {
		return nil, errors.New("invalid stored iOSDeviceLTSK")
	}
	iosPriv := ed25519.NewKeyFromSeed(iosSeed)

	var iosInfo bytes.Buffer
	iosInfo.Write(ephPub)
	iosInfo.WriteString(cfg.IOSPairingID)
	iosInfo.Write(accEphPub)
	sig := ed25519.Sign(iosPriv, iosInfo.Bytes())

	subM3 := encodeTLV(
		tlvItem{Tag: tlvIdentifier, Val: []byte(cfg.IOSPairingID)},
		tlvItem{Tag: tlvSignature, Val: sig},
	)
	encM3, err := chachaSeal(verifyKey, []byte("PV-Msg03"), nil, subM3)
	if err != nil {
		return nil, err
	}
	m3 := encodeTLV(
		tlvItem{Tag: tlvState, Val: []byte{0x03}},
		tlvItem{Tag: tlvEncryptedData, Val: encM3},
	)
	code, rawM4, err := hapHTTPExchange(conn, addr, http.MethodPost, "/pair-verify", "application/pairing+tlv8", m3)
	if err != nil {
		return nil, fmt.Errorf("pair-verify M3: %w", err)
	}
	if code != 200 {
		return nil, fmt.Errorf("pair-verify M3 http %d", code)
	}
	m4, err := decodeTLV(rawM4)
	if err != nil {
		return nil, err
	}
	if e := m4[tlvError]; len(e) > 0 {
		return nil, fmt.Errorf("pair-verify M4 error 0x%02x", e[0])
	}

	writeKey, err := hkdfSHA512(shared, []byte("Control-Salt"), []byte("Control-Write-Encryption-Key"))
	if err != nil {
		return nil, err
	}
	readKey, err := hkdfSHA512(shared, []byte("Control-Salt"), []byte("Control-Read-Encryption-Key"))
	if err != nil {
		return nil, err
	}

	cleanup = false
	return &hapSession{
		conn:     conn,
		host:     addr,
		writeKey: writeKey,
		readKey:  readKey,
	}, nil
}

// RFC 5054 3072-bit SRP-6a prime N (used by Apple HAP Pair-Setup).
const srp3072NHex = "" +
	"FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E08" +
	"8A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B" +
	"302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9" +
	"A637ED6B0BFF5CB6F406B7EDEE386BFB5A899FA5AE9F24117C4B1FE6" +
	"49286651ECE45B3DC2007CB8A163BF0598DA48361C55D39A69163FA8" +
	"FD24CF5F83655D23DCA3AD961C62F356208552BB9ED529077096966D" +
	"670C354E4ABC9804F1746C08CA18217C32905E462E36CE3BE39E772C" +
	"180E86039B2783A2EC07A28FB5C55DF06F4C52C9DE2BCBF695581718" +
	"3995497CEA956AE515D2261898FA051015728E5A8AAAC42DAD33170D" +
	"04507A33A85521ABDF1CBA64ECFB850458DBEF0A8AEA71575D060C7D" +
	"B3970F85A6E1E4C7ABF5AE8CDB0933D71E8C94E04A25619DCEE3D226" +
	"1AD2EE6BF12FFA06D98A0864D87602733EC86A64521F2B18177B200C" +
	"BBE117577A615D6C770988C0BAD946E208E24FA074E5AB3143DB5BFC" +
	"E0FD108E4B82D120A93AD2CAFFFFFFFFFFFFFFFF"

func padBigInt(n *big.Int, size int) []byte {
	b := n.Bytes()
	if len(b) >= size {
		return b[len(b)-size:]
	}
	out := make([]byte, size)
	copy(out[size-len(b):], b)
	return out
}

func sha512Sum(parts ...[]byte) []byte {
	h := sha512.New()
	for _, p := range parts {
		h.Write(p)
	}
	return h.Sum(nil)
}

// pairSetup executes HAP Pair-Setup (M1-M6) with an unpaired accessory using its XXX-XX-XXX PIN.
func pairSetup(ctx context.Context, ip string, port int, pin string) (PairingConfig, error) {
	if port == 0 {
		port = 80
	}
	addr := net.JoinHostPort(ip, fmt.Sprintf("%d", port))
	d := net.Dialer{Timeout: 5 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return PairingConfig{}, fmt.Errorf("connect to %s: %w", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))

	// M1 -> M2
	m1 := encodeTLV(
		tlvItem{Tag: tlvMethod, Val: []byte{0x00}},
		tlvItem{Tag: tlvState, Val: []byte{0x01}},
	)
	code, rawM2, err := hapHTTPExchange(conn, addr, http.MethodPost, "/pair-setup", "application/pairing+tlv8", m1)
	if err != nil || code != 200 {
		return PairingConfig{}, fmt.Errorf("pair-setup M1 failed (http %d): %v", code, err)
	}
	m2, err := decodeTLV(rawM2)
	if err != nil {
		return PairingConfig{}, err
	}
	if e := m2[tlvError]; len(e) > 0 {
		return PairingConfig{}, fmt.Errorf("pair-setup M2 error 0x%02x (already paired?)", e[0])
	}
	salt := m2[tlvSalt]
	BBytes := m2[tlvPublicKey]
	if len(salt) == 0 || len(BBytes) == 0 {
		return PairingConfig{}, errors.New("pair-setup M2 missing salt or public key")
	}

	// SRP-6a client calculation (RFC 5054 3072-bit, g=5, SHA-512)
	N, _ := new(big.Int).SetString(srp3072NHex, 16)
	g := big.NewInt(5)
	nLen := len(N.Bytes()) // 384 bytes
	B := new(big.Int).SetBytes(BBytes)
	if new(big.Int).Mod(B, N).Sign() == 0 {
		return PairingConfig{}, errors.New("invalid SRP server public key B")
	}

	aBytes := make([]byte, 32)
	_, _ = rand.Read(aBytes)
	a := new(big.Int).SetBytes(aBytes)
	A := new(big.Int).Exp(g, a, N)
	ABytes := padBigInt(A, nLen)

	k := new(big.Int).SetBytes(sha512Sum(padBigInt(N, nLen), padBigInt(g, nLen)))
	u := new(big.Int).SetBytes(sha512Sum(ABytes, padBigInt(B, nLen)))
	inner := sha512Sum([]byte("Pair-Setup:" + pin))
	x := new(big.Int).SetBytes(sha512Sum(salt, inner))

	// S = (B - k * g^x)^(a + u*x) mod N
	gx := new(big.Int).Exp(g, x, N)
	kgx := new(big.Int).Mod(new(big.Int).Mul(k, gx), N)
	base := new(big.Int).Sub(B, kgx)
	base.Mod(base, N)
	exp := new(big.Int).Add(a, new(big.Int).Mul(u, x))
	S := new(big.Int).Exp(base, exp, N)
	K := sha512Sum(S.Bytes())

	hN := sha512Sum(padBigInt(N, nLen))
	hG := sha512Sum(g.Bytes())
	hXor := make([]byte, len(hN))
	for i := range hN {
		hXor[i] = hN[i] ^ hG[i]
	}
	hI := sha512Sum([]byte("Pair-Setup"))
	M1Proof := sha512Sum(hXor, hI, salt, ABytes, padBigInt(B, nLen), K)

	// M3 -> M4
	m3 := encodeTLV(
		tlvItem{Tag: tlvState, Val: []byte{0x03}},
		tlvItem{Tag: tlvPublicKey, Val: ABytes},
		tlvItem{Tag: tlvProof, Val: M1Proof},
	)
	code, rawM4, err := hapHTTPExchange(conn, addr, http.MethodPost, "/pair-setup", "application/pairing+tlv8", m3)
	if err != nil || code != 200 {
		return PairingConfig{}, fmt.Errorf("pair-setup M3 failed (http %d): %v", code, err)
	}
	m4, err := decodeTLV(rawM4)
	if err != nil {
		return PairingConfig{}, err
	}
	if e := m4[tlvError]; len(e) > 0 {
		return PairingConfig{}, fmt.Errorf("pair-setup M4 error 0x%02x (check setup code)", e[0])
	}
	expectedM2 := sha512Sum(ABytes, M1Proof, K)
	if !bytes.Equal(m4[tlvProof], expectedM2) {
		return PairingConfig{}, errors.New("SRP server proof mismatch")
	}

	// M5 -> M6: Exchange Ed25519 long-term identity keys
	iosPub, iosPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return PairingConfig{}, err
	}
	idBytes := make([]byte, 16)
	_, _ = rand.Read(idBytes)
	iosPairingID := fmt.Sprintf("%x-%x-%x-%x-%x", idBytes[0:4], idBytes[4:6], idBytes[6:8], idBytes[8:10], idBytes[10:16])

	iosSignKey, err := hkdfSHA512(K, []byte("Pair-Setup-Controller-Sign-Salt"), []byte("Pair-Setup-Controller-Sign-Info"))
	if err != nil {
		return PairingConfig{}, err
	}
	var iosDevInfo bytes.Buffer
	iosDevInfo.Write(iosSignKey)
	iosDevInfo.WriteString(iosPairingID)
	iosDevInfo.Write(iosPub)
	iosSig := ed25519.Sign(iosPriv, iosDevInfo.Bytes())

	encKey, err := hkdfSHA512(K, []byte("Pair-Setup-Encrypt-Salt"), []byte("Pair-Setup-Encrypt-Info"))
	if err != nil {
		return PairingConfig{}, err
	}
	subM5 := encodeTLV(
		tlvItem{Tag: tlvIdentifier, Val: []byte(iosPairingID)},
		tlvItem{Tag: tlvPublicKey, Val: iosPub},
		tlvItem{Tag: tlvSignature, Val: iosSig},
	)
	encM5, err := chachaSeal(encKey, []byte("PS-Msg05"), nil, subM5)
	if err != nil {
		return PairingConfig{}, err
	}
	m5 := encodeTLV(
		tlvItem{Tag: tlvState, Val: []byte{0x05}},
		tlvItem{Tag: tlvEncryptedData, Val: encM5},
	)
	code, rawM6, err := hapHTTPExchange(conn, addr, http.MethodPost, "/pair-setup", "application/pairing+tlv8", m5)
	if err != nil || code != 200 {
		return PairingConfig{}, fmt.Errorf("pair-setup M5 failed (http %d): %v", code, err)
	}
	m6, err := decodeTLV(rawM6)
	if err != nil {
		return PairingConfig{}, err
	}
	if e := m6[tlvError]; len(e) > 0 {
		return PairingConfig{}, fmt.Errorf("pair-setup M6 error 0x%02x", e[0])
	}
	subM6Plain, err := chachaOpen(encKey, []byte("PS-Msg06"), nil, m6[tlvEncryptedData])
	if err != nil {
		return PairingConfig{}, fmt.Errorf("decrypt M6: %w", err)
	}
	subM6, err := decodeTLV(subM6Plain)
	if err != nil {
		return PairingConfig{}, err
	}
	accID := string(subM6[tlvIdentifier])
	accLTPK := subM6[tlvPublicKey]
	if len(accLTPK) != ed25519.PublicKeySize {
		return PairingConfig{}, errors.New("invalid accessory LTPK in M6")
	}
	accSignKey, err := hkdfSHA512(K, []byte("Pair-Setup-Accessory-Sign-Salt"), []byte("Pair-Setup-Accessory-Sign-Info"))
	if err != nil {
		return PairingConfig{}, err
	}
	var accDevInfo bytes.Buffer
	accDevInfo.Write(accSignKey)
	accDevInfo.WriteString(accID)
	accDevInfo.Write(accLTPK)
	if !ed25519.Verify(ed25519.PublicKey(accLTPK), accDevInfo.Bytes(), subM6[tlvSignature]) {
		return PairingConfig{}, errors.New("accessory M6 signature verification failed")
	}

	return PairingConfig{
		AccessoryPairingID: accID,
		AccessoryLTPK:      hex.EncodeToString(accLTPK),
		IOSPairingID:       iosPairingID,
		IOSDeviceLTSK:      hex.EncodeToString(iosPriv.Seed()),
		IOSDeviceLTPK:      hex.EncodeToString(iosPub),
		AccessoryIP:        ip,
		AccessoryPort:      port,
	}, nil
}
