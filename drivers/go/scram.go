package sprig

// SCRAM-SHA-256's client side (RFC 5802, RFC 7677), without channel binding.

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
)

type scram struct {
	user, password string
	cnonce         string
	firstBare      string
	serverSig      []byte
}

func newScram(user, password string) *scram {
	b := make([]byte, 18)
	_, _ = rand.Read(b)
	return &scram{user: user, password: password, cnonce: base64.StdEncoding.EncodeToString(b)}
}

func saslName(s string) string {
	return strings.NewReplacer("=", "=3D", ",", "=2C").Replace(s)
}

func (s *scram) first() []byte {
	s.firstBare = "n=" + saslName(s.user) + ",r=" + s.cnonce
	return []byte("n,," + s.firstBare)
}

func hmacSHA256(key []byte, msg string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(msg))
	return h.Sum(nil)
}

// final answers the server-first-message.
func (s *scram) final(serverFirst []byte) ([]byte, error) {
	var nonce, salt string
	iters := 0
	for _, part := range strings.Split(string(serverFirst), ",") {
		switch {
		case strings.HasPrefix(part, "r="):
			nonce = part[2:]
		case strings.HasPrefix(part, "s="):
			salt = part[2:]
		case strings.HasPrefix(part, "i="):
			iters, _ = strconv.Atoi(part[2:])
		}
	}
	if !strings.HasPrefix(nonce, s.cnonce) || salt == "" || iters <= 0 {
		return nil, errors.New("sprig: a bad SCRAM challenge")
	}
	rawSalt, err := base64.StdEncoding.DecodeString(salt)
	if err != nil {
		return nil, err
	}
	salted, err := pbkdf2.Key(sha256.New, s.password, rawSalt, iters, sha256.Size)
	if err != nil {
		return nil, err
	}
	clientKey := hmacSHA256(salted, "Client Key")
	stored := sha256.Sum256(clientKey)
	withoutProof := "c=biws,r=" + nonce
	auth := s.firstBare + "," + string(serverFirst) + "," + withoutProof
	sig := hmacSHA256(stored[:], auth)
	proof := make([]byte, len(clientKey))
	for i := range clientKey {
		proof[i] = clientKey[i] ^ sig[i]
	}
	s.serverSig = hmacSHA256(hmacSHA256(salted, "Server Key"), auth)
	return []byte(withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)), nil
}

// verify checks the server-final-message: the server knows the verifier.
func (s *scram) verify(serverFinal []byte) bool {
	v, ok := strings.CutPrefix(string(serverFinal), "v=")
	if !ok {
		return false
	}
	got, err := base64.StdEncoding.DecodeString(v)
	return err == nil && hmac.Equal(got, s.serverSig)
}
