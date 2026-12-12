// Package record defines the self-describing records that the telegram
// backend posts to its channel.
//
// A record is the text of a message: Prefix followed by the base64url
// (no padding) encoding of a JSON object.
package record

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

const (
	// Prefix starts the text of every record.
	Prefix = "rtg1:"
	// RootID is the id of the root directory.
	RootID = "root"
	// version is the only record version.
	version = 1
)

// Kind is the type of a record.
type Kind string

// The record kinds.
const (
	KindGenesis Kind = "g"  // marks the channel as a store
	KindPart    Kind = "p"  // one part of a file
	KindDir     Kind = "d"  // mkdir
	KindEmpty   Kind = "e"  // empty file
	KindMove    Kind = "mv" // rename or move
	KindModTime Kind = "mt" // set modtime
)

// ErrNotRecord is returned by Decode for text without the Prefix.
var ErrNotRecord = errors.New("telegram: not a record")

// Record is the decoded form of a record. See the design spec for which
// kinds carry which fields.
type Record struct {
	V        int    `json:"v"`
	K        Kind   `json:"k"`
	ID       string `json:"id,omitempty"`
	Index    int    `json:"i,omitempty"`
	Offset   int64  `json:"o,omitempty"`
	PartSize int64  `json:"ps,omitempty"`
	Count    int    `json:"n,omitempty"`
	Parent   string `json:"p,omitempty"`
	Name     string `json:"nm,omitempty"`
	Size     int64  `json:"sz,omitempty"`
	ModTime  int64  `json:"mt,omitempty"`
	MD5      string `json:"md5,omitempty"`
	SHA1     string `json:"sha1,omitempty"`
	Nonce    string `json:"u,omitempty"`
}

// IsLast reports whether r is the last part of a file, the one that
// carries the file's metadata.
func (r Record) IsLast() bool { return r.K == KindPart && r.Count > 0 }

func isHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func checkID(what, s string, allowRoot bool) error {
	if (allowRoot && s == RootID) || isHex(s, 32) {
		return nil
	}
	return fmt.Errorf("telegram: record: bad %s %q", what, s)
}

func checkName(s string) error {
	switch {
	case s == "":
		return errors.New("telegram: record: empty name")
	case !utf8.ValidString(s):
		return errors.New("telegram: record: name is not valid UTF-8")
	case strings.Contains(s, "/"):
		return errors.New("telegram: record: name contains /")
	}
	return nil
}

func checkNonce(s string) error {
	if s == "" {
		return errors.New("telegram: record: missing nonce")
	}
	return nil
}

// checkHashes validates the digests; they are required if need is set.
func checkHashes(r Record, need bool) error {
	if (need || r.MD5 != "") && !isHex(r.MD5, 32) {
		return errors.New("telegram: record: bad md5")
	}
	if (need || r.SHA1 != "") && !isHex(r.SHA1, 40) {
		return errors.New("telegram: record: bad sha1")
	}
	return nil
}

// Validate checks that r is well formed for its kind.
func (r Record) Validate() error {
	if r.V != 0 && r.V != version {
		return fmt.Errorf("telegram: record: unsupported version %d", r.V)
	}
	switch r.K {
	case KindGenesis:
		return checkNonce(r.Nonce)
	case KindPart:
		return r.validatePart()
	case KindDir, KindEmpty, KindMove:
		if err := checkID("id", r.ID, false); err != nil {
			return err
		}
		if err := checkID("parent", r.Parent, true); err != nil {
			return err
		}
		if err := checkName(r.Name); err != nil {
			return err
		}
		if err := checkNonce(r.Nonce); err != nil {
			return err
		}
		return checkHashes(r, false)
	case KindModTime:
		if err := checkID("id", r.ID, false); err != nil {
			return err
		}
		return checkNonce(r.Nonce)
	}
	return fmt.Errorf("telegram: record: unknown kind %q", r.K)
}

func (r Record) validatePart() error {
	if err := checkID("id", r.ID, false); err != nil {
		return err
	}
	if r.PartSize <= 0 {
		return errors.New("telegram: record: part size must be positive")
	}
	if r.Offset < 0 || r.Index < 0 || r.Count < 0 {
		return errors.New("telegram: record: negative part field")
	}
	if !r.IsLast() {
		return nil
	}
	if r.Index != r.Count-1 {
		return fmt.Errorf("telegram: record: last part index %d, count %d", r.Index, r.Count)
	}
	if err := checkID("parent", r.Parent, true); err != nil {
		return err
	}
	if err := checkName(r.Name); err != nil {
		return err
	}
	if err := checkHashes(r, true); err != nil {
		return err
	}
	if r.Size != r.Offset+r.PartSize {
		return fmt.Errorf("telegram: record: size %d != offset %d + part size %d", r.Size, r.Offset, r.PartSize)
	}
	return nil
}

// Encode validates r, sets its version and returns the text of the record.
func Encode(r Record) (string, error) {
	if err := r.Validate(); err != nil {
		return "", err
	}
	r.V = version
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(r); err != nil {
		return "", err
	}
	return Prefix + base64.RawURLEncoding.EncodeToString(bytes.TrimSuffix(buf.Bytes(), []byte("\n"))), nil
}

// Decode parses and validates the text of a record. It returns
// ErrNotRecord if s does not start with Prefix, and another error if it
// does but is not a valid record.
func Decode(s string) (Record, error) {
	body, ok := strings.CutPrefix(s, Prefix)
	if !ok {
		return Record{}, ErrNotRecord
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		return Record{}, fmt.Errorf("telegram: record: bad base64: %w", err)
	}
	var r Record
	if err := json.Unmarshal(raw, &r); err != nil {
		return Record{}, fmt.Errorf("telegram: record: bad JSON: %w", err)
	}
	if r.V != version {
		return Record{}, fmt.Errorf("telegram: record: unsupported version %d", r.V)
	}
	if err := r.Validate(); err != nil {
		return Record{}, err
	}
	return r, nil
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand does not fail on supported platforms
	}
	return hex.EncodeToString(b)
}

// NewID returns a new random id: 32 hex characters.
func NewID() string { return randomHex(16) }

// NewNonce returns a new random nonce: 16 hex characters.
func NewNonce() string { return randomHex(8) }
