package record

import (
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	id1  = "0123456789abcdef0123456789abcdef"
	id2  = "fedcba9876543210fedcba9876543210"
	md5h = "d41d8cd98f00b204e9800998ecf8427e"
	sha1 = "da39a3ee5e6b4b0d3255bfef95601890afd80709"
)

func lastPart() Record {
	return Record{K: KindPart, ID: id1, Index: 2, Offset: 200, PartSize: 50, Count: 3,
		Parent: RootID, Name: "a<b>&é.bin", Size: 250, ModTime: 1700000000123456789, MD5: md5h, SHA1: sha1}
}

func TestRoundTrip(t *testing.T) {
	recs := []Record{
		{K: KindGenesis, Nonce: NewNonce()},
		{K: KindPart, ID: id1, Index: 0, Offset: 0, PartSize: 100},
		lastPart(),
		{K: KindDir, ID: id1, Parent: RootID, Name: "dir", ModTime: 5, Nonce: NewNonce()},
		{K: KindEmpty, ID: id2, Parent: id1, Name: "empty", ModTime: 5, MD5: md5h, SHA1: sha1, Nonce: NewNonce()},
		{K: KindMove, ID: id2, Parent: RootID, Name: "new", Nonce: NewNonce()},
		{K: KindModTime, ID: id2, ModTime: 9, Nonce: NewNonce()},
	}
	ok := regexp.MustCompile(`^[A-Za-z0-9_:-]+$`)
	for _, r := range recs {
		t.Run(string(r.K), func(t *testing.T) {
			s, err := Encode(r)
			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(s, Prefix))
			assert.Regexp(t, ok, s)
			got, err := Decode(s)
			require.NoError(t, err)
			want := r
			want.V = 1
			assert.Equal(t, want, got)
		})
	}
}

func TestDecodeNotRecord(t *testing.T) {
	_, err := Decode("hello")
	assert.True(t, errors.Is(err, ErrNotRecord))
	_, err = Decode("rtg1:!!!")
	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrNotRecord))
	_, err = Decode("rtg1:e30") // {} has no kind
	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrNotRecord))
}

func TestValidate(t *testing.T) {
	mod := func(f func(r *Record)) Record {
		r := lastPart()
		f(&r)
		return r
	}
	valid := []Record{
		{V: 1, K: KindGenesis, Nonce: "n"},
		{K: KindPart, ID: id1, PartSize: 1},
		lastPart(),
		{K: KindDir, ID: id1, Parent: RootID, Name: "d", Nonce: "n"},
		{K: KindEmpty, ID: id1, Parent: id2, Name: "e", Nonce: "n"},
		{K: KindMove, ID: id1, Parent: id2, Name: "m", Nonce: "n"},
		{K: KindModTime, ID: id1, Nonce: "n"},
	}
	for _, r := range valid {
		assert.NoError(t, r.Validate(), "%+v", r)
	}
	invalid := map[string]Record{
		"size mismatch":     mod(func(r *Record) { r.Size = 251 }),
		"index >= count":    mod(func(r *Record) { r.Index = 3 }),
		"slash in name":     mod(func(r *Record) { r.Name = "a/b" }),
		"invalid utf8":      mod(func(r *Record) { r.Name = "a\xffb" }),
		"empty name":        mod(func(r *Record) { r.Name = "" }),
		"short md5":         mod(func(r *Record) { r.MD5 = md5h[:31] }),
		"short sha1":        mod(func(r *Record) { r.SHA1 = sha1[:39] }),
		"bad id":            mod(func(r *Record) { r.ID = "XYZ" }),
		"bad parent":        mod(func(r *Record) { r.Parent = "nope" }),
		"zero part size":    {K: KindPart, ID: id1, PartSize: 0},
		"negative offset":   {K: KindPart, ID: id1, PartSize: 1, Offset: -1},
		"mv without nonce":  {K: KindMove, ID: id1, Parent: id2, Name: "m"},
		"d without nonce":   {K: KindDir, ID: id1, Parent: id2, Name: "m"},
		"mt without nonce":  {K: KindModTime, ID: id1},
		"g without nonce":   {K: KindGenesis},
		"unknown kind":      {K: "zz"},
		"unsupported ver":   {V: 2, K: KindGenesis, Nonce: "n"},
		"mv without parent": {K: KindMove, ID: id1, Name: "m", Nonce: "n"},
	}
	for name, r := range invalid {
		assert.Error(t, r.Validate(), name)
		_, err := Encode(r)
		assert.Error(t, err, name)
	}
}

func TestIsLast(t *testing.T) {
	assert.True(t, lastPart().IsLast())
	assert.False(t, Record{K: KindPart, PartSize: 1}.IsLast())
	assert.False(t, Record{K: KindDir, Count: 1}.IsLast())
}

func TestIDs(t *testing.T) {
	assert.Regexp(t, `^[0-9a-f]{32}$`, NewID())
	assert.Regexp(t, `^[0-9a-f]{16}$`, NewNonce())
	assert.NotEqual(t, NewID(), NewID())
}

func TestEncodeLength(t *testing.T) {
	r := lastPart()
	r.Name = strings.Repeat("é", 127) + "a" // 255 bytes
	require.Len(t, r.Name, 255)
	s, err := Encode(r)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(s), 1024)
	got, err := Decode(s)
	require.NoError(t, err)
	assert.Equal(t, r.Name, got.Name)
}
