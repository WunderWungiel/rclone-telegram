package telegram

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// Method names of tgAPI, as used by the fake's hooks.
const (
	mSaveFilePart    = "SaveFilePart"
	mSaveBigFilePart = "SaveBigFilePart"
	mSendMedia       = "SendMedia"
	mSendMessage     = "SendMessage"
	mGetHistory      = "GetHistory"
	mGetMessages     = "GetMessages"
	mDeleteMessages  = "DeleteMessages"
	mGetFile         = "GetFile"
	mGetFileHashes   = "GetFileHashes"
	mAppConfig       = "AppConfig"
	mChannelInfo     = "ChannelInfo"
)

const (
	fakeChannelID = 777
	fakeDC        = 2
	maxPieceSize  = 512 << 10
	maxGetFile    = 1 << 20
	maxHistory    = 100
	maxMessageLen = 4096
)

// tgErr builds an RPC error, as gotd returns it: typ with arg appended
// when arg != 0 (FLOOD_WAIT, 30 → FLOOD_WAIT_30).
func tgErr(code int, typ string, arg int) error {
	if arg != 0 {
		return tgerr.New(code, fmt.Sprintf("%s_%d", typ, arg))
	}
	return tgerr.New(code, typ)
}

// errFakeTransport is the error of a reply lost after the call took
// effect.
var errFakeTransport = fmt.Errorf("fake: connection lost: %w", io.ErrUnexpectedEOF)

type fakeDoc struct {
	id, accessHash int64
	data           []byte
	mime           string
	attrs          []tg.DocumentAttributeClass
	date           int
}

type fakeMsg struct {
	id, date int
	text     string
	doc      *fakeDoc
}

// fakeTG is an in-memory tgAPI for one channel, with fault injection.
//
// Set the hook fields before the calls they affect. Read the counters
// after the calls finished, or under mu.
type fakeTG struct {
	t testing.TB

	// now dates new messages and documents.
	now    func() time.Time
	limits Limits
	// info is returned by ChannelInfo, with TopMsgID filled in.
	info ChannelInfo

	mu         sync.Mutex
	msgs       map[int]*fakeMsg // live messages by id
	lastID     int
	randomIDs  map[int64]int            // random_id → message id
	pieces     map[int64]map[int][]byte // file_id → piece → bytes
	docs       map[int64]*fakeDoc       // by document id
	lastDocID  int64
	fileRefGen map[int64]int // document id → file reference generation

	// failNext queues errors per method, returned before the call takes
	// effect.
	failNext map[string][]error
	// dropReplyNext makes the next n calls of a method take effect, then
	// return a transport error.
	dropReplyNext map[string]int
	// expireRefs, when set, expires every file reference at the next
	// GetFile (once).
	expireRefs bool
	// corruptFileHashes makes GetFileHashes answer with wrong hashes.
	corruptFileHashes bool
	calls             map[string]int
	inFlight          map[string]*atomic.Int32
	maxInFlight       map[string]int32
}

var _ tgAPI = (*fakeTG)(nil)

func newFakeTG(t testing.TB) *fakeTG {
	return &fakeTG{
		t:   t,
		now: time.Now,
		limits: Limits{
			MaxParts:        defaultMaxParts,
			MaxPartsPremium: defaultMaxPartsPremium,
			CaptionMax:      defaultCaptionMax,
			MessageMax:      defaultMessageMax,
		},
		info:          ChannelInfo{Creator: true},
		msgs:          map[int]*fakeMsg{},
		randomIDs:     map[int64]int{},
		pieces:        map[int64]map[int][]byte{},
		docs:          map[int64]*fakeDoc{},
		fileRefGen:    map[int64]int{},
		failNext:      map[string][]error{},
		dropReplyNext: map[string]int{},
		calls:         map[string]int{},
		inFlight:      map[string]*atomic.Int32{},
		maxInFlight:   map[string]int32{},
	}
}

// begin counts a call and returns its queued error, if any. Call the
// returned end when the call is done.
func (f *fakeTG) begin(ctx context.Context, method string) (end func(), err error) {
	f.mu.Lock()
	f.calls[method]++
	n := f.inFlight[method]
	if n == nil {
		n = &atomic.Int32{}
		f.inFlight[method] = n
	}
	if v := n.Add(1); v > f.maxInFlight[method] {
		f.maxInFlight[method] = v
	}
	if q := f.failNext[method]; len(q) > 0 {
		err = q[0]
		f.failNext[method] = q[1:]
	}
	f.mu.Unlock()
	end = func() { n.Add(-1) }
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		end()
		return nil, err
	}
	return end, nil
}

// dropReply reports whether the reply of this call is lost. Must hold
// f.mu.
func (f *fakeTG) dropReply(method string) bool {
	if f.dropReplyNext[method] > 0 {
		f.dropReplyNext[method]--
		return true
	}
	return false
}

func (f *fakeTG) fileRef(d *fakeDoc) []byte {
	return fmt.Appendf(nil, "ref-%d-%d", d.id, f.fileRefGen[d.id])
}

// docLiveLocked reports whether a live message still references the document.
// Telegram invalidates a file reference when every message holding it is gone.
// Must hold f.mu.
func (f *fakeTG) docLiveLocked(id int64) bool {
	for _, m := range f.msgs {
		if m.doc != nil && m.doc.id == id {
			return true
		}
	}
	return false
}

// render returns m as Telegram sends it. Must hold f.mu.
func (f *fakeTG) render(m *fakeMsg) *tg.Message {
	msg := &tg.Message{
		Out:     true,
		Post:    true,
		ID:      m.id,
		PeerID:  &tg.PeerChannel{ChannelID: fakeChannelID},
		Date:    m.date,
		Message: m.text,
	}
	if d := m.doc; d != nil {
		doc := &tg.Document{
			ID:            d.id,
			AccessHash:    d.accessHash,
			FileReference: f.fileRef(d),
			Date:          d.date,
			MimeType:      d.mime,
			Size:          int64(len(d.data)),
			DCID:          fakeDC,
			Attributes:    d.attrs,
		}
		doc.SetFlags()
		media := &tg.MessageMediaDocument{Document: doc}
		media.SetFlags()
		msg.Media = media
	}
	msg.SetFlags()
	return msg
}

// post adds a message and returns the updates Telegram answers a send
// with. Must hold f.mu.
func (f *fakeTG) post(randomID int64, text string, doc *fakeDoc) tg.UpdatesClass {
	f.lastID++
	m := &fakeMsg{id: f.lastID, date: int(f.now().Unix()), text: text, doc: doc}
	f.msgs[m.id] = m
	f.randomIDs[randomID] = m.id
	return f.sent(randomID, m)
}

// duplicate answers a send whose random_id was already used, as Telegram
// does (D6): the updates of the original message, whatever the new
// request holds, or RANDOM_ID_DUPLICATE (code 500) once that message is
// deleted. ok is false if the random_id is new. Must hold f.mu.
func (f *fakeTG) duplicate(randomID int64) (updates tg.UpdatesClass, ok bool, err error) {
	id, ok := f.randomIDs[randomID]
	if !ok {
		return nil, false, nil
	}
	if m := f.msgs[id]; m != nil {
		return f.sent(randomID, m), true, nil
	}
	return nil, true, tgErr(500, "RANDOM_ID_DUPLICATE", 0)
}

// sent returns the updates answering the send of m. Must hold f.mu.
func (f *fakeTG) sent(randomID int64, m *fakeMsg) tg.UpdatesClass {
	return &tg.Updates{
		Updates: []tg.UpdateClass{
			&tg.UpdateMessageID{ID: m.id, RandomID: randomID},
			&tg.UpdateNewChannelMessage{Message: f.render(m), Pts: m.id, PtsCount: 1},
		},
		Users: []tg.UserClass{},
		Chats: []tg.ChatClass{&tg.Channel{ID: fakeChannelID, Creator: f.info.Creator, Broadcast: true}},
		Date:  m.date,
	}
}

func (f *fakeTG) savePiece(fileID int64, part int, data []byte) error {
	if len(data) > maxPieceSize {
		return tgErr(400, "FILE_PART_TOO_BIG", 0)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pieces[fileID] == nil {
		f.pieces[fileID] = map[int][]byte{}
	}
	f.pieces[fileID][part] = append([]byte(nil), data...)
	return nil
}

// SaveFilePart implements tgAPI.
func (f *fakeTG) SaveFilePart(ctx context.Context, req *tg.UploadSaveFilePartRequest) error {
	end, err := f.begin(ctx, mSaveFilePart)
	if err != nil {
		return err
	}
	defer end()
	return f.savePiece(req.FileID, req.FilePart, req.Bytes)
}

// SaveBigFilePart implements tgAPI.
func (f *fakeTG) SaveBigFilePart(ctx context.Context, req *tg.UploadSaveBigFilePartRequest) error {
	end, err := f.begin(ctx, mSaveBigFilePart)
	if err != nil {
		return err
	}
	defer end()
	return f.savePiece(req.FileID, req.FilePart, req.Bytes)
}

// assemble returns the bytes of an uploaded file. Must hold f.mu.
func (f *fakeTG) assemble(fileID int64, parts int) ([]byte, error) {
	pieces := f.pieces[fileID]
	if parts < 1 || len(pieces) < parts {
		return nil, tgErr(400, "FILE_PARTS_INVALID", 0)
	}
	var data []byte
	for i := range parts {
		p, ok := pieces[i]
		if !ok {
			return nil, tgErr(400, "FILE_PARTS_INVALID", 0)
		}
		data = append(data, p...)
	}
	return data, nil
}

// mediaDoc returns the document to post for media. Must hold f.mu.
func (f *fakeTG) mediaDoc(media tg.InputMediaClass) (*fakeDoc, error) {
	switch m := media.(type) {
	case *tg.InputMediaUploadedDocument:
		var data []byte
		var err error
		switch file := m.File.(type) {
		case *tg.InputFile:
			data, err = f.assemble(file.ID, file.Parts)
			if err == nil && file.MD5Checksum != "" {
				sum := md5.Sum(data)
				if hex.EncodeToString(sum[:]) != file.MD5Checksum {
					err = tgErr(400, "MD5_CHECKSUM_INVALID", 0)
				}
			}
		case *tg.InputFileBig:
			data, err = f.assemble(file.ID, file.Parts)
		default:
			err = tgErr(400, "MEDIA_INVALID", 0)
		}
		if err != nil {
			return nil, err
		}
		f.lastDocID++
		d := &fakeDoc{
			id:         5000 + f.lastDocID,
			accessHash: 9000 + f.lastDocID,
			data:       data,
			mime:       m.MimeType,
			attrs:      m.Attributes,
			date:       int(f.now().Unix()),
		}
		f.docs[d.id] = d
		return d, nil
	case *tg.InputMediaDocument:
		in, ok := m.ID.(*tg.InputDocument)
		if !ok {
			return nil, tgErr(400, "MEDIA_INVALID", 0)
		}
		d := f.docs[in.ID]
		if d == nil || d.accessHash != in.AccessHash {
			return nil, tgErr(400, "MEDIA_INVALID", 0)
		}
		if string(in.FileReference) != string(f.fileRef(d)) {
			return nil, tgErr(400, "FILE_REFERENCE_EXPIRED", 0)
		}
		return d, nil
	}
	return nil, tgErr(400, "MEDIA_EMPTY", 0)
}

// SendMedia implements tgAPI.
func (f *fakeTG) SendMedia(ctx context.Context, req *tg.MessagesSendMediaRequest) (tg.UpdatesClass, error) {
	end, err := f.begin(ctx, mSendMedia)
	if err != nil {
		return nil, err
	}
	defer end()
	f.mu.Lock()
	defer f.mu.Unlock()
	if updates, ok, err := f.duplicate(req.RandomID); ok {
		return updates, err
	}
	if len(req.Message) > f.limits.CaptionMax {
		return nil, tgErr(400, "MEDIA_CAPTION_TOO_LONG", 0)
	}
	doc, err := f.mediaDoc(req.Media)
	if err != nil {
		return nil, err
	}
	updates := f.post(req.RandomID, req.Message, doc)
	if f.dropReply(mSendMedia) {
		return nil, errFakeTransport
	}
	return updates, nil
}

// SendMessage implements tgAPI.
func (f *fakeTG) SendMessage(ctx context.Context, req *tg.MessagesSendMessageRequest) (tg.UpdatesClass, error) {
	end, err := f.begin(ctx, mSendMessage)
	if err != nil {
		return nil, err
	}
	defer end()
	f.mu.Lock()
	defer f.mu.Unlock()
	if updates, ok, err := f.duplicate(req.RandomID); ok {
		return updates, err
	}
	switch {
	case req.Message == "":
		return nil, tgErr(400, "MESSAGE_EMPTY", 0)
	case len(req.Message) > maxMessageLen:
		return nil, tgErr(400, "MESSAGE_TOO_LONG", 0)
	}
	updates := f.post(req.RandomID, req.Message, nil)
	if f.dropReply(mSendMessage) {
		return nil, errFakeTransport
	}
	return updates, nil
}

// liveIDs returns the ids of the live messages, newest first. Must hold
// f.mu.
func (f *fakeTG) liveIDs() []int {
	ids := make([]int, 0, len(f.msgs))
	for id := range f.msgs {
		ids = append(ids, id)
	}
	sort.Sort(sort.Reverse(sort.IntSlice(ids)))
	return ids
}

// GetHistory implements tgAPI, like Telegram: the list is newest first;
// it starts add_offset entries after the first message older than
// offset_id (or the newest, for offset_id 0), holds at most limit
// (≤ 100) messages, and only those with min_id < id < max_id.
func (f *fakeTG) GetHistory(ctx context.Context, req *tg.MessagesGetHistoryRequest) ([]tg.MessageClass, error) {
	end, err := f.begin(ctx, mGetHistory)
	if err != nil {
		return nil, err
	}
	defer end()
	f.mu.Lock()
	defer f.mu.Unlock()
	ids := f.liveIDs()
	start := 0
	if req.OffsetID > 0 {
		start = sort.Search(len(ids), func(i int) bool { return ids[i] < req.OffsetID })
	}
	start += req.AddOffset
	limit := req.Limit
	if limit <= 0 || limit > maxHistory {
		limit = maxHistory
	}
	stop := min(start+limit, len(ids))
	start = max(start, 0)
	var out []tg.MessageClass
	for i := start; i < stop; i++ {
		id := ids[i]
		if id <= req.MinID || (req.MaxID > 0 && id >= req.MaxID) {
			continue
		}
		out = append(out, f.render(f.msgs[id]))
	}
	return out, nil
}

// GetMessages implements tgAPI.
func (f *fakeTG) GetMessages(ctx context.Context, ids []int) ([]tg.MessageClass, error) {
	end, err := f.begin(ctx, mGetMessages)
	if err != nil {
		return nil, err
	}
	defer end()
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]tg.MessageClass, len(ids))
	for i, id := range ids {
		if m, ok := f.msgs[id]; ok {
			out[i] = f.render(m)
		} else {
			out[i] = &tg.MessageEmpty{ID: id}
		}
	}
	return out, nil
}

// DeleteMessages implements tgAPI. Unknown ids are ignored.
func (f *fakeTG) DeleteMessages(ctx context.Context, ids []int) error {
	end, err := f.begin(ctx, mDeleteMessages)
	if err != nil {
		return err
	}
	defer end()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		delete(f.msgs, id)
	}
	if f.dropReply(mDeleteMessages) {
		return errFakeTransport
	}
	return nil
}

// GetFile implements tgAPI, with Telegram's rules: offset divisible by
// 4 KiB (1 KiB if precise), limit too, 1 MiB divisible by limit, and no
// crossing of a 1 MiB boundary.
func (f *fakeTG) GetFile(ctx context.Context, dc int, req *tg.UploadGetFileRequest) ([]byte, error) {
	end, err := f.begin(ctx, mGetFile)
	if err != nil {
		return nil, err
	}
	defer end()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.expireRefs {
		f.expireRefs = false
		for id := range f.docs {
			f.fileRefGen[id]++
		}
	}
	loc, ok := req.Location.(*tg.InputDocumentFileLocation)
	if !ok {
		return nil, tgErr(400, "LOCATION_INVALID", 0)
	}
	d := f.docs[loc.ID]
	if d == nil || d.accessHash != loc.AccessHash {
		return nil, tgErr(400, "LOCATION_INVALID", 0)
	}
	if !f.docLiveLocked(d.id) || string(loc.FileReference) != string(f.fileRef(d)) {
		return nil, tgErr(400, "FILE_REFERENCE_EXPIRED", 0)
	}
	if dc != fakeDC {
		return nil, tgErr(303, "FILE_MIGRATE", fakeDC)
	}
	align := int64(4096)
	if req.Precise {
		align = 1024
	}
	off, limit := req.Offset, int64(req.Limit)
	switch {
	case off < 0 || off%align != 0:
		return nil, tgErr(400, "OFFSET_INVALID", 0)
	case limit <= 0 || limit%align != 0 || maxGetFile%limit != 0,
		off/maxGetFile != (off+limit-1)/maxGetFile:
		return nil, tgErr(400, "LIMIT_INVALID", 0)
	}
	size := int64(len(d.data))
	if off >= size {
		return []byte{}, nil
	}
	return append([]byte(nil), d.data[off:min(off+limit, size)]...), nil
}

// GetFileHashes implements tgAPI: up to 8 SHA-256 hashes of 128 KiB blocks.
func (f *fakeTG) GetFileHashes(ctx context.Context, dc int, req *tg.UploadGetFileHashesRequest) ([]tg.FileHash, error) {
	end, err := f.begin(ctx, mGetFileHashes)
	if err != nil {
		return nil, err
	}
	defer end()
	f.mu.Lock()
	defer f.mu.Unlock()
	loc, ok := req.Location.(*tg.InputDocumentFileLocation)
	if !ok {
		return nil, tgErr(400, "LOCATION_INVALID", 0)
	}
	d := f.docs[loc.ID]
	if d == nil || d.accessHash != loc.AccessHash {
		return nil, tgErr(400, "LOCATION_INVALID", 0)
	}
	if !f.docLiveLocked(d.id) || string(loc.FileReference) != string(f.fileRef(d)) {
		return nil, tgErr(400, "FILE_REFERENCE_EXPIRED", 0)
	}
	if dc != fakeDC {
		return nil, tgErr(303, "FILE_MIGRATE", fakeDC)
	}
	var out []tg.FileHash
	for i := range 8 {
		off := req.Offset + int64(i)*verifyBlockSize
		if off >= int64(len(d.data)) {
			break
		}
		end := min(off+verifyBlockSize, int64(len(d.data)))
		sum := sha256.Sum256(d.data[off:end])
		if f.corruptFileHashes {
			sum[0] ^= 0xff
		}
		out = append(out, tg.FileHash{Offset: off, Limit: int(end - off), Hash: sum[:]})
	}
	return out, nil
}

// AppConfig implements tgAPI.
func (f *fakeTG) AppConfig(ctx context.Context) (Limits, error) {
	end, err := f.begin(ctx, mAppConfig)
	if err != nil {
		return Limits{}, err
	}
	defer end()
	return f.limits, nil
}

// ChannelInfo implements tgAPI.
func (f *fakeTG) ChannelInfo(ctx context.Context) (ChannelInfo, error) {
	end, err := f.begin(ctx, mChannelInfo)
	if err != nil {
		return ChannelInfo{}, err
	}
	defer end()
	f.mu.Lock()
	defer f.mu.Unlock()
	info := f.info
	if ids := f.liveIDs(); len(ids) > 0 {
		info.TopMsgID = ids[0]
	}
	return info, nil
}

// messages returns the live messages, oldest first, as Telegram would
// send them.
func (f *fakeTG) messages() []*tg.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	ids := f.liveIDs()
	out := make([]*tg.Message, len(ids))
	for i, id := range ids {
		out[len(ids)-1-i] = f.render(f.msgs[id])
	}
	return out
}

// docBytes returns the bytes of the document of message id, nil if it
// has none.
func (f *fakeTG) docBytes(id int) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.msgs[id]
	if m == nil || m.doc == nil {
		return nil
	}
	return m.doc.data
}

// docRef returns the current file reference of the document of message id.
func (f *fakeTG) docRef(id int) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.msgs[id]
	if m == nil || m.doc == nil {
		return nil
	}
	return f.fileRef(m.doc)
}

// setDate changes the date of message id.
func (f *fakeTG) setDate(id int, date time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if m := f.msgs[id]; m != nil {
		m.date = int(date.Unix())
	} else {
		f.t.Fatalf("fake: no message %d", id)
	}
}

// callCount returns how many times method was called.
func (f *fakeTG) callCount(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

// Tests of the fake itself: later tasks rely on its fidelity.

func fakeUpload(t *testing.T, f *fakeTG, fileID int64, data []byte) *tg.InputMediaUploadedDocument {
	t.Helper()
	parts := 0
	for off := 0; off < len(data) || parts == 0; off += maxPieceSize {
		piece := data[off:min(off+maxPieceSize, len(data))]
		if err := f.SaveBigFilePart(context.Background(), &tg.UploadSaveBigFilePartRequest{
			FileID: fileID, FilePart: parts, FileTotalParts: -1, Bytes: piece,
		}); err != nil {
			t.Fatal(err)
		}
		parts++
	}
	return &tg.InputMediaUploadedDocument{
		File:     &tg.InputFileBig{ID: fileID, Parts: parts, Name: "part"},
		MimeType: "application/octet-stream",
	}
}

func sentMessage(t *testing.T, u tg.UpdatesClass, randomID int64) *tg.Message {
	t.Helper()
	updates, ok := u.(*tg.Updates)
	if !ok {
		t.Fatalf("updates are %T", u)
	}
	var id int
	var msg *tg.Message
	for _, up := range updates.Updates {
		switch up := up.(type) {
		case *tg.UpdateMessageID:
			if up.RandomID == randomID {
				id = up.ID
			}
		case *tg.UpdateNewChannelMessage:
			msg, _ = up.Message.(*tg.Message)
		}
	}
	if msg == nil || id != msg.ID {
		t.Fatalf("no message for random id %d in %v", randomID, updates)
	}
	return msg
}

func TestFakeSendMediaAndGetFile(t *testing.T) {
	ctx := context.Background()
	f := newFakeTG(t)
	data := make([]byte, 3*maxPieceSize+5000)
	for i := range data {
		data[i] = byte(i * 7)
	}
	u, err := f.SendMedia(ctx, &tg.MessagesSendMediaRequest{
		Media: fakeUpload(t, f, 42, data), Message: "caption", RandomID: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	msg := sentMessage(t, u, 1)
	if msg.ID != 1 || msg.Message != "caption" {
		t.Fatalf("message %d %q", msg.ID, msg.Message)
	}
	media, _ := msg.GetMedia()
	docClass, ok := media.(*tg.MessageMediaDocument).GetDocument()
	if !ok {
		t.Fatal("no document")
	}
	doc := docClass.(*tg.Document)
	if doc.Size != int64(len(data)) || string(f.docBytes(1)) != string(data) {
		t.Fatal("document bytes differ")
	}
	loc := &tg.InputDocumentFileLocation{ID: doc.ID, AccessHash: doc.AccessHash, FileReference: doc.FileReference}
	got, err := f.GetFile(ctx, doc.DCID, &tg.UploadGetFileRequest{Location: loc, Offset: 1 << 20, Limit: 1 << 19, Precise: true})
	if err != nil || string(got) != string(data[1<<20:1<<20+1<<19]) {
		t.Fatalf("span: %v", err)
	}
	got, err = f.GetFile(ctx, doc.DCID, &tg.UploadGetFileRequest{Location: loc, Offset: 3 << 19, Limit: 1 << 19})
	if err != nil || len(got) != len(data)-3<<19 {
		t.Fatalf("tail: %d %v", len(got), err)
	}
	if _, err = f.GetFile(ctx, doc.DCID, &tg.UploadGetFileRequest{Location: loc, Offset: 4096, Limit: 1 << 20}); !tgerr.Is(err, "LIMIT_INVALID") {
		t.Fatalf("crossing 1 MiB: %v", err)
	}

	f.expireRefs = true
	if _, err = f.GetFile(ctx, doc.DCID, &tg.UploadGetFileRequest{Location: loc, Limit: 4096}); classify(err) != classFileRef {
		t.Fatalf("expired: %v", err)
	}
	msgs, err := f.GetMessages(ctx, []int{1})
	if err != nil {
		t.Fatal(err)
	}
	media, _ = msgs[0].(*tg.Message).GetMedia()
	docClass, _ = media.(*tg.MessageMediaDocument).GetDocument()
	loc.FileReference = docClass.(*tg.Document).FileReference
	if _, err = f.GetFile(ctx, doc.DCID, &tg.UploadGetFileRequest{Location: loc, Limit: 4096}); err != nil {
		t.Fatalf("refreshed: %v", err)
	}

	if _, err = f.SendMedia(ctx, &tg.MessagesSendMediaRequest{
		Media: &tg.InputMediaUploadedDocument{File: &tg.InputFileBig{ID: 99, Parts: 1}}, RandomID: 2,
	}); !tgerr.Is(err, "FILE_PARTS_INVALID") {
		t.Fatalf("missing parts: %v", err)
	}
}

func TestFakeHistoryAndDelete(t *testing.T) {
	ctx := context.Background()
	f := newFakeTG(t)
	for i := 1; i <= 10; i++ {
		u, err := f.SendMessage(ctx, &tg.MessagesSendMessageRequest{Message: fmt.Sprint("m", i), RandomID: int64(100 + i)})
		if err != nil {
			t.Fatal(err)
		}
		if sentMessage(t, u, int64(100+i)).ID != i {
			t.Fatal("ids ascend from 1")
		}
	}
	if err := f.DeleteMessages(ctx, []int{5}); err != nil {
		t.Fatal(err)
	}
	ids := func(ms []tg.MessageClass) (out []int) {
		for _, m := range ms {
			out = append(out, m.GetID())
		}
		return out
	}
	for _, tc := range []struct {
		req  tg.MessagesGetHistoryRequest
		want []int
	}{
		{tg.MessagesGetHistoryRequest{Limit: 3}, []int{10, 9, 8}},
		{tg.MessagesGetHistoryRequest{OffsetID: 8, Limit: 3}, []int{7, 6, 4}},
		// Ascending paging: the 3 messages after id 3.
		{tg.MessagesGetHistoryRequest{OffsetID: 4, AddOffset: -3, Limit: 3}, []int{7, 6, 4}},
		{tg.MessagesGetHistoryRequest{OffsetID: 9, AddOffset: -3, Limit: 3}, []int{10, 9}},
		{tg.MessagesGetHistoryRequest{OffsetID: 8, AddOffset: -3, Limit: 3, MinID: 8}, []int{10, 9}},
		{tg.MessagesGetHistoryRequest{OffsetID: 11, AddOffset: -5, Limit: 5}, nil},
		{tg.MessagesGetHistoryRequest{Limit: 100, MaxID: 3}, []int{2, 1}},
	} {
		got, err := f.GetHistory(ctx, &tc.req)
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(ids(got)) != fmt.Sprint(tc.want) {
			t.Errorf("%+v: got %v, want %v", tc.req, ids(got), tc.want)
		}
	}
	got, err := f.GetMessages(ctx, []int{4, 5, 99})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := got[0].(*tg.Message); !ok {
		t.Error("4 is a message")
	}
	for _, m := range got[1:] {
		if _, ok := m.(*tg.MessageEmpty); !ok {
			t.Errorf("%d: %T, want messageEmpty", m.GetID(), m)
		}
	}
	info, err := f.ChannelInfo(ctx)
	if err != nil || info.TopMsgID != 10 {
		t.Fatalf("info %+v %v", info, err)
	}
}

func TestFakeHooks(t *testing.T) {
	ctx := context.Background()
	f := newFakeTG(t)
	f.failNext[mSendMessage] = []error{tgErr(500, "RPC_CALL_FAIL", 0)}
	f.dropReplyNext[mSendMessage] = 1
	req := &tg.MessagesSendMessageRequest{Message: "x", RandomID: 7}
	if _, err := f.SendMessage(ctx, req); classify(err) != classTransient {
		t.Fatalf("queued error: %v", err)
	}
	if len(f.messages()) != 0 {
		t.Fatal("a failed call takes no effect")
	}
	if _, err := f.SendMessage(ctx, req); classify(err) != classTransient {
		t.Fatalf("dropped reply: %v", err)
	}
	if len(f.messages()) != 1 {
		t.Fatal("a dropped reply takes effect")
	}
	// A resend answers with the original message (D6).
	res, err := f.SendMessage(ctx, &tg.MessagesSendMessageRequest{Message: "other", RandomID: 7})
	if err != nil {
		t.Fatalf("resend: %v", err)
	}
	if msgs := f.messages(); len(msgs) != 1 || res.(*tg.Updates).Updates[0].(*tg.UpdateMessageID).ID != msgs[0].GetID() {
		t.Fatal("a resend must answer with the original message and add none")
	}
	if err := f.DeleteMessages(ctx, []int{f.messages()[0].GetID()}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.SendMessage(ctx, req); !tgerr.Is(err, "RANDOM_ID_DUPLICATE") {
		t.Fatalf("resend after delete: %v", err)
	}
	if n := f.callCount(mSendMessage); n != 4 {
		t.Fatalf("calls %d", n)
	}
	if f.maxInFlight[mSendMessage] != 1 || f.inFlight[mSendMessage].Load() != 0 {
		t.Fatal("in-flight counters")
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := f.SendMessage(cctx, &tg.MessagesSendMessageRequest{Message: "y", RandomID: 8}); err != context.Canceled {
		t.Fatalf("canceled: %v", err)
	}
}
