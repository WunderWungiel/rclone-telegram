// Command telegram-probe is a one-off tool that exercises the Telegram
// API against a real (throwaway!) account and records every raw answer
// in testdata-raw/, so the backend can be written from real behaviour.
// It answers the 15 probe questions of the design spec (D1–D15).
//
// Usage:
//
//	go run ./cmd/telegram-probe -remote TestTelegram [-only 4,7] [-slow]
//	go run ./cmd/telegram-probe -sanitise testdata-raw/run-<unix>
//
// It reads the session of the remote from rclone.conf and never writes
// the config. It never prints or saves the session, the api_hash or the
// phone number.
//
// Everything happens inside a fresh channel rclone-probe-<unix>, created
// for the run and deleted at the end, also when a step fails. The raw
// records contain access hashes, file references and the account's user
// object: sanitise (-sanitise) before copying anything into
// backend/telegram/testdata/.
package main

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	mrand "math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram"
	"github.com/WunderWungiel/rclone-telegram/backend/telegram/record"
	"github.com/gotd/td/tdp"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/sync/errgroup"
)

const (
	outRoot      = "testdata-raw"
	pieceSize    = 512 << 10 // upload piece
	smallMax     = 10 << 20  // largest file for upload.saveFilePart
	bigPartSize  = 256 << 20 // Q2/Q3 part
	smallDocSize = 12 << 20  // a big-file upload that is still cheap
	transferCap  = 3 << 30   // Q2 and Q3 each move at most this much
	spanMax      = 1 << 20   // largest upload.getFile limit
	spanMin      = 4 << 10   // smallest upload.getFile limit
	probeMtime   = 1600000000123456789
)

type probe struct {
	ctx   context.Context
	c     *telegram.ProbeClient
	api   *tg.Client
	out   string
	only  map[int]bool
	slow  bool
	pages int // Q10 throughput pages
	rng   *mrand.Rand
	start time.Time

	title   string
	channel *tg.InputChannel
	peer    *tg.InputPeerChannel

	mu      sync.Mutex
	n       int
	summary map[int][]string
	later   []slowCheck

	big   *doc // the 256 MiB document
	small *doc // a 12 MiB document
}

// doc is a document posted by the probe with its source bytes.
type doc struct {
	msg  *tg.Message
	doc  *tg.Document
	data []byte
}

// slowCheck is a -slow check that runs at a time after the start.
type slowCheck struct {
	q   int
	due time.Time
	fn  func() string
}

func main() {
	remote := flag.String("remote", "TestTelegram", "rclone remote name (throwaway account!)")
	only := flag.String("only", "", "comma separated question numbers to run (default all)")
	slow := flag.Bool("slow", false, "Q4: reuse a file_reference after 1 h; Q7: reuse an uploaded InputFile after 10 min")
	pages := flag.Int("pages", 2000, "Q10: number of history pages to time")
	sanitise := flag.String("sanitise", "", "write sanitised copies of the fixtures of this run directory to backend/telegram/testdata and exit")
	flag.Parse()
	var err error
	if *sanitise != "" {
		err = sanitiseRun(*sanitise, filepath.Join("backend", "telegram", "testdata"))
	} else {
		err = realMain(*remote, *only, *slow, *pages)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func realMain(remote, only string, slow bool, pages int) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	now := time.Now()
	p := &probe{
		ctx:     ctx,
		out:     filepath.Join(outRoot, fmt.Sprintf("run-%d", now.Unix())),
		slow:    slow,
		pages:   pages,
		rng:     mrand.New(mrand.NewSource(1)),
		start:   now,
		title:   fmt.Sprintf("rclone-probe-%d", now.Unix()),
		summary: map[int][]string{},
	}
	if only != "" {
		p.only = map[int]bool{}
		for s := range strings.SplitSeq(only, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(s))
			if err != nil || n < 1 || n > 15 {
				return fmt.Errorf("bad -only %q", s)
			}
			p.only[n] = true
		}
	}
	if err := os.MkdirAll(p.out, 0o700); err != nil {
		return err
	}
	connectCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	c, err := telegram.NewProbeClient(connectCtx, remote)
	cancel()
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer c.Close()
	p.c, p.api = c, c.API()
	err = p.run()
	p.saveJSON("flood-waits", c.FloodWaits())
	fmt.Println("\n=== Summary (raw records in " + p.out + "/) ===")
	for q := 1; q <= 15; q++ {
		lines := p.summary[q]
		if len(lines) == 0 {
			if p.want(q) {
				lines = []string{"no result"}
			} else {
				lines = []string{"skipped"}
			}
		}
		fmt.Printf("Q%d: %s\n", q, strings.Join(lines, "; "))
	}
	return err
}

func (p *probe) want(q int) bool { return p.only == nil || p.only[q] }

// note adds to the summary line of question q.
func (p *probe) note(q int, format string, args ...any) {
	s := fmt.Sprintf(format, args...)
	fmt.Printf("  * Q%d: %s\n", q, s)
	p.mu.Lock()
	p.summary[q] = append(p.summary[q], s)
	p.mu.Unlock()
}

func (p *probe) run() (err error) {
	id, hash, err := p.c.CreateChannel(p.ctx, p.title, "Temporary channel of rclone-telegram's API probe. It is deleted at the end of the run.")
	if err != nil {
		return fmt.Errorf("create the probe channel: %w", err)
	}
	p.channel = &tg.InputChannel{ChannelID: id, AccessHash: hash}
	p.peer = &tg.InputPeerChannel{ChannelID: id, AccessHash: hash}
	fmt.Printf("probe channel %s (id %d) created\n", p.title, id)
	defer func() {
		if cerr := p.cleanup(); cerr != nil {
			fmt.Fprintf(os.Stderr, "WARNING: couldn't delete the probe channel %s (id %d), delete it by hand: %v\n", p.title, id, cerr)
			if err == nil {
				err = cerr
			}
		}
	}()
	if err := p.c.PostGenesis(p.ctx, id, hash); err != nil {
		return fmt.Errorf("post genesis: %w", err)
	}

	steps := []struct {
		q  int
		fn func() error
	}{
		{1, p.q1}, {2, p.q2}, {3, p.q3}, {4, p.q4}, {5, p.q5}, {6, p.q6}, {7, p.q7}, {8, p.q8},
		{9, p.q9}, {10, p.q10}, {11, p.q11}, {12, p.q12}, {14, p.q14}, {15, p.q15},
		// Q13 floods on purpose, so it runs last.
		{13, p.q13},
	}
	for _, s := range steps {
		if !p.want(s.q) {
			continue
		}
		if p.ctx.Err() != nil {
			return p.ctx.Err()
		}
		fmt.Printf("\n=== Q%d ===\n", s.q)
		if err := s.fn(); err != nil {
			p.note(s.q, "aborted: %v", errText(err))
		}
	}
	p.runLater()
	return nil
}

// runLater runs the -slow checks when they are due.
func (p *probe) runLater() {
	slices.SortFunc(p.later, func(a, b slowCheck) int { return a.due.Compare(b.due) })
	for _, c := range p.later {
		if wait := time.Until(c.due); wait > 0 {
			fmt.Printf("\n... waiting %v for the -slow check of Q%d\n", wait.Round(time.Second), c.q)
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-p.ctx.Done():
				timer.Stop()
				p.note(c.q, "-slow check interrupted")
				continue
			}
		}
		fmt.Printf("\n=== Q%d (-slow) ===\n", c.q)
		p.note(c.q, "%s", c.fn())
	}
}

// cleanup deletes the probe channel, with its own context so that it
// runs after an interrupt too.
func (p *probe) cleanup() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	res, err := p.api.ChannelsDeleteChannel(ctx, p.channel)
	p.save("cleanup-delete-channel", p.channel, res, err, 0)
	if err == nil {
		fmt.Printf("\nprobe channel %s deleted\n", p.title)
	}
	return err
}

// --- recording -----------------------------------------------------------

type rawRecord struct {
	Step      string `json:"step"`
	Request   any    `json:"request,omitempty"`
	Answer    any    `json:"answer,omitempty"`
	Error     any    `json:"error,omitempty"`
	ElapsedMS int64  `json:"elapsed_ms,omitempty"`
}

// save writes one raw RPC answer to the run directory.
func (p *probe) save(step string, req, ans any, err error, elapsed time.Duration) {
	r := rawRecord{Step: step, Request: dump(req), Answer: dump(ans), ElapsedMS: elapsed.Milliseconds()}
	if err != nil {
		r.Error = errJSON(err)
	}
	n := p.saveJSON(step, r)
	status := "ok"
	if err != nil {
		status = errText(err)
	}
	fmt.Printf("%03d %-36s %s (%v)\n", n, step, status, elapsed.Round(time.Millisecond))
}

// saveJSON writes v to the next numbered file of the run directory.
func (p *probe) saveJSON(step string, v any) int {
	p.mu.Lock()
	p.n++
	n := p.n
	p.mu.Unlock()
	b, err := json.MarshalIndent(v, "", "  ")
	if err == nil {
		err = os.WriteFile(filepath.Join(p.out, fmt.Sprintf("%03d-%s.json", n, step)), b, 0o600)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "couldn't save record:", err)
	}
	return n
}

func errJSON(err error) any {
	if rpcErr, ok := tgerr.As(err); ok {
		return map[string]any{"code": rpcErr.Code, "type": rpcErr.Type, "message": rpcErr.Message, "argument": rpcErr.Argument}
	}
	return map[string]any{"text": err.Error()}
}

// errText is a short form of err: the RPC error type when there is one.
func errText(err error) string {
	if err == nil {
		return "ok"
	}
	if rpcErr, ok := tgerr.As(err); ok {
		return fmt.Sprintf("%d %s", rpcErr.Code, rpcErr.Message)
	}
	return err.Error()
}

// object is a JSON object that keeps its key order.
type object []field

type field struct {
	k string
	v any
}

// MarshalJSON implements json.Marshaler.
func (o object) MarshalJSON() ([]byte, error) {
	b := []byte{'{'}
	for i, f := range o {
		if i > 0 {
			b = append(b, ',')
		}
		k, _ := json.Marshal(f.k)
		v, err := json.Marshal(f.v)
		if err != nil {
			return nil, err
		}
		b = append(append(append(b, k...), ':'), v...)
	}
	return append(b, '}'), nil
}

// dump turns a gotd value into JSON with the TL schema's names: objects
// get their type in "_" and snake_case field names. Large byte slices
// are replaced by their size and MD5.
func dump(v any) any {
	if v == nil {
		return nil
	}
	return dumpValue(reflect.ValueOf(v))
}

var bytesType = reflect.TypeFor[[]byte]()

func dumpValue(v reflect.Value) any {
	for v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		if v.Kind() == reflect.Pointer && v.Elem().Kind() == reflect.Struct {
			break
		}
		v = v.Elem()
	}
	if v.Kind() == reflect.Struct {
		ptr := reflect.New(v.Type())
		ptr.Elem().Set(v)
		v = ptr
	}
	if v.Kind() == reflect.Pointer {
		if obj, ok := v.Interface().(tdp.Object); ok {
			info := obj.TypeInfo()
			o := object{{"_", info.Name}}
			s := v.Elem()
			for _, f := range info.Fields {
				if f.Null {
					continue
				}
				fv := s.FieldByName(f.Name)
				if !fv.IsValid() {
					continue
				}
				o = append(o, field{f.SchemaName, dumpValue(fv)})
			}
			return o
		}
		if b, err := json.Marshal(v.Interface()); err == nil {
			return json.RawMessage(b)
		}
		return fmt.Sprint(v.Interface())
	}
	switch {
	case v.Type() == bytesType:
		b := v.Bytes()
		if len(b) <= 256 {
			return hex.EncodeToString(b)
		}
		return fmt.Sprintf("<%d bytes, md5 %x>", len(b), md5.Sum(b))
	case v.Kind() == reflect.Slice || v.Kind() == reflect.Array:
		list := make([]any, v.Len())
		for i := range list {
			list[i] = dumpValue(v.Index(i))
		}
		return list
	}
	return v.Interface()
}

// --- helpers ---------------------------------------------------------------

func randomID() int64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return int64(binary.LittleEndian.Uint64(b[:]))
}

// payload returns n deterministic random bytes.
func (p *probe) payload(n int) []byte {
	b := make([]byte, n)
	_, _ = p.rng.Read(b)
	return b
}

func hexMD5(b []byte) string  { s := md5.Sum(b); return hex.EncodeToString(s[:]) }
func hexSHA1(b []byte) string { s := sha1.Sum(b); return hex.EncodeToString(s[:]) }

func mibps(n int64, d time.Duration) float64 {
	return float64(n) / (1 << 20) / d.Seconds()
}

// partCaption is the record of a one-part file holding data.
func partCaption(name string, data []byte) string {
	text, err := record.Encode(record.Record{
		K: record.KindPart, ID: record.NewID(), PartSize: int64(len(data)), Count: 1,
		Parent: record.RootID, Name: name, Size: int64(len(data)), ModTime: probeMtime,
		MD5: hexMD5(data), SHA1: hexSHA1(data),
	})
	if err != nil {
		panic(err)
	}
	return text
}

// dirRecord is the text of a mkdir record.
func dirRecord(name string) string {
	text, err := record.Encode(record.Record{
		K: record.KindDir, ID: record.NewID(), Parent: record.RootID, Name: name,
		ModTime: probeMtime, Nonce: record.NewNonce(),
	})
	if err != nil {
		panic(err)
	}
	return text
}

// floodsSince returns the flood waits seen since i, and the new i.
func (p *probe) floodsSince(i int) ([]telegram.FloodWaitSeen, int) {
	all := p.c.FloodWaits()
	return all[i:], len(all)
}

func floodText(waits []telegram.FloodWaitSeen) string {
	if len(waits) == 0 {
		return "no flood waits"
	}
	var longest time.Duration
	types := map[string]int{}
	for _, w := range waits {
		longest = max(longest, w.Duration)
		types[w.Type+" on "+w.Method]++
	}
	var parts []string
	for k, n := range types {
		parts = append(parts, fmt.Sprintf("%dx %s", n, k))
	}
	slices.Sort(parts)
	return fmt.Sprintf("%d flood waits (longest %v: %s)", len(waits), longest, strings.Join(parts, ", "))
}

// upload uploads data as one file, conc pieces in flight, and returns
// the InputFile. total gives file_total_parts of piece i of a big file.
func (p *probe) upload(api *tg.Client, step string, name string, data []byte, conc int, total func(i, n int) int) (tg.InputFileClass, error) {
	fileID := randomID()
	n := max((len(data)+pieceSize-1)/pieceSize, 1)
	big := len(data) > smallMax
	if total == nil {
		total = func(i, n int) int { return n }
	}
	g, ctx := errgroup.WithContext(p.ctx)
	g.SetLimit(conc)
	var saved atomic.Bool
	for i := range n {
		piece := data[min(i*pieceSize, len(data)):min((i+1)*pieceSize, len(data))]
		g.Go(func() error {
			var req any
			var err error
			start := time.Now()
			if big {
				r := &tg.UploadSaveBigFilePartRequest{FileID: fileID, FilePart: i, FileTotalParts: total(i, n), Bytes: piece}
				req = r
				_, err = api.UploadSaveBigFilePart(ctx, r)
			} else {
				r := &tg.UploadSaveFilePartRequest{FileID: fileID, FilePart: i, Bytes: piece}
				req = r
				_, err = api.UploadSaveFilePart(ctx, r)
			}
			if err != nil || saved.CompareAndSwap(false, true) {
				p.save(fmt.Sprintf("%s-piece%d", step, i), req, true, err, time.Since(start))
			}
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	if big {
		return &tg.InputFileBig{ID: fileID, Parts: n, Name: name}, nil
	}
	return &tg.InputFile{ID: fileID, Parts: n, Name: name, MD5Checksum: hexMD5(data)}, nil
}

// sendMedia posts media with a caption and returns the new message.
func (p *probe) sendMedia(step string, media tg.InputMediaClass, caption string, rid int64) (*tg.Message, tg.UpdatesClass, error) {
	req := &tg.MessagesSendMediaRequest{Peer: p.peer, Media: media, Message: caption, RandomID: rid}
	start := time.Now()
	res, err := p.api.MessagesSendMedia(p.ctx, req)
	p.save(step, req, res, err, time.Since(start))
	if err != nil {
		return nil, nil, err
	}
	return newMessage(res), res, nil
}

// sendDoc posts an uploaded file as a document.
func (p *probe) sendDoc(step string, file tg.InputFileClass, name, caption string, rid int64) (*tg.Message, tg.UpdatesClass, error) {
	return p.sendMedia(step, &tg.InputMediaUploadedDocument{
		ForceFile:  true,
		File:       file,
		MimeType:   "application/octet-stream",
		Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: name}},
	}, caption, rid)
}

// sendText posts a text message.
func (p *probe) sendText(step, text string, rid int64) (*tg.Message, error) {
	req := &tg.MessagesSendMessageRequest{Peer: p.peer, Message: text, RandomID: rid}
	start := time.Now()
	res, err := p.api.MessagesSendMessage(p.ctx, req)
	if step != "" {
		p.save(step, req, res, err, time.Since(start))
	}
	if err != nil {
		return nil, err
	}
	return newMessage(res), nil
}

// newMessage returns the new channel message of an Updates answer.
func newMessage(u tg.UpdatesClass) *tg.Message {
	var updates []tg.UpdateClass
	switch u := u.(type) {
	case *tg.Updates:
		updates = u.Updates
	case *tg.UpdatesCombined:
		updates = u.Updates
	}
	for _, upd := range updates {
		if n, ok := upd.(*tg.UpdateNewChannelMessage); ok {
			if m, ok := n.Message.(*tg.Message); ok {
				return m
			}
		}
	}
	return nil
}

// updateKinds lists the update types of an answer.
func updateKinds(u tg.UpdatesClass) string {
	var updates []tg.UpdateClass
	switch u := u.(type) {
	case *tg.Updates:
		updates = u.Updates
	case *tg.UpdatesCombined:
		updates = u.Updates
	default:
		return fmt.Sprintf("%T", u)
	}
	var kinds []string
	for _, upd := range updates {
		kinds = append(kinds, upd.TypeName())
	}
	return strings.Join(kinds, ",")
}

func documentOf(m *tg.Message) *tg.Document {
	if m == nil {
		return nil
	}
	media, ok := m.Media.(*tg.MessageMediaDocument)
	if !ok {
		return nil
	}
	d, _ := media.Document.(*tg.Document)
	return d
}

func location(d *tg.Document) *tg.InputDocumentFileLocation {
	return &tg.InputDocumentFileLocation{ID: d.ID, AccessHash: d.AccessHash, FileReference: d.FileReference}
}

// getMessages reads the probe channel's messages by id.
func (p *probe) getMessages(step string, ids []int) ([]tg.MessageClass, error) {
	input := make([]tg.InputMessageClass, len(ids))
	for i, id := range ids {
		input[i] = &tg.InputMessageID{ID: id}
	}
	req := &tg.ChannelsGetMessagesRequest{Channel: p.channel, ID: input}
	start := time.Now()
	res, err := p.api.ChannelsGetMessages(p.ctx, req)
	if step != "" {
		p.save(step, req, res, err, time.Since(start))
	}
	if err != nil {
		return nil, err
	}
	return messagesOf(res)
}

func messagesOf(res tg.MessagesMessagesClass) ([]tg.MessageClass, error) {
	modified, ok := res.AsModified()
	if !ok {
		return nil, fmt.Errorf("unexpected answer %T", res)
	}
	return modified.GetMessages(), nil
}

// history runs one messages.getHistory on the probe channel.
func (p *probe) history(step string, req tg.MessagesGetHistoryRequest) ([]tg.MessageClass, error) {
	req.Peer = p.peer
	start := time.Now()
	res, err := p.api.MessagesGetHistory(p.ctx, &req)
	if step != "" {
		p.save(step, &req, res, err, time.Since(start))
	}
	if err != nil {
		return nil, err
	}
	return messagesOf(res)
}

// getFile reads one span of a document.
func (p *probe) getFile(api *tg.Client, step string, loc tg.InputFileLocationClass, offset int64, limit int, precise bool) ([]byte, error) {
	req := &tg.UploadGetFileRequest{Precise: precise, Location: loc, Offset: offset, Limit: limit}
	start := time.Now()
	res, err := api.UploadGetFile(p.ctx, req)
	if step != "" {
		p.save(step, req, res, err, time.Since(start))
	}
	if err != nil {
		return nil, err
	}
	f, ok := res.(*tg.UploadFile)
	if !ok {
		return nil, fmt.Errorf("unexpected answer %T", res)
	}
	return f.Bytes, nil
}

// fileAPI is the API of the file pool of the DC that holds d.
func (p *probe) fileAPI(d *tg.Document) (*tg.Client, error) {
	return p.c.FileDC(p.ctx, d.DCID)
}

// postDoc uploads data on the main connection and posts it.
func (p *probe) postDoc(step, name string, data []byte, conc int) (*doc, error) {
	file, err := p.upload(p.api, step+"-upload", name, data, conc, nil)
	if err != nil {
		return nil, err
	}
	m, _, err := p.sendDoc(step+"-send", file, name, partCaption(name, data), randomID())
	if err != nil {
		return nil, err
	}
	d := documentOf(m)
	if d == nil {
		return nil, errors.New("no document in the answer")
	}
	return &doc{msg: m, doc: d, data: data}, nil
}

// bigDoc returns the 256 MiB document, posting it if Q2 didn't.
func (p *probe) bigDoc() (*doc, error) {
	if p.big != nil {
		return p.big, nil
	}
	d, err := p.postDoc("big", "probe-256m.bin", p.payload(bigPartSize), 8)
	p.big = d
	return d, err
}

// smallDoc returns a 12 MiB document.
func (p *probe) smallDoc() (*doc, error) {
	if p.small != nil {
		return p.small, nil
	}
	d, err := p.postDoc("small", "probe-12m.bin", p.payload(smallDocSize), 4)
	p.small = d
	return d, err
}

// anyDoc returns a document, preferring one that already exists.
func (p *probe) anyDoc() (*doc, error) {
	if p.big != nil {
		return p.big, nil
	}
	return p.smallDoc()
}

// planSpans is the read planner of the design spec: aligned spans that
// cover [off, end).
func planSpans(off, end int64) [][2]int64 {
	var spans [][2]int64
	start := off &^ (spanMin - 1)
	for start < end {
		l := int64(spanMax)
		for start%l != 0 {
			l /= 2
		}
		for l > spanMin && start+l/2 >= end {
			l /= 2
		}
		spans = append(spans, [2]int64{start, l})
		start += l
	}
	return spans
}

// --- the questions ---------------------------------------------------------

// Q1: limits from help.getAppConfig and help.getConfig, and the caption
// budget of a record.
func (p *probe) q1() error {
	start := time.Now()
	res, err := p.api.HelpGetAppConfig(p.ctx, 0)
	p.save("q01-appconfig", nil, res, err, time.Since(start))
	if err != nil {
		return err
	}
	keys := map[string]float64{}
	if cfg, ok := res.(*tg.HelpAppConfig); ok {
		if obj, ok := cfg.Config.(*tg.JSONObject); ok {
			for _, kv := range obj.Value {
				if n, ok := kv.Value.(*tg.JSONNumber); ok {
					keys[kv.Key] = n.Value
				}
			}
		}
	}
	start = time.Now()
	cfg, err := p.api.HelpGetConfig(p.ctx)
	p.save("q01-config", nil, cfg, err, time.Since(start))
	if err != nil {
		return err
	}
	self, err := p.c.Client().Self(p.ctx)
	if err != nil {
		return err
	}
	captionMax := int(keys["caption_length_limit_default"])
	if self.Premium {
		captionMax = int(keys["caption_length_limit_premium"])
	}
	p.note(1, "upload_max_fileparts default=%v premium=%v (account premium=%v, max part %v MiB); caption_length_limit default=%v premium=%v; config caption_length_max=%d message_length_max=%d",
		keys["upload_max_fileparts_default"], keys["upload_max_fileparts_premium"], self.Premium,
		keys["upload_max_fileparts_default"]*pieceSize/(1<<20),
		keys["caption_length_limit_default"], keys["caption_length_limit_premium"], cfg.CaptionLengthMax, cfg.MessageLengthMax)

	// The longest name whose worst-case last-part record fits.
	lastPart := func(name string) string {
		text, err := record.Encode(record.Record{
			K: record.KindPart, ID: strings.Repeat("f", 32), Index: 9999, Offset: 1 << 42, PartSize: 1 << 31,
			Count: 10000, Parent: strings.Repeat("f", 32), Name: name, Size: 1<<42 + 1<<31,
			ModTime: -9223372036854775808, MD5: strings.Repeat("f", 32), SHA1: strings.Repeat("f", 40),
		})
		if err != nil {
			panic(err)
		}
		return text
	}
	textRecord := func(name string) string {
		text, err := record.Encode(record.Record{
			K: record.KindMove, ID: strings.Repeat("f", 32), Parent: strings.Repeat("f", 32), Name: name,
			ModTime: -9223372036854775808, Nonce: strings.Repeat("f", 16),
		})
		if err != nil {
			panic(err)
		}
		return text
	}
	budget := func(enc func(string) string, limit int) int {
		n := 0
		for len(enc(strings.Repeat("a", n+1))) <= limit {
			n++
		}
		return n
	}
	partBudget := budget(lastPart, captionMax)
	msgBudget := budget(textRecord, cfg.MessageLengthMax)
	p.note(1, "name budget (bytes after JSON escaping): last-part caption %d, text record %d", partBudget, msgBudget)

	// Live: the longest record that fits is accepted, one byte more of
	// name is not.
	for _, extra := range []int{0, 1} {
		name := strings.Repeat("a", partBudget+extra)
		caption := lastPart(name)
		data := p.payload(4096)
		file, err := p.upload(p.api, fmt.Sprintf("q01-caption%d-upload", len(caption)), "c.bin", data, 1, nil)
		if err != nil {
			return err
		}
		_, _, err = p.sendDoc(fmt.Sprintf("q01-caption%d-send", len(caption)), file, "c.bin", caption, randomID())
		p.note(1, "caption of %d chars: %s", len(caption), errText(err))
	}
	return nil
}

// Q2: upload throughput of a 256 MiB part.
func (p *probe) q2() error {
	data := p.payload(bigPartSize)
	var moved int64
	pool, err := p.c.Pool(4)
	if err != nil {
		return err
	}
	runs := []struct {
		label string
		api   *tg.Client
		conc  int
	}{
		{"conn", p.api, 1}, {"conn", p.api, 2}, {"conn", p.api, 4}, {"conn", p.api, 8},
		{"pool4", pool, 1}, {"pool4", pool, 2}, {"pool4", pool, 4}, {"pool4", pool, 8},
	}
	var results []string
	for _, r := range runs {
		if moved+bigPartSize > transferCap {
			results = append(results, fmt.Sprintf("%s c%d skipped (3 GiB cap)", r.label, r.conc))
			continue
		}
		_, fi := p.floodsSince(0)
		step := fmt.Sprintf("q02-%s-c%d", r.label, r.conc)
		start := time.Now()
		file, err := p.upload(r.api, step, "probe-256m.bin", data, r.conc, nil)
		elapsed := time.Since(start)
		moved += bigPartSize
		waits, _ := p.floodsSince(fi)
		if err != nil {
			results = append(results, fmt.Sprintf("%s c%d: %s after %v, %s", r.label, r.conc, errText(err), elapsed.Round(time.Second), floodText(waits)))
			if tgerr.Is(err, tgerr.ErrFloodWait, tgerr.ErrPremiumFloodWait) {
				break
			}
			continue
		}
		results = append(results, fmt.Sprintf("%s c%d %.1f MiB/s (%s)", r.label, r.conc, mibps(bigPartSize, elapsed), floodText(waits)))
		fmt.Println("  ", results[len(results)-1])
		if p.big == nil {
			m, _, err := p.sendDoc(step+"-send", file, "probe-256m.bin", partCaption("probe-256m.bin", data), randomID())
			if err != nil {
				return err
			}
			if d := documentOf(m); d != nil {
				if d.Size != bigPartSize {
					p.note(2, "document size %d != %d", d.Size, bigPartSize)
				}
				p.big = &doc{msg: m, doc: d, data: data}
			}
		}
	}
	p.note(2, "%s", strings.Join(results, "; "))
	return nil
}

// Q3: download throughput, and which DC holds the documents.
func (p *probe) q3() error {
	d, err := p.bigDoc()
	if err != nil {
		return err
	}
	home := p.c.Client().Config().ThisDC
	p.note(3, "home DC %d, document DC %d", home, d.doc.DCID)
	// One span on the main connection: does it need the file DC?
	_, err = p.getFile(p.api, "q03-main-conn", location(d.doc), 0, spanMax, true)
	p.note(3, "getFile on the main connection: %s", errText(err))
	api, err := p.fileAPI(d.doc)
	if err != nil {
		return err
	}
	size := int64(len(d.data))
	var moved int64
	var results []string
	for _, conc := range []int{1, 2, 4, 8} {
		if moved+size > transferCap {
			results = append(results, fmt.Sprintf("c%d skipped (3 GiB cap)", conc))
			continue
		}
		_, fi := p.floodsSince(0)
		buf := make([]byte, size)
		g, ctx := errgroup.WithContext(p.ctx)
		g.SetLimit(conc)
		start := time.Now()
		var saved atomic.Bool
		for off := int64(0); off < size; off += spanMax {
			g.Go(func() error {
				req := &tg.UploadGetFileRequest{Precise: true, Location: location(d.doc), Offset: off, Limit: spanMax}
				t := time.Now()
				res, err := api.UploadGetFile(ctx, req)
				if err != nil || saved.CompareAndSwap(false, true) {
					p.save(fmt.Sprintf("q03-c%d-off%d", conc, off), req, res, err, time.Since(t))
				}
				if err != nil {
					return err
				}
				f, ok := res.(*tg.UploadFile)
				if !ok {
					return fmt.Errorf("unexpected answer %T", res)
				}
				copy(buf[off:], f.Bytes)
				return nil
			})
		}
		err := g.Wait()
		elapsed := time.Since(start)
		moved += size
		waits, _ := p.floodsSince(fi)
		if err != nil {
			results = append(results, fmt.Sprintf("c%d: %s (%s)", conc, errText(err), floodText(waits)))
			continue
		}
		same := hexMD5(buf) == hexMD5(d.data)
		results = append(results, fmt.Sprintf("c%d %.1f MiB/s (md5 match %v, %s)", conc, mibps(size, elapsed), same, floodText(waits)))
		fmt.Println("  ", results[len(results)-1])
	}
	p.note(3, "%s", strings.Join(results, "; "))
	return nil
}

// Q4: the form of file_reference, its lifetime and the expiry error.
func (p *probe) q4() error {
	d, err := p.anyDoc()
	if err != nil {
		return err
	}
	ref := slices.Clone(d.doc.FileReference)
	p.note(4, "file_reference %d bytes, first byte 0x%02x", len(ref), ref[0])
	msgs, err := p.getMessages("q04-refetch", []int{d.msg.ID})
	if err != nil {
		return err
	}
	if len(msgs) == 1 {
		if nd := documentOf(asMessage(msgs[0])); nd != nil {
			p.note(4, "refetched at once: same reference %v", string(nd.FileReference) == string(ref))
		}
	}
	api, err := p.fileAPI(d.doc)
	if err != nil {
		return err
	}
	_, err = p.getFile(api, "q04-fresh", location(d.doc), 0, spanMin, true)
	p.note(4, "fresh reference: %s", errText(err))
	bad := slices.Clone(ref)
	bad[len(bad)-1] ^= 0xff
	loc := location(d.doc)
	loc.FileReference = bad
	_, err = p.getFile(api, "q04-corrupt", loc, 0, spanMin, true)
	p.note(4, "corrupted reference: %s", errText(err))
	loc = location(d.doc)
	loc.FileReference = []byte{}
	_, err = p.getFile(api, "q04-empty", loc, 0, spanMin, true)
	p.note(4, "empty reference: %s", errText(err))
	// The reference of another message's document.
	if p.big != nil && p.small != nil {
		loc = location(p.big.doc)
		loc.FileReference = p.small.doc.FileReference
		_, err = p.getFile(api, "q04-other", loc, 0, spanMin, true)
		p.note(4, "another document's reference: %s", errText(err))
	}
	if !p.slow {
		p.note(4, "reuse after 1 h: not run (needs -slow)")
		return nil
	}
	p.later = append(p.later, slowCheck{q: 4, due: time.Now().Add(time.Hour), fn: func() string {
		_, err := p.getFile(api, "q04-after-1h", location(d.doc), 0, spanMin, true)
		res := "old reference after 1 h: " + errText(err)
		if msgs, err := p.getMessages("q04-refetch-1h", []int{d.msg.ID}); err == nil && len(msgs) == 1 {
			if nd := documentOf(asMessage(msgs[0])); nd != nil {
				res += fmt.Sprintf(", refetched reference same %v", string(nd.FileReference) == string(ref))
			}
		}
		return res
	}})
	return nil
}

func asMessage(m tg.MessageClass) *tg.Message {
	msg, _ := m.(*tg.Message)
	return msg
}

// Q5: a 0-byte upload.
func (p *probe) q5() error {
	fileID := randomID()
	req := &tg.UploadSaveFilePartRequest{FileID: fileID, FilePart: 0, Bytes: []byte{}}
	start := time.Now()
	ok, err := p.api.UploadSaveFilePart(p.ctx, req)
	p.save("q05-save-empty-part", req, ok, err, time.Since(start))
	p.note(5, "saveFilePart with 0 bytes: %s", errText(err))
	caption := dirRecord("empty-probe")
	_, _, err = p.sendDoc("q05-send-1part", &tg.InputFile{ID: fileID, Parts: 1, Name: "empty", MD5Checksum: hexMD5(nil)}, "empty", caption, randomID())
	p.note(5, "sendMedia of it (parts=1): %s", errText(err))
	_, _, err = p.sendDoc("q05-send-0parts", &tg.InputFile{ID: randomID(), Parts: 0, Name: "empty", MD5Checksum: hexMD5(nil)}, "empty", caption, randomID())
	p.note(5, "sendMedia with parts=0 and nothing uploaded: %s", errText(err))
	return nil
}

// Q6: the same random_id twice.
func (p *probe) q6() error {
	rid := randomID()
	text := dirRecord("dup-probe")
	m1, err := p.sendText("q06-text-first", text, rid)
	if err != nil {
		return err
	}
	m2, err := p.sendText("q06-text-same", text, rid)
	p.note(6, "sendMessage again with the same random_id and text: %s", dupResult(m1, m2, err))
	m3, err := p.sendText("q06-text-other", dirRecord("dup-probe-2"), rid)
	p.note(6, "same random_id, other text: %s", dupResult(m1, m3, err))
	if _, err := p.deleteMessages("q06-delete-first", []int{m1.ID}); err != nil {
		return err
	}
	m4, err := p.sendText("q06-text-after-delete", text, rid)
	p.note(6, "same random_id after the message was deleted: %s", dupResult(m1, m4, err))

	data := p.payload(64 << 10)
	file, err := p.upload(p.api, "q06-media-upload", "dup.bin", data, 1, nil)
	if err != nil {
		return err
	}
	rid = randomID()
	caption := partCaption("dup.bin", data)
	d1, _, err := p.sendDoc("q06-media-first", file, "dup.bin", caption, rid)
	if err != nil {
		return err
	}
	d2, _, err := p.sendDoc("q06-media-same", file, "dup.bin", caption, rid)
	p.note(6, "sendMedia again with the same random_id: %s", dupResult(d1, d2, err))
	// What the channel holds now.
	msgs, err := p.history("q06-history", tg.MessagesGetHistoryRequest{Limit: 10})
	if err == nil {
		var dups int
		for _, m := range msgs {
			if msg := asMessage(m); msg != nil && (msg.Message == text || msg.Message == caption) {
				dups++
			}
		}
		p.note(6, "channel holds %d messages with these texts", dups)
	}
	return nil
}

func dupResult(first, second *tg.Message, err error) string {
	switch {
	case err != nil:
		return errText(err)
	case second == nil:
		return "ok, no new message in the answer"
	case second.ID == first.ID:
		return fmt.Sprintf("ok, the same message %d", second.ID)
	}
	return fmt.Sprintf("ok, a NEW message %d (first %d)", second.ID, first.ID)
}

// Q7: reuse of an uploaded InputFile.
func (p *probe) q7() error {
	data := p.payload(smallDocSize)
	file, err := p.upload(p.api, "q07-upload-f", "reuse.bin", data, 4, nil)
	if err != nil {
		return err
	}
	m1, _, err := p.sendDoc("q07-send-1", file, "reuse.bin", partCaption("reuse.bin", data), randomID())
	if err != nil {
		return err
	}
	m2, _, err := p.sendDoc("q07-send-2", file, "reuse.bin", partCaption("reuse.bin", data), randomID())
	p.note(7, "second sendMedia of a sent InputFileBig at once: %s", docReuse(m1, m2, err))
	unsent, err := p.upload(p.api, "q07-upload-g", "unsent.bin", data, 4, nil)
	if err != nil {
		return err
	}
	if !p.slow {
		p.note(7, "reuse after 10 min: not run (needs -slow)")
		return nil
	}
	p.later = append(p.later, slowCheck{q: 7, due: time.Now().Add(10 * time.Minute), fn: func() string {
		m3, _, err := p.sendDoc("q07-send-after-10m", file, "reuse.bin", partCaption("reuse.bin", data), randomID())
		res := "sent InputFileBig again after 10 min: " + docReuse(m1, m3, err)
		_, _, err = p.sendDoc("q07-send-unsent-after-10m", unsent, "unsent.bin", partCaption("unsent.bin", data), randomID())
		return res + "; never-sent InputFileBig after 10 min: " + errText(err)
	}})
	return nil
}

func docReuse(first, second *tg.Message, err error) string {
	if err != nil {
		return errText(err)
	}
	d1, d2 := documentOf(first), documentOf(second)
	if d1 == nil || d2 == nil {
		return "ok, but no document in the answer"
	}
	return fmt.Sprintf("ok, new message %d, same document id %v", second.ID, d1.ID == d2.ID)
}

// Q8: server-side copy with inputMediaDocument.
func (p *probe) q8() error {
	d, err := p.postDoc("q08-source", "source.bin", p.payload(2<<20), 4)
	if err != nil {
		return err
	}
	media := &tg.InputMediaDocument{ID: &tg.InputDocument{ID: d.doc.ID, AccessHash: d.doc.AccessHash, FileReference: d.doc.FileReference}}
	start := time.Now()
	m, _, err := p.sendMedia("q08-copy", media, partCaption("copy.bin", d.data), randomID())
	elapsed := time.Since(start)
	if err != nil {
		p.note(8, "FAILED: %s", errText(err))
		return nil
	}
	nd := documentOf(m)
	if nd == nil {
		p.note(8, "FAILED: no document in the answer")
		return nil
	}
	p.note(8, "new message %d (source %d), same document id %v, size %d, in %v; caption is the new record %v",
		m.ID, d.msg.ID, nd.ID == d.doc.ID, nd.Size, elapsed.Round(time.Millisecond), m.Message != d.msg.Message)
	// The copy stays readable after the source is deleted.
	if _, err := p.deleteMessages("q08-delete-source", []int{d.msg.ID}); err != nil {
		return err
	}
	api, err := p.fileAPI(nd)
	if err != nil {
		return err
	}
	b, err := p.getFile(api, "q08-read-copy", location(nd), 0, spanMax, true)
	same := err == nil && hexMD5(b) == hexMD5(d.data[:min(spanMax, len(d.data))])
	p.note(8, "copy readable after deleting the source: %s, bytes match %v", errText(err), same)
	return nil
}

func (p *probe) deleteMessages(step string, ids []int) (*tg.MessagesAffectedMessages, error) {
	req := &tg.ChannelsDeleteMessagesRequest{Channel: p.channel, ID: ids}
	start := time.Now()
	res, err := p.api.ChannelsDeleteMessages(p.ctx, req)
	p.save(step, req, res, err, time.Since(start))
	return res, err
}

// Q9: channels.deleteMessages with 100 ids, and what remains.
func (p *probe) q9() error {
	var ids []int
	for i := range 120 {
		step := ""
		if i == 0 {
			step = "q09-post"
		}
		m, err := p.sendText(step, dirRecord(fmt.Sprintf("del-%03d", i)), randomID())
		if err != nil {
			return err
		}
		if m == nil {
			return errors.New("no message in the answer")
		}
		ids = append(ids, m.ID)
	}
	res, err := p.deleteMessages("q09-delete-100", ids[:100])
	if err != nil {
		p.note(9, "100 ids: %s", errText(err))
	} else {
		p.note(9, "100 ids: ok, pts_count %d", res.PtsCount)
	}
	more := slices.Clone(ids[100:])
	for i := range 81 {
		more = append(more, ids[len(ids)-1]+1000+i)
	}
	res, err = p.deleteMessages("q09-delete-101", more)
	if err != nil {
		p.note(9, "101 ids (20 real): %s", errText(err))
	} else {
		p.note(9, "101 ids (20 real): ok, pts_count %d", res.PtsCount)
	}
	msgs, err := p.getMessages("q09-get-deleted", []int{ids[0], ids[50], ids[99], ids[110]})
	if err != nil {
		return err
	}
	var kinds []string
	for _, m := range msgs {
		kinds = append(kinds, m.TypeName())
	}
	p.note(9, "getMessages of deleted ids: %s", strings.Join(kinds, ","))
	_, err = p.deleteMessages("q09-delete-again", ids[:3])
	p.note(9, "deleting deleted ids again: %s", errText(err))
	return nil
}

// Q10: ascending history paging, and its throughput.
func (p *probe) q10() error {
	// Fill the channel with 250 records and delete every third one, so
	// that the pages cross gaps.
	var posted []int
	for i := range 250 {
		m, err := p.sendText("", dirRecord(fmt.Sprintf("page-%03d", i)), randomID())
		if err != nil {
			return err
		}
		if m == nil {
			return errors.New("no message in the answer")
		}
		posted = append(posted, m.ID)
	}
	var gaps []int
	for i := 0; i < len(posted); i += 3 {
		gaps = append(gaps, posted[i])
	}
	if _, err := p.deleteMessages("q10-make-gaps", gaps); err != nil {
		return err
	}
	top, err := p.history("q10-top", tg.MessagesGetHistoryRequest{Limit: 1})
	if err != nil {
		return err
	}
	if len(top) == 0 {
		return errors.New("empty channel")
	}
	topID := top[0].GetID()
	// The truth: every id that still exists.
	var truth []int
	for from := 1; from <= topID; from += 100 {
		var ids []int
		for id := from; id < from+100 && id <= topID; id++ {
			ids = append(ids, id)
		}
		msgs, err := p.getMessages("", ids)
		if err != nil {
			return err
		}
		for _, m := range msgs {
			if _, empty := m.(*tg.MessageEmpty); !empty {
				truth = append(truth, m.GetID())
			}
		}
	}
	slices.Sort(truth)
	// Recipe: offset_id=last+1, add_offset=-limit, limit, min_id=last.
	page := func(step string, last, limit int) ([]int, error) {
		msgs, err := p.history(step, tg.MessagesGetHistoryRequest{OffsetID: last + 1, AddOffset: -limit, Limit: limit, MinID: last})
		if err != nil {
			return nil, err
		}
		var ids []int
		for _, m := range msgs {
			ids = append(ids, m.GetID())
		}
		return ids, nil
	}
	walk := func(limit int, saveFirst bool) ([]int, int, bool, error) {
		var got []int
		last, pages, descending := 0, 0, true
		for {
			step := ""
			if saveFirst && pages < 2 {
				step = fmt.Sprintf("q10-page-l%d-%d", limit, pages)
			}
			ids, err := page(step, last, limit)
			if err != nil {
				return nil, pages, descending, err
			}
			pages++
			if len(ids) == 0 {
				return got, pages, descending, nil
			}
			if !slices.IsSortedFunc(ids, func(a, b int) int { return b - a }) {
				descending = false
			}
			slices.Sort(ids)
			got = append(got, ids...)
			last = ids[len(ids)-1]
		}
	}
	for _, limit := range []int{7, 100} {
		got, pages, desc, err := walk(limit, true)
		if err != nil {
			p.note(10, "limit %d: %s", limit, errText(err))
			continue
		}
		p.note(10, "recipe offset_id=last+1 add_offset=-L limit=L min_id=last, L=%d: %d pages, %d of %d messages (top %d), exact %v, pages newest-first %v",
			limit, pages, len(got), len(truth), topID, slices.Equal(got, truth), desc)
	}
	// Throughput: p.pages pages of 100.
	_, fi := p.floodsSince(0)
	start := time.Now()
	last, pages := 0, 0
	var perr error
	for pages < p.pages {
		ids, err := page("", last, 100)
		if err != nil {
			perr = err
			break
		}
		pages++
		if len(ids) == 0 {
			last = 0
			continue
		}
		last = slices.Max(ids)
	}
	elapsed := time.Since(start)
	waits, _ := p.floodsSince(fi)
	rate := float64(pages) / elapsed.Seconds()
	p.note(10, "%d pages in %v (%.1f pages/s, %s, error %s) → about %v per 100 000 messages",
		pages, elapsed.Round(time.Second), rate, floodText(waits), errText(perr), (time.Duration(1000/rate) * time.Second).Round(time.Second))
	return nil
}

// Q11: saveBigFilePart with file_total_parts=-1 until the last piece.
func (p *probe) q11() error {
	data := p.payload(smallDocSize)
	n := (len(data) + pieceSize - 1) / pieceSize
	for _, variant := range []struct {
		label string
		total func(i, n int) int
	}{
		{"-1 until the last piece", func(i, n int) int {
			if i == n-1 {
				return n
			}
			return -1
		}},
		{"-1 on every piece", func(i, n int) int { return -1 }},
	} {
		step := "q11-until-last"
		if variant.label == "-1 on every piece" {
			step = "q11-every"
		}
		file, err := p.upload(p.api, step, "stream.bin", data, 1, variant.total)
		if err != nil {
			p.note(11, "%s: upload %s", variant.label, errText(err))
			continue
		}
		m, _, err := p.sendDoc(step+"-send", file, "stream.bin", partCaption("stream.bin", data), randomID())
		if err != nil {
			p.note(11, "%s: sendMedia %s", variant.label, errText(err))
			continue
		}
		d := documentOf(m)
		if d == nil {
			p.note(11, "%s: no document", variant.label)
			continue
		}
		api, err := p.fileAPI(d)
		if err != nil {
			return err
		}
		buf := make([]byte, 0, len(data))
		for off := int64(0); off < int64(len(data)); off += spanMax {
			b, err := p.getFile(api, "", location(d), off, spanMax, true)
			if err != nil {
				return err
			}
			buf = append(buf, b...)
		}
		p.note(11, "%s (%d pieces): accepted, size %d, content matches %v", variant.label, n, d.Size, hexMD5(buf) == hexMD5(data))
	}
	return nil
}

// Q12: upload.getFileHashes on our document.
func (p *probe) q12() error {
	d, err := p.anyDoc()
	if err != nil {
		return err
	}
	api, err := p.fileAPI(d.doc)
	if err != nil {
		return err
	}
	size := int64(len(d.data))
	var off int64
	calls, perCall, limit, bad := 0, 0, 0, 0
	_, fi := p.floodsSince(0)
	start := time.Now()
	for off < size {
		req := &tg.UploadGetFileHashesRequest{Location: location(d.doc), Offset: off}
		t := time.Now()
		hashes, err := api.UploadGetFileHashes(p.ctx, req)
		if calls == 0 || err != nil {
			p.save(fmt.Sprintf("q12-hashes-%d", calls), req, hashes, err, time.Since(t))
		}
		if err != nil {
			p.note(12, "after %d calls: %s", calls, errText(err))
			return nil
		}
		calls++
		if len(hashes) == 0 {
			break
		}
		if calls == 1 {
			perCall, limit = len(hashes), hashes[0].Limit
		}
		for _, h := range hashes {
			end := min(h.Offset+int64(h.Limit), size)
			sum := sha256.Sum256(d.data[h.Offset:end])
			if string(sum[:]) != string(h.Hash) {
				bad++
			}
			off = max(off, h.Offset+int64(h.Limit))
		}
	}
	waits, _ := p.floodsSince(fi)
	p.note(12, "works: %d hashes per call, each sha256 of %d bytes; %d MiB took %d calls in %v (%s); mismatches %d",
		perCall, limit, size>>20, calls, time.Since(start).Round(time.Millisecond), floodText(waits), bad)
	return nil
}

// Q13: a burst of 200 sendMessage and 200 getMessages, 16 in flight.
func (p *probe) q13() error {
	var ids []int
	var idsMu sync.Mutex
	burst := func(label string, fn func(i int) error) {
		_, fi := p.floodsSince(0)
		g, ctx := errgroup.WithContext(p.ctx)
		g.SetLimit(16)
		start := time.Now()
		var done atomic.Int32
		for i := range 200 {
			if ctx.Err() != nil {
				break
			}
			g.Go(func() error {
				if err := fn(i); err != nil {
					return err
				}
				done.Add(1)
				return nil
			})
		}
		err := g.Wait()
		elapsed := time.Since(start)
		waits, _ := p.floodsSince(fi)
		p.note(13, "%s: %d/200 in %v (%.1f/s), %s, error %s", label, done.Load(), elapsed.Round(time.Millisecond),
			float64(done.Load())/elapsed.Seconds(), floodText(waits), errText(err))
		p.saveJSON("q13-"+label+"-floods", waits)
	}
	burst("sendMessage", func(i int) error {
		step := ""
		if i == 0 {
			step = "q13-send"
		}
		m, err := p.sendText(step, dirRecord(fmt.Sprintf("burst-%03d", i)), randomID())
		if err != nil {
			p.save(fmt.Sprintf("q13-send-%d-error", i), nil, nil, err, 0)
			return err
		}
		if m != nil {
			idsMu.Lock()
			ids = append(ids, m.ID)
			idsMu.Unlock()
		}
		return nil
	})
	if len(ids) == 0 {
		return errors.New("no messages to read")
	}
	burst("getMessages", func(i int) error {
		step := ""
		if i == 0 {
			step = "q13-get"
		}
		_, err := p.getMessages(step, []int{ids[i%len(ids)]})
		if err != nil {
			p.save(fmt.Sprintf("q13-get-%d-error", i), nil, nil, err, 0)
		}
		return err
	})
	return nil
}

// Q14: the account TTL. Read only.
func (p *probe) q14() error {
	start := time.Now()
	ttl, err := p.api.AccountGetAccountTTL(p.ctx)
	p.save("q14-account-ttl", nil, ttl, err, time.Since(start))
	if err != nil {
		return err
	}
	p.note(14, "account TTL %d days; setAccountTTL not called (read only)", ttl.Days)
	return nil
}

// Q15: the read planner against getFile, byte-exact.
func (p *probe) q15() error {
	d, err := p.bigDoc()
	if err != nil {
		return err
	}
	api, err := p.fileAPI(d.doc)
	if err != nil {
		return err
	}
	size := int64(len(d.data))
	var ranges [][2]int64
	for i := range 20 {
		off := p.rng.Int63n(size)
		var n int64
		switch i % 4 {
		case 0:
			n = 1 + p.rng.Int63n(10<<10)
		case 1:
			n = 1 + p.rng.Int63n(3<<20)
		case 2:
			n = size - off // to the end
		case 3:
			off = (1 << 20) * (1 + p.rng.Int63n(size>>20-2))
			off -= 1 + p.rng.Int63n(8<<10) // just before a 1 MiB boundary
			n = 1 + p.rng.Int63n(64<<10)
		}
		ranges = append(ranges, [2]int64{off, min(off+n, size)})
	}
	for _, precise := range []bool{true, false} {
		exact, spans, saved := 0, 0, false
		var firstErr error
		for _, r := range ranges {
			var buf []byte
			var rerr error
			plan := planSpans(r[0], r[1])
			for _, s := range plan {
				step := ""
				if !saved {
					step = fmt.Sprintf("q15-span-precise-%v", precise)
					saved = true
				}
				b, err := p.getFile(api, step, location(d.doc), s[0], int(s[1]), precise)
				spans++
				if err != nil {
					rerr = err
					p.save(fmt.Sprintf("q15-span-error-%d-%d", s[0], s[1]), nil, nil, err, 0)
					break
				}
				buf = append(buf, b...)
			}
			if rerr != nil {
				firstErr = cmpOr(firstErr, rerr)
				continue
			}
			lo := r[0] - plan[0][0]
			if int64(len(buf)) >= lo+(r[1]-r[0]) && string(buf[lo:lo+(r[1]-r[0])]) == string(d.data[r[0]:r[1]]) {
				exact++
			}
		}
		p.note(15, "precise=%v: %d/20 ranges byte-exact over %d spans, first error %s", precise, exact, spans, errText(firstErr))
	}
	// Spans the planner never makes.
	for _, s := range []struct {
		label  string
		off    int64
		limit  int
		precis bool
	}{
		{"limit 12 KiB (1 MiB % limit != 0) precise=false", 0, 12 << 10, false},
		{"limit 12 KiB precise=true", 0, 12 << 10, true},
		{"offset 4 KiB limit 8 KiB (offset % limit != 0) precise=false", 4 << 10, 8 << 10, false},
		{"crossing 1 MiB precise=true", 1<<20 - 4<<10, 8 << 10, true},
		{"offset not 4 KiB aligned precise=true", 100, 4 << 10, true},
	} {
		_, err := p.getFile(api, "q15-"+strings.NewReplacer(" ", "-", "%", "", "(", "", ")", "", "!", "", "=", "").Replace(s.label), location(d.doc), s.off, s.limit, s.precis)
		p.note(15, "%s: %s", s.label, errText(err))
	}
	return nil
}

func cmpOr(a, b error) error {
	if a != nil {
		return a
	}
	return b
}
