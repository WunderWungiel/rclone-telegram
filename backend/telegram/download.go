package telegram

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/gotd/td/tg"
	"github.com/rclone/rclone/fs"

	"github.com/WunderWungiel/rclone-telegram/backend/telegram/index"
)

// span is one upload.getFile request. Offset and Limit are relative to the
// start of the document holding the part.
type span struct {
	Offset, Limit int64
}

// planReads returns the spans that read [off, end) under Telegram's rules:
// offset and limit are divisible by 4 KiB, a limit divides 1 MiB, and no
// span crosses a 1 MiB boundary. A span may start before off and end after
// end; the caller trims it.
func planReads(off, end int64) []span {
	if off < 0 {
		off = 0
	}
	var spans []span
	for start := off &^ 4095; start < end; {
		limit := int64(1 << 20)
		for start%limit != 0 {
			limit /= 2
		}
		for limit > 4096 && start+limit/2 >= end {
			limit /= 2
		}
		spans = append(spans, span{Offset: start, Limit: limit})
		start += limit
	}
	return spans
}

// downloadConcurrency returns how many spans to prefetch for one open file.
func (s *store) downloadConcurrency() int {
	if s.opt.DownloadConcurrency > 0 {
		return s.opt.DownloadConcurrency
	}
	return defaultConcurrency
}

// spanJob is one span of one part to fetch. skip and take trim the fetched
// bytes to the requested window.
type spanJob struct {
	seq  int
	part index.Part
	span span
	skip int64
	take int64
}

type spanResult struct {
	seq  int
	data []byte
	err  error
}

// downloadReader streams a file's parts in order while fetching up to the
// configured number of spans ahead.
type downloadReader struct {
	s      *store
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	results chan spanResult
	pending map[int]spanResult
	next    int

	refreshMu sync.Mutex
	refreshed map[int]index.Part // MsgID → part with the current file reference

	cur []byte
	err error

	closeOnce sync.Once
	closed    atomic.Bool
}

// Open implements fs.Object.
func (o *Object) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	entry := o.entry.Load()
	fs.FixRangeOption(options, entry.Size)
	off, end := int64(0), entry.Size
	for _, option := range options {
		if rangeOption, ok := option.(*fs.RangeOption); ok {
			var limit int64
			off, limit = rangeOption.Decode(entry.Size)
			if limit < 0 {
				end = entry.Size
			} else {
				end = min(off+limit, entry.Size)
			}
			break
		}
	}
	off = max(off, 0)
	end = max(min(end, entry.Size), off)

	parts, err := o.fs.s.ix().Parts(ctx, entry.ID)
	if err != nil {
		return nil, err
	}
	if off >= end || len(parts) == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}

	prefetch := o.fs.s.downloadConcurrency()
	ctx, cancel := context.WithCancel(ctx)
	r := &downloadReader{
		s: o.fs.s, ctx: ctx, cancel: cancel,
		results:   make(chan spanResult, prefetch),
		pending:   make(map[int]spanResult),
		refreshed: make(map[int]index.Part),
		done:      make(chan struct{}),
	}
	jobs := make(chan spanJob)
	workers := min(prefetch, len(parts))
	if workers < 1 {
		workers = 1
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(jobs)
		produceReads(ctx, parts, off, end, jobs)
	}()
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.work(jobs)
		}()
	}
	go func() {
		wg.Wait()
		close(r.results)
		close(r.done)
	}()
	return r, nil
}

// produceReads cuts the requested file window into per-part jobs, in order.
func produceReads(ctx context.Context, parts []index.Part, off, end int64, jobs chan<- spanJob) {
	seq := 0
	for _, part := range parts {
		if part.Size <= 0 {
			continue
		}
		partStart, partEnd := part.Offset, part.Offset+part.Size
		if partEnd <= off {
			continue
		}
		if partStart >= end {
			return
		}
		localStart, localEnd := max(off, partStart)-partStart, min(end, partEnd)-partStart
		for _, sp := range planReads(localStart, localEnd) {
			from := max(localStart, sp.Offset)
			to := min(localEnd, sp.Offset+sp.Limit)
			if to <= from {
				continue
			}
			select {
			case jobs <- spanJob{
				seq: seq, part: part, span: sp, skip: from - sp.Offset, take: to - from,
			}:
			case <-ctx.Done():
				return
			}
			seq++
		}
	}
}

func (r *downloadReader) work(jobs <-chan spanJob) {
	for job := range jobs {
		if r.ctx.Err() != nil {
			return
		}
		data, err := r.readSpan(job.part, job.span)
		result := spanResult{seq: job.seq, err: err}
		if err == nil {
			if int64(len(data)) < job.skip+job.take {
				result.err = fmt.Errorf("telegram: short read: got %d of %d bytes at span %d+%d",
					len(data), job.skip+job.take, job.span.Offset, job.span.Limit)
			} else {
				result.data = data[job.skip : job.skip+job.take]
			}
		}
		select {
		case r.results <- result:
		case <-r.ctx.Done():
			return
		}
	}
}

// currentPart returns the part with the newest known file reference.
func (r *downloadReader) currentPart(part index.Part) index.Part {
	r.refreshMu.Lock()
	defer r.refreshMu.Unlock()
	if refreshed, ok := r.refreshed[part.MsgID]; ok {
		return refreshed
	}
	return part
}

// readSpan fetches one span, refreshing the file reference once if it has
// expired.
func (r *downloadReader) readSpan(part index.Part, sp span) ([]byte, error) {
	part = r.currentPart(part)
	data, err := r.s.getSpan(r.ctx, part, sp)
	if err == nil {
		return data, nil
	}
	if classify(err) != classFileRef {
		return nil, err
	}
	// Only the first span to see an expiry refreshes the message; the
	// others retry with the reference it stored.
	r.refreshMu.Lock()
	if refreshed, ok := r.refreshed[part.MsgID]; ok {
		part = refreshed
	} else {
		part, err = r.s.refreshPart(r.ctx, part)
		if err != nil {
			r.refreshMu.Unlock()
			return nil, err
		}
		r.refreshed[part.MsgID] = part
	}
	r.refreshMu.Unlock()
	return r.s.getSpan(r.ctx, part, sp)
}

func (s *store) getSpan(ctx context.Context, part index.Part, sp span) ([]byte, error) {
	location := &tg.InputDocumentFileLocation{
		ID: part.Doc.ID, AccessHash: part.Doc.AccessHash, FileReference: part.Doc.FileRef,
	}
	var data []byte
	err := s.pacer.Call(func() (bool, error) {
		var err error
		data, err = s.api.GetFile(ctx, part.Doc.DC, &tg.UploadGetFileRequest{
			Precise: true, CDNSupported: false,
			Location: location, Offset: sp.Offset, Limit: int(sp.Limit),
		})
		return shouldRetry(ctx, err)
	})
	return data, err
}

// refreshPart fetches part's message again, stores its new file reference and
// returns the updated part. A missing message is ErrDataMissing.
func (s *store) refreshPart(ctx context.Context, part index.Part) (index.Part, error) {
	var messages []tg.MessageClass
	err := s.pacer.Call(func() (bool, error) {
		var err error
		messages, err = s.api.GetMessages(ctx, []int{part.MsgID})
		return shouldRetry(ctx, err)
	})
	if err != nil {
		return part, err
	}
	for _, raw := range messages {
		msg, ok := toIndexMsg(raw)
		if !ok || msg.ID != part.MsgID || msg.Doc == nil {
			continue
		}
		if err := s.ix().SetFileRef(ctx, part.MsgID, msg.Doc.FileRef); err != nil {
			return part, err
		}
		part.Doc.ID = msg.Doc.ID
		part.Doc.AccessHash = msg.Doc.AccessHash
		part.Doc.FileRef = msg.Doc.FileRef
		part.Doc.DC = msg.Doc.DC
		return part, nil
	}
	return part, fmt.Errorf("%w: remote %s: message %d is gone; run \"rclone backend fsck %s:\" to repair the index",
		ErrDataMissing, s.name, part.MsgID, s.name)
}

// Read implements io.Reader.
func (r *downloadReader) Read(p []byte) (int, error) {
	if r.closed.Load() {
		if r.err != nil {
			return 0, r.err
		}
		return 0, io.EOF
	}
	for len(r.cur) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		if result, ok := r.pending[r.next]; ok {
			delete(r.pending, r.next)
			r.next++
			if result.err != nil {
				r.err = result.err
				return 0, r.err
			}
			r.cur = result.data
			continue
		}
		result, ok := <-r.results
		if !ok {
			if len(r.pending) > 0 {
				return 0, io.ErrUnexpectedEOF
			}
			return 0, io.EOF
		}
		r.pending[result.seq] = result
	}
	n := copy(p, r.cur)
	r.cur = r.cur[n:]
	return n, nil
}

// Close cancels prefetching and waits for the reader's goroutines.
func (r *downloadReader) Close() error {
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		r.cancel()
		<-r.done
	})
	return nil
}
