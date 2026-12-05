package orderlog

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func testOrder(id uint64) Order {
	return Order{
		ID:         id,
		CustomerID: uint32(id%5000) + 1,
		SKU:        uint32(id%777) + 1,
		Quantity:   uint32(id%9) + 1,
		PriceCents: id*13 + 99,
		CreatedAt:  1_765_000_000_000_000_000 + int64(id),
	}
}

var formats = []Format{JSON, Binary}
var designs = []Design{SyncEach, GroupCommit}

func TestRoundTrip(t *testing.T) {
	for _, f := range formats {
		var buf []byte
		var err error
		for id := uint64(1); id <= 100; id++ {
			if buf, err = Encode(buf, testOrder(id), f); err != nil {
				t.Fatal(err)
			}
		}
		got, err := Decode(bytes.NewReader(buf), f)
		if err != nil {
			t.Fatalf("%v: %v", f, err)
		}
		if len(got) != 100 {
			t.Fatalf("%v: got %d orders, want 100", f, len(got))
		}
		for i, o := range got {
			if want := testOrder(uint64(i + 1)); o != want {
				t.Fatalf("%v: order %d = %+v, want %+v", f, i, o, want)
			}
		}
	}
}

func TestBinaryDetectsCorruption(t *testing.T) {
	buf, _ := Encode(nil, testOrder(1), Binary)
	buf, _ = Encode(buf, testOrder(2), Binary)
	buf[BinaryRecordSize+10] ^= 0xFF
	if _, err := Decode(bytes.NewReader(buf), Binary); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("flipped byte: got %v, want ErrCorrupt", err)
	}
	good, _ := Encode(nil, testOrder(1), Binary)
	if _, err := Decode(bytes.NewReader(good[:BinaryRecordSize-3]), Binary); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("torn record: got %v, want ErrCorrupt", err)
	}
}

// fakeFile records which orders were covered by a Sync call.
type fakeFile struct {
	mu        sync.Mutex
	format    Format
	pending   []byte
	synced    map[uint64]bool
	syncs     int
	syncDelay time.Duration
}

func newFakeFile(f Format, delay time.Duration) *fakeFile {
	return &fakeFile{format: f, synced: map[uint64]bool{}, syncDelay: delay}
}

func (f *fakeFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pending = append(f.pending, p...)
	return len(p), nil
}

func (f *fakeFile) Sync() error {
	if f.syncDelay > 0 {
		time.Sleep(f.syncDelay)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	orders, err := Decode(bytes.NewReader(f.pending), f.format)
	if err != nil {
		return err
	}
	for _, o := range orders {
		f.synced[o.ID] = true
	}
	f.pending = f.pending[:0]
	f.syncs++
	return nil
}

func (f *fakeFile) Close() error { return nil }

func (f *fakeFile) isSynced(id uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.synced[id]
}

// appendConcurrently runs workers goroutines that each append perWorker orders.
func appendConcurrently(t *testing.T, l Log, workers, perWorker int, afterAck func(id uint64)) {
	t.Helper()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id := uint64(w*perWorker + i + 1)
				if err := l.Append(testOrder(id)); err != nil {
					t.Errorf("append %d: %v", id, err)
					return
				}
				if afterAck != nil {
					afterAck(id)
				}
			}
		}(w)
	}
	wg.Wait()
}

// The contract: when Append returns, the order is covered by an fsync.
func TestAckOnlyAfterSync(t *testing.T) {
	for _, d := range designs {
		for _, f := range formats {
			t.Run(fmt.Sprintf("%v/%v", d, f), func(t *testing.T) {
				ff := newFakeFile(f, 200*time.Microsecond)
				l := New(ff, d, f)
				appendConcurrently(t, l, 32, 50, func(id uint64) {
					if !ff.isSynced(id) {
						t.Errorf("order %d acknowledged before fsync", id)
					}
				})
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestGroupCommitSharesFsync(t *testing.T) {
	ff := newFakeFile(JSON, 2*time.Millisecond)
	l := New(ff, GroupCommit, JSON)
	appendConcurrently(t, l, 64, 20, nil)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	st := l.Stats()
	if st.Records != 64*20 {
		t.Fatalf("records = %d, want %d", st.Records, 64*20)
	}
	if st.Syncs >= st.Records {
		t.Fatalf("syncs = %d for %d records: no batching happened", st.Syncs, st.Records)
	}
}

// Every acknowledged order is in the file exactly once, with the same content.
func TestAllAckedOrdersOnDisk(t *testing.T) {
	for _, d := range designs {
		for _, f := range formats {
			t.Run(fmt.Sprintf("%v/%v", d, f), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "orders.log")
				l, err := Open(path, d, f)
				if err != nil {
					t.Fatal(err)
				}
				const workers, per = 16, 40
				appendConcurrently(t, l, workers, per, nil)
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				got, err := ReadFile(path, f)
				if err != nil {
					t.Fatal(err)
				}
				if len(got) != workers*per {
					t.Fatalf("read %d orders, want %d", len(got), workers*per)
				}
				seen := map[uint64]bool{}
				for _, o := range got {
					if seen[o.ID] {
						t.Fatalf("order %d written twice", o.ID)
					}
					seen[o.ID] = true
					if o != testOrder(o.ID) {
						t.Fatalf("order %d changed on disk: %+v", o.ID, o)
					}
				}
				st := l.Stats()
				if st.Records != int64(workers*per) {
					t.Fatalf("stats.Records = %d", st.Records)
				}
				if d == SyncEach && st.Syncs != st.Records {
					t.Fatalf("baseline must sync once per order: syncs=%d records=%d", st.Syncs, st.Records)
				}
			})
		}
	}
}

// failingFile simulates a File that fails Write or Sync after a configured
// number of successful calls, and tracks whether any I/O occurs after failure.
type failingFile struct {
	mu           sync.Mutex
	disk         []byte
	writesLeft   int // < 0 means unlimited
	syncsLeft    int // < 0 means unlimited
	writeErr     error
	syncErr      error
	failed       bool
	writesAfter  int
	syncsAfter   int
	partialWrite []byte // optional bytes written to disk before writeErr is returned
}

func (f *failingFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failed {
		f.writesAfter++
		return 0, errors.New("unexpected write after failure")
	}
	if f.writesLeft == 0 {
		f.failed = true
		if len(f.partialWrite) > 0 {
			f.disk = append(f.disk, f.partialWrite...)
		}
		return len(f.partialWrite), f.writeErr
	}
	if f.writesLeft > 0 {
		f.writesLeft--
	}
	f.disk = append(f.disk, p...)
	return len(p), nil
}

func (f *failingFile) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failed {
		f.syncsAfter++
		return errors.New("unexpected sync after failure")
	}
	if f.syncsLeft == 0 {
		f.failed = true
		return f.syncErr
	}
	if f.syncsLeft > 0 {
		f.syncsLeft--
	}
	return nil
}

func (f *failingFile) Close() error { return nil }

func TestFailClosedOnWriteError(t *testing.T) {
	wantErr := errors.New("disk write I/O error")
	for _, d := range designs {
		for _, f := range formats {
			t.Run(fmt.Sprintf("%v/%v", d, f), func(t *testing.T) {
				ff := &failingFile{
					writesLeft: 1,
					syncsLeft:  -1,
					writeErr:   wantErr,
				}
				l := New(ff, d, f)

				if err := l.Append(testOrder(1)); err != nil {
					t.Fatalf("first append failed: %v", err)
				}
				if err := l.Append(testOrder(2)); !errors.Is(err, wantErr) {
					t.Fatalf("second append = %v, want %v", err, wantErr)
				}

				// Subsequent sequential and concurrent appends must fail closed
				// with the same error without touching the underlying file.
				for id := uint64(3); id <= 6; id++ {
					if err := l.Append(testOrder(id)); !errors.Is(err, wantErr) {
						t.Fatalf("append %d = %v, want %v", id, err, wantErr)
					}
				}
				var wg sync.WaitGroup
				for id := uint64(7); id <= 14; id++ {
					wg.Add(1)
					go func(id uint64) {
						defer wg.Done()
						if err := l.Append(testOrder(id)); !errors.Is(err, wantErr) {
							t.Errorf("concurrent append %d = %v, want %v", id, err, wantErr)
						}
					}(id)
				}
				wg.Wait()

				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				if ff.writesAfter != 0 || ff.syncsAfter != 0 {
					t.Fatalf("I/O continued after error: writesAfter=%d syncsAfter=%d", ff.writesAfter, ff.syncsAfter)
				}
				if st := l.Stats(); st.Records != 1 || st.Syncs != 1 {
					t.Fatalf("stats = %+v, want Records=1 Syncs=1", st)
				}
			})
		}
	}
}

func TestFailClosedOnSyncErrorAndRecoverPrefix(t *testing.T) {
	wantErr := errors.New("fsync EIO")
	for _, d := range designs {
		for _, f := range formats {
			t.Run(fmt.Sprintf("%v/%v", d, f), func(t *testing.T) {
				ff := &failingFile{
					writesLeft: -1,
					syncsLeft:  1,
					syncErr:    wantErr,
				}
				l := New(ff, d, f)

				if err := l.Append(testOrder(1)); err != nil {
					t.Fatalf("first append failed: %v", err)
				}
				// Order 2 is written to the file buffer, then Sync fails.
				if err := l.Append(testOrder(2)); !errors.Is(err, wantErr) {
					t.Fatalf("second append = %v, want %v", err, wantErr)
				}
				// Order 3 must fail closed without being appended behind order 2.
				if err := l.Append(testOrder(3)); !errors.Is(err, wantErr) {
					t.Fatalf("third append = %v, want %v", err, wantErr)
				}
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				if ff.writesAfter != 0 || ff.syncsAfter != 0 {
					t.Fatalf("I/O continued after error: writesAfter=%d syncsAfter=%d", ff.writesAfter, ff.syncsAfter)
				}

				// Simulate a torn tail left behind by the failed batch and verify
				// Decode recovers the valid prefix up to the last good record.
				corruptDisk := append(append([]byte(nil), ff.disk...), []byte(`{"id":999,"torn"`)...)
				recovered, err := Decode(bytes.NewReader(corruptDisk), f)
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("Decode err = %v, want ErrCorrupt", err)
				}
				if len(recovered) != 2 || recovered[0] != testOrder(1) || recovered[1] != testOrder(2) {
					t.Fatalf("recovered = %+v, want orders [1, 2]", recovered)
				}
			})
		}
	}
}
