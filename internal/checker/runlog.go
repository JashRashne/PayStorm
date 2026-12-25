package checker

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
)

// A run record says what happened to every payment that the load generator sent.
// It is binary to stay small: 49 bytes per payment, against about 130 as JSON.
//
//	heading, then one entry per payment: status (1 byte), ID (16), hash (32)
//
// The last entry has the status "finished" and the number of payments. Without
// it, the record was cut short and cannot prove anything.
const (
	runHeading = "paystorm-run-1\n"
	entrySize  = 1 + 16 + 32

	statusUnconfirmed = 0
	statusConfirmed   = 1
	statusFinished    = 2
)

// RunWriter writes a run record while the run is going on, so that memory use
// does not grow with the run. Many goroutines may use it at once.
type RunWriter struct {
	mu    sync.Mutex
	out   *bufio.Writer
	count uint64
	err   error // the first failure; the record is useless after it
}

func NewRunWriter(w io.Writer) *RunWriter {
	r := &RunWriter{out: bufio.NewWriterSize(w, 1<<16)}
	_, r.err = r.out.WriteString(runHeading)
	return r
}

// Add records one payment. Any error is kept and returned by Finish.
func (r *RunWriter) Add(id, hash string, confirmed bool) {
	var entry [entrySize]byte
	if confirmed {
		entry[0] = statusConfirmed
	}
	idBytes, idErr := hex.DecodeString(strings.ReplaceAll(id, "-", ""))
	hashBytes, hashErr := hex.DecodeString(hash)
	bad := idErr != nil || hashErr != nil || len(idBytes) != 16 || len(hashBytes) != 32
	copy(entry[1:17], idBytes)
	copy(entry[17:], hashBytes)

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return
	}
	if bad {
		r.err = fmt.Errorf("cannot record payment %q", id)
		return
	}
	r.count++
	_, r.err = r.out.Write(entry[:])
}

// Finish marks the record as complete.
func (r *RunWriter) Finish() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	var entry [entrySize]byte
	entry[0] = statusFinished
	binary.BigEndian.PutUint64(entry[1:], r.count)
	if _, err := r.out.Write(entry[:]); err != nil {
		return err
	}
	return r.out.Flush()
}

// ReadRun reads a run record. Both results map a payment's ID to its hash.
func ReadRun(r io.Reader) (started, confirmed map[string]string, err error) {
	in := bufio.NewReaderSize(r, 1<<16)
	heading := make([]byte, len(runHeading))
	if _, err := io.ReadFull(in, heading); err != nil || string(heading) != runHeading {
		return nil, nil, errors.New("this is not a run record")
	}
	started, confirmed = map[string]string{}, map[string]string{}
	var entry [entrySize]byte
	for {
		if _, err := io.ReadFull(in, entry[:]); err != nil {
			return nil, nil, errors.New("the run record is incomplete")
		}
		if entry[0] == statusFinished {
			break
		}
		if entry[0] > statusFinished {
			return nil, nil, errors.New("the run record is damaged")
		}
		id, hash := formatID(entry[1:17]), hex.EncodeToString(entry[17:])
		started[id] = hash
		if entry[0] == statusConfirmed {
			confirmed[id] = hash
		}
	}
	if len(started) == 0 || binary.BigEndian.Uint64(entry[1:]) != uint64(len(started)) {
		return nil, nil, errors.New("the run record is empty or does not match its own count")
	}
	return started, confirmed, nil
}

func formatID(b []byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
