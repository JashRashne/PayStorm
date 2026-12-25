package checker

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/JashRashne/PayStorm/internal/payment"
)

func record(t *testing.T) (whole []byte, ids []string, hash string) {
	t.Helper()
	var buf bytes.Buffer
	w := NewRunWriter(&buf)
	hash = strings.Repeat("ab", 32)
	for i := range 3 {
		id := payment.NewID(time.Now())
		ids = append(ids, id)
		w.Add(id, hash, i > 0) // the first one is never confirmed
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes(), ids, hash
}

func TestRunRecordRoundTrip(t *testing.T) {
	whole, ids, hash := record(t)
	started, confirmed, err := ReadRun(bytes.NewReader(whole))
	if err != nil {
		t.Fatal(err)
	}
	if len(started) != 3 || len(confirmed) != 2 || started[ids[0]] != hash || confirmed[ids[2]] != hash {
		t.Errorf("got %v and %v", started, confirmed)
	}
	if _, ok := confirmed[ids[0]]; ok {
		t.Error("an unconfirmed payment was read as confirmed")
	}
}

func TestCutShortRecordIsRefused(t *testing.T) {
	whole, _, _ := record(t)
	for _, size := range []int{0, 5, len(runHeading), len(whole) - 1, len(whole) - entrySize} {
		if _, _, err := ReadRun(bytes.NewReader(whole[:size])); err == nil {
			t.Errorf("a record cut to %d of %d bytes was accepted", size, len(whole))
		}
	}
	// One payment removed from the middle.
	missing := append(bytes.Clone(whole[:len(runHeading)]), whole[len(runHeading)+entrySize:]...)
	if _, _, err := ReadRun(bytes.NewReader(missing)); err == nil {
		t.Error("a record with a missing payment was accepted")
	}
}

func TestBadPaymentSpoilsTheRecord(t *testing.T) {
	w := NewRunWriter(&bytes.Buffer{})
	w.Add("not-an-id", strings.Repeat("ab", 32), true)
	if w.Finish() == nil {
		t.Error("an unreadable ID was recorded")
	}
}
