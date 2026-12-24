package checker

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Line is one line of the sender's record: a payment, or the final summary.
type Line struct {
	ID        string `json:"id,omitempty"`
	Hash      string `json:"hash,omitempty"`
	Confirmed bool   `json:"confirmed,omitempty"`
	// Finished is set only on the last line. Without it, the record was cut
	// short and cannot prove anything.
	Finished bool `json:"finished,omitempty"`
	Started  int  `json:"started,omitempty"`
}

// ReadRun reads a sender's record.
func ReadRun(r io.Reader) (started, confirmed map[string]string, err error) {
	started, confirmed = map[string]string{}, map[string]string{}
	finished := false
	lines := bufio.NewScanner(r)
	for lines.Scan() {
		var l Line
		if err := json.Unmarshal(lines.Bytes(), &l); err != nil {
			return nil, nil, fmt.Errorf("unreadable line: %w", err)
		}
		if l.Finished {
			finished = l.Started == len(started)
			continue
		}
		started[l.ID] = l.Hash
		if l.Confirmed {
			confirmed[l.ID] = l.Hash
		}
	}
	if err := lines.Err(); err != nil {
		return nil, nil, err
	}
	if !finished || len(started) == 0 {
		return nil, nil, errors.New("the sender's record is incomplete")
	}
	return started, confirmed, nil
}
