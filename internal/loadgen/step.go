package loadgen

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Step is one part of a run: a steady rate, held for some time.
type Step struct {
	Rate int // new payments per second
	For  time.Duration
}

func (s Step) payments() int { return int(float64(s.Rate) * s.For.Seconds()) }

// ParseSteps reads "500:30s,1000:1m": 500 a second for 30 seconds, then 1,000 a
// second for a minute. A steady run is a single step.
func ParseSteps(text string) ([]Step, error) {
	var steps []Step
	for part := range strings.SplitSeq(text, ",") {
		rate, length, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok {
			return nil, fmt.Errorf("step %q must look like 500:30s", part)
		}
		n, err := strconv.Atoi(rate)
		if err != nil || n < 1 || n > 1_000_000 {
			return nil, fmt.Errorf("step %q needs a rate from 1 to 1000000", part)
		}
		d, err := time.ParseDuration(length)
		if err != nil || d < time.Second || d > 24*time.Hour {
			return nil, fmt.Errorf("step %q needs a time from 1s to 24h", part)
		}
		steps = append(steps, Step{n, d})
	}
	return steps, nil
}
