package loadgen

import (
	"math"
	"math/bits"
	"sync/atomic"
	"time"
)

// histogram counts latencies in buckets that grow with the value, so that every
// answer is within about 1.6% and memory stays fixed, however long the run is.
//
// Values below 128 microseconds have a bucket each. Above that, each doubling is
// split into 64 buckets.
type histogram struct {
	buckets [2048]atomic.Int64
}

func (h *histogram) add(d time.Duration) {
	h.buckets[bucketOf(uint64(max(0, d.Microseconds())))].Add(1)
}

func bucketOf(us uint64) int {
	if us < 128 {
		return int(us)
	}
	shift := bits.Len64(us) - 7
	return min(shift*64+int(us>>shift), 2047)
}

// largestIn is the largest value that falls in a bucket.
func largestIn(bucket int) uint64 {
	if bucket < 128 {
		return uint64(bucket)
	}
	shift := bucket/64 - 1
	return uint64(bucket%64+65)<<shift - 1
}

// percentile returns the time that a share p (0 to 1) of payments did not
// exceed, or 0 if there are none.
func (h *histogram) percentile(p float64) time.Duration {
	var total int64
	for i := range h.buckets {
		total += h.buckets[i].Load()
	}
	if total == 0 {
		return 0
	}
	rank := max(1, int64(math.Ceil(p*float64(total))))
	var seen int64
	for i := range h.buckets {
		if seen += h.buckets[i].Load(); seen >= rank {
			return time.Duration(largestIn(i)) * time.Microsecond
		}
	}
	return 0
}
