package traffic

import (
	"math"
	"slices"
	"time"
)

// Nodes of different versions add up their buckets, so these never change.
// Each bound is 2^(1/4) times the one before. The middle of a bucket is then at
// most 9 % away from any latency in it.
const (
	latencyBuckets = 104
	firstBound     = 10 * time.Microsecond
)

// latencyBounds holds the upper bound of every bucket but the last, which takes
// the rest: more than about 8 minutes.
var latencyBounds = func() (out [latencyBuckets - 1]time.Duration) {
	for i := range out {
		out[i] = time.Duration(float64(firstBound) * math.Exp2(float64(i)/4))
	}
	return out
}()

func latencyBucket(d time.Duration) int {
	i, _ := slices.BinarySearch(latencyBounds[:], d)
	return i
}

// quantileMS estimates the latency that the part q of all requests stays
// within, in milliseconds. It returns nil without requests.
func quantileMS(buckets *[latencyBuckets]uint64, q float64) *float64 {
	var total, seen uint64
	for _, n := range buckets {
		total += n
	}
	if total == 0 {
		return nil
	}
	rank := uint64(math.Ceil(q * float64(total)))
	i := 0
	for ; i < latencyBuckets-1; i++ {
		if seen += buckets[i]; seen >= rank {
			break
		}
	}
	middle := latencyBounds[min(i, len(latencyBounds)-1)]
	if i > 0 && i < len(latencyBounds) {
		middle = time.Duration(math.Sqrt(float64(latencyBounds[i-1]) * float64(latencyBounds[i])))
	}
	ms := float64(middle) / float64(time.Millisecond)
	return &ms
}
