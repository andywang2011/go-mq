package kafka

import (
	"testing"
	"time"
)

// B6: retry waits are spread out so consumers do not retry in step.
func TestB6_Jitter(t *testing.T) {
	seen := map[time.Duration]bool{}
	for range 50 {
		d := jitter(time.Second)
		if d < time.Second || d > 1200*time.Millisecond {
			t.Fatalf("%s out of range", d)
		}
		seen[d] = true
	}
	if len(seen) < 2 || jitter(0) != 0 {
		t.Fatalf("distinct=%d zero=%s", len(seen), jitter(0))
	}
}
