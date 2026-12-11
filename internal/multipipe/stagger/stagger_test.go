package stagger

import (
	"testing"
	"time"
)

func TestScheduleFirstSlotIsImmediate(t *testing.T) {
	order, delays := Schedule(5)
	if len(order) != 5 || len(delays) != 5 {
		t.Fatalf("order/delays = %d/%d, want 5/5", len(order), len(delays))
	}
	if delays[0] != 0 {
		t.Fatalf("first delay = %s, want 0", delays[0])
	}
	for i, d := range delays {
		if d < 0 {
			t.Fatalf("delay[%d] = %s is negative", i, d)
		}
	}
	if len(order) > 1 && delays[1] <= 0 {
		t.Fatalf("second delay = %s, want > 0", delays[1])
	}
}

func TestScheduleDelaysAccumulateWithinWindow(t *testing.T) {
	order, delays := Schedule(6)
	seen := make(map[int]bool, len(order))
	for i := 1; i < len(delays); i++ {
		step := delays[i] - delays[i-1]
		if step < 1500*time.Millisecond+500*time.Millisecond {
			t.Fatalf("step %d = %s, want >= 2.0s", i, step)
		}
		if step > 1500*time.Millisecond+2000*time.Millisecond {
			t.Fatalf("step %d = %s, want <= 3.5s", i, step)
		}
	}
	for _, idx := range order {
		if idx < 0 || idx >= 6 {
			t.Fatalf("order contains out-of-range index %d", idx)
		}
		if seen[idx] {
			t.Fatalf("order contains duplicate index %d", idx)
		}
		seen[idx] = true
	}
	if got, want := delays[len(delays)-1], 5*2*time.Second; got < want {
		t.Fatalf("cumulative delay = %s, want >= %s", got, want)
	}
}

func TestScheduleShufflesOrder(t *testing.T) {

	same := 0
	for i := 0; i < 20; i++ {
		order, _ := Schedule(8)
		identity := true
		for idx, want := range order {
			if idx != want {
				identity = false
				break
			}
		}
		if identity {
			same++
		}
	}
	if same == 20 {
		t.Fatal("Schedule returned the identity order for 20 consecutive runs: no shuffling")
	}
}

func TestScheduleHandlesEmptyAndSingle(t *testing.T) {
	if order, delays := Schedule(0); order != nil || delays != nil {
		t.Fatalf("Schedule(0) = %v/%v, want nil/nil", order, delays)
	}
	order, delays := Schedule(1)
	if len(order) != 1 || delays[0] != 0 {
		t.Fatalf("Schedule(1) = %v/%v, want one immediate slot", order, delays)
	}
}
