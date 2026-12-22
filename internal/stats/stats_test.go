package stats

import (
	"math"
	"testing"
)

func TestPercentile(t *testing.T) {
	hundred := make([]float64, 100)
	for i := range hundred {
		hundred[i] = float64(i + 1)
	}
	for _, c := range []struct {
		in   []float64
		p    float64
		want float64
	}{
		{hundred, 50, 50}, {hundred, 95, 95}, {hundred, 99, 99}, {hundred, 100, 100}, {hundred, 0, 1},
		{[]float64{7}, 99, 7},
		{[]float64{1, 2, 3}, 50, 2},
		{[]float64{1, 2}, 50, 1},
		{[]float64{1, 2}, 51, 2},
	} {
		if got := Percentile(c.in, c.p); got != c.want {
			t.Errorf("Percentile(n=%d, %v) = %v, want %v", len(c.in), c.p, got, c.want)
		}
	}
	if !math.IsNaN(Percentile(nil, 50)) {
		t.Error("empty input should give NaN")
	}
}

func TestSummarize(t *testing.T) {
	runs := []float64{3, 1, 2}
	s := Summarize(runs)
	if s.Median != 2 || s.Min != 1 || s.Max != 3 {
		t.Errorf("got %+v", s)
	}
	if runs[0] != 3 || s.Runs[0] != 3 {
		t.Error("run order must be kept")
	}
	if got := Summarize([]float64{4, 1, 2, 3}).Median; got != 2.5 {
		t.Errorf("even median = %v", got)
	}
	if got := Summarize(nil); got.Median != 0 || got.Runs != nil {
		t.Errorf("empty = %+v", got)
	}
}
