package decimal

import "testing"

// Rounding a decimal is exact arithmetic on the digits, not a trip through a
// float. These are the cases where a float would already have gone wrong, and
// the ties, where the two modes must part company.
func TestRound(t *testing.T) {
	for _, tc := range []struct {
		name     string
		unscaled int64
		from, to int32
		mode     Rounding
		want     int64
	}{
		{"123.45 to 1 place, half up", 12345, 2, 1, HalfUp, 1235},     // 123.5
		{"123.45 to 1 place, half even", 12345, 2, 1, HalfEven, 1234}, // 123.4, 4 is even
		{"123.35 to 1 place, half even", 12335, 2, 1, HalfEven, 1234}, // 123.4, rounds to even
		{"a tie away from zero", 25, 1, 0, HalfUp, 3},                 // 2.5 -> 3
		{"a tie to the even neighbour", 25, 1, 0, HalfEven, 2},        // 2.5 -> 2
		{"the next tie up", 35, 1, 0, HalfEven, 4},                    // 3.5 -> 4
		{"negative ties go away from zero", -25, 1, 0, HalfUp, -3},
		{"negative ties go to even", -25, 1, 0, HalfEven, -2},
		{"below the half stays", 24, 1, 0, HalfUp, 2},
		{"above the half moves", 26, 1, 0, HalfUp, 3},
		{"widening is exact", 15, 1, 3, HalfUp, 1500},
		{"same scale is identity", 12345, 2, 2, HalfUp, 12345},
		// Past the float53 boundary, where a float round would be wrong.
		{"a long value keeps every digit", 9007199254740993, 2, 2, HalfUp, 9007199254740993},
		{"and rounds exactly", 9007199254740993, 2, 1, HalfUp, 900719925474099},
	} {
		got, err := Round(tc.unscaled, tc.from, tc.to, tc.mode)
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s: Round(%d, %d->%d) = %d, want %d",
				tc.name, tc.unscaled, tc.from, tc.to, got, tc.want)
		}
	}
}

// The property the ties exist for: half-even must not drift.
//
// Rounding a long column of exact halves half-up moves every one of them away
// from zero, and the total gains half a unit per row. Half-even sends the same
// column to its even neighbours, and the errors cancel. That is the whole
// reason a money engine offers the second mode.
func TestHalfEvenDoesNotDrift(t *testing.T) {
	var up, even int64
	for i := int64(0); i < 1000; i++ {
		// i + 0.5, at scale 1, rounded to whole units.
		v := i*10 + 5
		u, _ := Round(v, 1, 0, HalfUp)
		e, _ := Round(v, 1, 0, HalfEven)
		up += u
		even += e
	}
	// The exact total of the halves is 500*1000 - ... computed directly:
	var exactTwice int64 // twice the true sum, to stay in integers
	for i := int64(0); i < 1000; i++ {
		exactTwice += i*2 + 1
	}
	trueSum := exactTwice / 2
	if diff := up - trueSum; diff != 500 {
		t.Errorf("half-up over 1000 ties drifted by %d, want the full 500", diff)
	}
	if diff := even - trueSum; diff != 0 {
		t.Errorf("half-even over 1000 ties drifted by %d, want none", diff)
	}
}
