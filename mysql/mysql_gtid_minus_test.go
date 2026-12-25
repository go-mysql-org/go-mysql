package mysql

import (
	"maps"
	"math"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestIntervalSlice_Minus_Classic covers the interval difference semantics
// with sorted, normalized inputs, including touching ends and the largest GNO.
func TestIntervalSlice_Minus_Classic(t *testing.T) {
	cases := []struct {
		name string
		s, o IntervalSlice
		want IntervalSlice
	}{
		{"empty minuend", nil, IntervalSlice{{1, 2}}, nil},
		{"empty subtrahend", IntervalSlice{{1, 5}}, nil, IntervalSlice{{1, 5}}},
		{"remove middle", IntervalSlice{{1, 11}}, IntervalSlice{{3, 5}}, IntervalSlice{{1, 3}, {5, 11}}},
		{"remove whole", IntervalSlice{{1, 5}}, IntervalSlice{{1, 5}}, nil},
		{"no overlap before", IntervalSlice{{1, 5}}, IntervalSlice{{5, 8}}, IntervalSlice{{1, 5}}},
		{"no overlap after", IntervalSlice{{1, 5}}, IntervalSlice{{0, 1}}, IntervalSlice{{1, 5}}},
		{"touch left part", IntervalSlice{{1, 11}}, IntervalSlice{{1, 5}}, IntervalSlice{{5, 11}}},
		{"touch right part", IntervalSlice{{1, 11}}, IntervalSlice{{5, 11}}, IntervalSlice{{1, 5}}},
		{"multiple subtrahends", IntervalSlice{{1, 21}}, IntervalSlice{{3, 5}, {8, 10}, {15, 17}}, IntervalSlice{{1, 3}, {5, 8}, {10, 15}, {17, 21}}},
		{"multiple minuends", IntervalSlice{{1, 5}, {10, 20}}, IntervalSlice{{3, 15}}, IntervalSlice{{1, 3}, {15, 20}}},
		{"subtrahend covers gap", IntervalSlice{{1, 5}, {10, 20}}, IntervalSlice{{3, 18}}, IntervalSlice{{1, 3}, {18, 20}}},
		{"largest gno", IntervalSlice{{1, math.MaxInt64}}, IntervalSlice{{5, 6}}, IntervalSlice{{1, 5}, {6, math.MaxInt64}}},
		{"largest gno removed", IntervalSlice{{1, math.MaxInt64}}, IntervalSlice{{math.MaxInt64 - 1, math.MaxInt64}}, IntervalSlice{{1, math.MaxInt64 - 1}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sOrig := append(IntervalSlice(nil), tc.s...)
			oOrig := append(IntervalSlice(nil), tc.o...)
			got := tc.s.Minus(tc.o)
			require.Equal(t, tc.want, got)
			// Inputs must not be changed.
			require.Equal(t, sOrig, tc.s)
			require.Equal(t, oOrig, tc.o)
		})
	}
}

// gnosToIntervals turns a set of GNOs into a sorted normalized IntervalSlice.
// It consumes the input map.
func gnosToIntervals(gnos map[int64]bool) IntervalSlice {
	var out IntervalSlice
	for len(gnos) > 0 {
		var g int64
		for k := range gnos {
			g = k
			break
		}
		start := g
		for gnos[start-1] {
			start--
		}
		stop := g
		for gnos[stop+1] {
			stop++
		}
		out = append(out, Interval{start, stop + 1})
		for x := start; x <= stop; x++ {
			delete(gnos, x)
		}
	}
	out.Sort()
	return out.Normalize()
}

// intervalsToGnos expands intervals into a GNO set (bounded by the fuzz input).
func intervalsToGnos(s IntervalSlice, m map[int64]bool) {
	for _, iv := range s {
		for g := iv.Start; g < iv.Stop; g++ {
			m[g] = true
		}
	}
}

func FuzzIntervalSlice_Minus_Reference(f *testing.F) {
	f.Add([]byte{1, 1, 5, 1, 3, 5})
	f.Add([]byte{2, 1, 11, 2, 3, 5, 8, 10})
	f.Add([]byte{1, 1, 9, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		// Parse pairs (start, stop) into bounded intervals; values are bytes so
		// the GNO universe stays small and the reference stays fast.
		parse := func(buf []byte) IntervalSlice {
			var s IntervalSlice
			for i := 0; i+1 < len(buf); i += 2 {
				start, stop := int64(buf[i]), int64(buf[i+1])
				if stop <= start {
					continue
				}
				s = append(s, Interval{start, stop})
			}
			return s.Normalize()
		}
		s := parse(data)
		o := parse(append([]byte(nil), data[len(data)/2:]...))

		sOrig := append(IntervalSlice(nil), s...)
		oOrig := append(IntervalSlice(nil), o...)
		got := s.Minus(o)

		// Reference: GNO-by-GNO set difference.
		gs := map[int64]bool{}
		goSet := map[int64]bool{}
		intervalsToGnos(s, gs)
		intervalsToGnos(o, goSet)
		for g := range goSet {
			delete(gs, g)
		}
		want := gnosToIntervals(gs)
		require.Equal(t, want, got)

		// Inputs unchanged.
		require.Equal(t, sOrig, s)
		require.Equal(t, oOrig, o)

		// s.Minus(s[k:]) == s[:k] for a normalized s. Compare canonically so a
		// nil result and an empty slice are treated alike.
		canon := func(x IntervalSlice) IntervalSlice {
			if len(x) == 0 {
				return nil
			}
			return x
		}
		for k := 0; k <= len(s); k++ {
			require.Equal(t, canon(s[:k]), canon(s.Minus(s[k:])))
		}
	})
}

// TestMysqlGTIDSet_Minus_Classic is the v1.14.0 TestMysqlGTIDMinus suite,
// restored against the tagged representation.
func TestMysqlGTIDSet_Minus_Classic(t *testing.T) {
	const u = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	const u2 = "582a11ed-786c-11ec-accc-e0356662b76e"
	cases := []struct {
		left, right, want string
	}{
		{u + ":23", u + ":28-57", u + ":23"},
		{u + ":28-57", u + ":23", u + ":28-57"},
		{u + ":23", u + ":1-22:24-57", u + ":23"},
		{u + ":23", "abcdef12-1234-5678-9012-345678901234:1-1000", u + ":23"},
		{u + ":20-57:60-90", u + ":23", u + ":20-22:24-57:60-90"},
		{u + ":20-57:60-90", u + ":22-70", u + ":20-21:71-90"},
		{u + ":28-57", u + ":28-57", ""},
		{u + ":20-21", u + ":21", u + ":20"},
		{u2 + ":1-209692", u2 + ":1-146519", u2 + ":146520-209692"},
		{u2 + ":1-209692", u2 + ":2-146519", u2 + ":1:146520-209692"},
	}

	for _, tc := range cases {
		t.Run(tc.left+"-"+tc.right, func(t *testing.T) {
			s := mysqlGTIDfromString(t, tc.left)
			o := mysqlGTIDfromString(t, tc.right)
			require.NoError(t, s.Minus(o))
			require.Equal(t, tc.want, s.String())
		})
	}
}

func TestMysqlGTIDSet_Minus_Tagged(t *testing.T) {
	const u = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	cases := []struct {
		name        string
		left, right string
		want        string
	}{
		{"tagged example", u + ":1-10:tag_a:1-5", u + ":3-4:tag_a:2", u + ":1-2:5-10:tag_a:1:3-5"},
		{"empty left", "", u + ":1-5", ""},
		{"empty right", u + ":1-5", "", u + ":1-5"},
		{"uuid only on right", u + ":1-5", "abcdef12-1234-5678-9012-345678901234:1-5", u + ":1-5"},
		{"tag only on right", u + ":1-5", u + ":tag_a:1-5", u + ":1-5"},
		{"remove whole tag", u + ":1-5:tag_a:1-5", u + ":tag_a:1-5", u + ":1-5"},
		{"remove whole uuid", u + ":1-5:tag_a:1-5", u + ":1-5:tag_a:1-5", ""},
		{"touch ends", u + ":1-10:tag_a:2-6", u + ":1-4:tag_a:5-6", u + ":5-10:tag_a:2-4"},
		{"largest gno", u + ":1-9223372036854775806", u + ":5", u + ":1-4:6-9223372036854775806"},
		{"largest gno removed", u + ":1-9223372036854775806", u + ":9223372036854775806", u + ":1-9223372036854775805"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := mysqlGTIDfromString(t, tc.left)
			o := mysqlGTIDfromString(t, tc.right)
			want := mysqlGTIDfromString(t, tc.want)
			require.NoError(t, s.Minus(o))
			require.Equal(t, want, s)
			// Result must survive Encode/Decode.
			enc := s.Encode()
			dec, err := DecodeMysqlGTIDSet(enc)
			require.NoError(t, err)
			require.Equal(t, want, *dec)
		})
	}
}

func TestMysqlGTIDSet_Minus_SharedMemory(t *testing.T) {
	const u = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	uid := uuid.MustParse(u)

	// s.Minus(*s) leaves s (and o, the same map) empty.
	t.Run("self", func(t *testing.T) {
		s := mysqlGTIDfromString(t, u+":1-10:tag_a:1-5")
		require.NoError(t, s.Minus(s))
		require.True(t, s.IsEmpty())
		require.Equal(t, "", s.String())
	})

	// o is a shallow clone sharing tag maps and intervals. Subtracting the
	// whole set empties s, but must not mutate the shared tag maps in o.
	t.Run("shallow clone", func(t *testing.T) {
		s := mysqlGTIDfromString(t, u+":1-10:tag_a:1-5")
		o := MysqlGTIDSet(maps.Clone(s))
		oBefore := o.Clone()
		require.NoError(t, s.Minus(o))
		require.True(t, s.IsEmpty())
		require.True(t, o.Equal(oBefore))
	})

	// o holds one tag map of s directly: s minus itself on that UUID empties
	// that UUID, while o's tag map stays intact.
	t.Run("shared tag map", func(t *testing.T) {
		s := mysqlGTIDfromString(t, u+":1-10:tag_a:1-5")
		o := MysqlGTIDSet{uid: s[uid]}
		oBefore := o.Clone()
		require.NoError(t, s.Minus(o))
		require.True(t, s.IsEmpty())
		require.True(t, o.Equal(oBefore))
	})

	// o holds a sub-slice of an IntervalSlice of s; the inputs may share
	// memory but IntervalSlice.Minus must not write into them.
	t.Run("shared subslice", func(t *testing.T) {
		s := mysqlGTIDfromString(t, u+":1-2:5-6:10-11")
		intervals := s[uid][Tag{}]
		o := MysqlGTIDSet{uid: map[Tag]IntervalSlice{{}: intervals[1:]}}
		oBefore := o.Clone()
		require.NoError(t, s.Minus(o))
		require.Equal(t, u+":1-2", s.String())
		require.True(t, o.Equal(oBefore))
	})
}
