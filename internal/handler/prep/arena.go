package prep

type arena struct {
	i64 slabs[int64]
	i32 slabs[int32]
	f64 slabs[float64]
	str slabs[string]
}

const slabSize = 4096

type slabs[T any] struct {
	all  [][]T
	cur  int
	used int
}

func (s *slabs[T]) reset() { s.cur, s.used = 0, 0 }

func (s *slabs[T]) alloc(n int) []T {
	if len(s.all) == 0 {
		s.all = append(s.all, make([]T, max(slabSize, n)))
	}
	if s.used+n > len(s.all[s.cur]) {
		s.cur++
		s.used = 0
		if s.cur == len(s.all) {
			s.all = append(s.all, make([]T, max(slabSize, n)))
		} else if len(s.all[s.cur]) < n {
			s.all[s.cur] = make([]T, n)
		}
	}
	out := s.all[s.cur][s.used : s.used+n : s.used+n]
	s.used += n
	return out
}

func (s *slabs[T]) one(v T) *T {
	out := s.alloc(1)
	out[0] = v
	return &out[0]
}

func (s *slabs[T]) copyOf(values []T) []T {
	if len(values) == 0 {
		return []T{}
	}
	out := s.alloc(len(values))
	copy(out, values)
	return out
}

func (a *arena) reset() {
	a.i64.reset()
	a.i32.reset()
	a.f64.reset()
	a.str.reset()
}

func (a *arena) copyI64(v *int64) *int64 {
	if v == nil {
		return nil
	}
	return a.i64.one(*v)
}
