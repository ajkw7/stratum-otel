package storage

import "hash/fnv"

const (
	traceFilterBitsPerID = 10
	traceFilterHashes    = 7
)

// traceFilter is a Bloom filter of the trace IDs in a segment. It takes about 10 bits per trace and
// wrongly reports about 1% of the traces that are not in the segment.
type traceFilter []uint64

func newTraceFilter(ids map[string]struct{}) traceFilter {
	f := make(traceFilter, len(ids)*traceFilterBitsPerID/64+1)
	for id := range ids {
		f.eachBit(id, func(word int, bit uint64) bool {
			f[word] |= bit
			return true
		})
	}
	return f
}

func (f traceFilter) mayContain(id string) bool {
	return f.eachBit(id, func(word int, bit uint64) bool { return f[word]&bit != 0 })
}

// eachBit calls visit for the bits that stand for id until it returns false, and reports whether it
// never did.
func (f traceFilter) eachBit(id string, visit func(word int, bit uint64) bool) bool {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	a := h.Sum64()
	// A second hash derived from the first one with the finalizer of MurmurHash3.
	b := a
	b = (b ^ b>>33) * 0xff51afd7ed558ccd
	b = (b ^ b>>33) * 0xc4ceb9fe1a85ec53
	b = (b ^ b>>33) | 1
	bits := uint64(len(f)) * 64
	for i := uint64(0); i < traceFilterHashes; i++ {
		pos := (a + i*b) % bits
		if !visit(int(pos/64), 1<<(pos%64)) {
			return false
		}
	}
	return true
}
