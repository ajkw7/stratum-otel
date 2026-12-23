package storage

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"slices"
	"sort"
)

// rowRange is a run of consecutive row numbers of the write-ahead log, including both ends.
type rowRange struct{ first, last uint64 }

// rowRanges is a set of row numbers as sorted ranges with gaps between them.
type rowRanges []rowRange

// newRowRanges builds the set of the given row numbers. Zero stands for a row that is not in the
// log and is left out.
func newRowRanges(rows []uint64) rowRanges {
	rows = slices.Clone(rows)
	slices.Sort(rows)
	var out rowRanges
	for _, row := range rows {
		if row != 0 {
			out = out.appendRange(rowRange{row, row})
		}
	}
	return out
}

// appendRange adds a range that does not start before the last one in r.
func (r rowRanges) appendRange(next rowRange) rowRanges {
	if n := len(r); n > 0 && next.first <= r[n-1].last+1 {
		r[n-1].last = max(r[n-1].last, next.last)
		return r
	}
	return append(r, next)
}

func mergeRanges(sets ...rowRanges) rowRanges {
	all := slices.Concat(sets...)
	sort.Slice(all, func(i, j int) bool { return all[i].first < all[j].first })
	var out rowRanges
	for _, next := range all {
		out = out.appendRange(next)
	}
	return out
}

func (r rowRanges) contains(row uint64) bool {
	i := sort.Search(len(r), func(i int) bool { return r[i].last >= row })
	return i < len(r) && r[i].first <= row
}

// encode writes each range as the distance from the one before and its length.
func (r rowRanges) encode() string {
	var buf []byte
	prev := uint64(0)
	for _, rng := range r {
		buf = binary.AppendUvarint(buf, rng.first-prev)
		buf = binary.AppendUvarint(buf, rng.last-rng.first)
		prev = rng.last
	}
	return base64.RawStdEncoding.EncodeToString(buf)
}

func decodeRowRanges(text string) (rowRanges, error) {
	buf, err := base64.RawStdEncoding.DecodeString(text)
	if err != nil {
		return nil, err
	}
	var out rowRanges
	prev := uint64(0)
	for len(buf) > 0 {
		var v [2]uint64
		for i := range v {
			n := 0
			if v[i], n = binary.Uvarint(buf); n <= 0 {
				return nil, errors.New("damaged list of row numbers")
			}
			buf = buf[n:]
		}
		next := rowRange{prev + v[0], prev + v[0] + v[1]}
		out = append(out, next)
		prev = next.last
	}
	return out, nil
}
