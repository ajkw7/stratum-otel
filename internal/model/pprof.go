package model

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"

	"google.golang.org/protobuf/encoding/protowire"
)

// TruncatedFrame stands in a stack for the frames that were left out of its middle.
const TruncatedFrame = "[truncated]"

// ErrProfileTooLarge reports a profile that takes more memory than one may.
var ErrProfileTooLarge = errors.New("profile is too large")

const (
	maxStringTableEntries     = 262144
	maxLocations              = 262144
	maxFunctions              = 262144
	maxMappings               = 65536
	maxSamples                = 262144
	maxSampleTypes            = 64
	maxStackDepth             = 128 // frames kept of a stack, including TruncatedFrame
	maxLocationsPerSample     = 65536
	maxLabelsPerSample        = 64
	maxLinesPerLocation       = 1024
	maxWireFields             = 1048576
	maxFoldedLines            = 262144
	maxPprofDecompressedBytes = 32 << 20
	maxFrameNameBytes         = 1024
	maxTableStringBytes       = 4096 // of label values, file paths and the like

	// maxDecodedBytes bounds the memory a profile takes while it is decoded. Its rows are part of
	// that and count with everything they name, as each is written to disk with its own copy.
	maxDecodedBytes = 192 << 20
	// rowOverhead is what decoding takes for each row besides the row itself.
	rowOverhead = 256
	// budgetStep is how much memory is reserved ahead, so that not every string asks for more.
	budgetStep = 64 << 10
)

// PprofDecodeOptions configures defaults and overrides when decoding a pprof or folded-stack payload.
type PprofDecodeOptions struct {
	ServiceName string
	ProfileType string
	Unit        string
	TraceID     string
	SpanID      string
	NodeID      string
	Now         time.Time
	// MaxBytes bounds the memory the profile takes while it is decoded; zero stands for the default.
	MaxBytes int64
	// Reserve, unless it is nil, is told in advance how much memory the decoding takes in total. An
	// error from it ends the decoding and is returned.
	Reserve func(total int64) error
}

// decodeBudget counts the memory that decoding a profile takes. A small payload can name the same
// long strings many times over, so its size says little about that.
type decodeBudget struct {
	limit, used, reserved int64
	reserve               func(int64) error
}

func newDecodeBudget(opts PprofDecodeOptions) *decodeBudget {
	limit := opts.MaxBytes
	if limit <= 0 {
		limit = maxDecodedBytes
	}
	return &decodeBudget{limit: limit, reserve: opts.Reserve}
}

// charge must be called before the memory is allocated.
func (b *decodeBudget) charge(bytes int64) error {
	b.used += bytes
	if b.used > b.limit {
		return fmt.Errorf("%w: it takes more than %d MiB when decoded", ErrProfileTooLarge, b.limit>>20)
	}
	if b.reserve != nil && b.used > b.reserved {
		b.reserved = b.used + budgetStep
		return b.reserve(b.reserved)
	}
	return nil
}

// budgetReader charges what is read from r.
type budgetReader struct {
	r      io.Reader
	budget *decodeBudget
}

func (r budgetReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if cerr := r.budget.charge(int64(n)); cerr != nil {
		return n, cerr
	}
	return n, err
}

// PprofValueType represents perftools.profiles.ValueType.
type PprofValueType struct {
	Type int64
	Unit int64
}

// PprofLabel represents perftools.profiles.Label.
type PprofLabel struct {
	Key     int64
	Str     int64
	Num     int64
	NumUnit int64
}

// PprofSample represents perftools.profiles.Sample.
type PprofSample struct {
	LocationIDs []uint64
	Values      []int64
	Labels      []PprofLabel
}

// PprofMapping represents perftools.profiles.Mapping.
type PprofMapping struct {
	ID       uint64
	Filename int64
}

// PprofLine represents perftools.profiles.Line.
type PprofLine struct {
	FunctionID uint64
	Line       int64
}

// PprofLocation represents perftools.profiles.Location.
type PprofLocation struct {
	ID        uint64
	MappingID uint64
	Address   uint64
	Lines     []PprofLine
}

// PprofFunction represents perftools.profiles.Function.
type PprofFunction struct {
	ID         uint64
	Name       int64
	SystemName int64
	Filename   int64
}

// PprofProfile is a minimal representation of perftools.profiles.Profile for wire encoding/decoding.
type PprofProfile struct {
	SampleTypes       []PprofValueType
	Samples           []PprofSample
	Mappings          []PprofMapping
	Locations         []PprofLocation
	Functions         []PprofFunction
	StringTable       []string
	TimeNanos         int64
	DurationNanos     int64
	PeriodType        PprofValueType
	Period            int64
	DefaultSampleType int64
}

// DecodePprof decodes a raw or gzip-compressed perftools.profiles.Profile binary payload
// into aggregated canonical ProfileSample rows.
func DecodePprof(data []byte, opts PprofDecodeOptions) ([]ProfileSample, error) {
	if len(data) == 0 {
		return nil, errors.New("empty pprof payload")
	}
	budget := newDecodeBudget(opts)
	raw, err := maybeGunzipPprof(data, budget)
	if err != nil {
		return nil, err
	}
	prof, err := unmarshalPprofWire(raw, budget)
	if err != nil {
		return nil, err
	}
	return convertPprofToSamples(prof, opts, budget)
}

func maybeGunzipPprof(data []byte, budget *decodeBudget) ([]byte, error) {
	if len(data) < 2 || data[0] != 0x1f || data[1] != 0x8b {
		if len(data) > maxPprofDecompressedBytes {
			return nil, fmt.Errorf("%w: payload exceeds %d bytes", ErrProfileTooLarge, maxPprofDecompressedBytes)
		}
		return data, nil
	}
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("open gzip pprof: %w", err)
	}
	defer gz.Close()

	limited := io.LimitReader(budgetReader{r: gz, budget: budget}, maxPprofDecompressedBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("decompress gzip pprof: %w", err)
	}
	if len(raw) > maxPprofDecompressedBytes {
		return nil, fmt.Errorf("%w: decompressed payload exceeds %d bytes", ErrProfileTooLarge, maxPprofDecompressedBytes)
	}
	return raw, nil
}

func unmarshalPprofWire(b []byte, budget *decodeBudget) (*PprofProfile, error) {
	p := &PprofProfile{}
	for step := 0; len(b) > 0; step++ {
		if step >= maxWireFields {
			return nil, errors.New("pprof exceeds maximum wire field count")
		}
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		b = b[n:]
		consumed, err := consumeProfileField(p, num, typ, b, budget)
		if err != nil {
			return nil, err
		}
		b = b[consumed:]
	}
	return p, nil
}

// parsedBytes is the memory of a parsed message with the given numbers of 8-byte words behind it.
// It counts twice for the room that growing slices leave, and for the maps built from them.
func parsedBytes[T any](msg T, words int) int64 {
	return 2 * (int64(unsafe.Sizeof(msg)) + 8*int64(words))
}

func consumeProfileField(p *PprofProfile, num protowire.Number, typ protowire.Type, b []byte, budget *decodeBudget) (int, error) {
	switch num {
	case 1: // sample_type
		return consumeSubMsg(typ, b, len(p.SampleTypes), maxSampleTypes, "sample_type", func(sub []byte) error {
			vt, err := unmarshalValueType(sub)
			if err != nil {
				return err
			}
			p.SampleTypes = append(p.SampleTypes, vt)
			return nil
		})
	case 2: // sample
		return consumeSubMsg(typ, b, len(p.Samples), maxSamples, "sample", func(sub []byte) error {
			s, err := unmarshalSample(sub)
			if err != nil {
				return err
			}
			p.Samples = append(p.Samples, s)
			return budget.charge(parsedBytes(s, len(s.LocationIDs)+len(s.Values)+4*len(s.Labels)))
		})
	case 3: // mapping
		return consumeSubMsg(typ, b, len(p.Mappings), maxMappings, "mapping", func(sub []byte) error {
			m, err := unmarshalMapping(sub)
			if err != nil {
				return err
			}
			p.Mappings = append(p.Mappings, m)
			return budget.charge(2 * parsedBytes(m, 0))
		})
	case 4: // location
		return consumeSubMsg(typ, b, len(p.Locations), maxLocations, "location", func(sub []byte) error {
			loc, err := unmarshalLocation(sub)
			if err != nil {
				return err
			}
			p.Locations = append(p.Locations, loc)
			return budget.charge(2 * parsedBytes(loc, 2*len(loc.Lines)))
		})
	case 5: // function
		return consumeSubMsg(typ, b, len(p.Functions), maxFunctions, "function", func(sub []byte) error {
			fn, err := unmarshalFunction(sub)
			if err != nil {
				return err
			}
			p.Functions = append(p.Functions, fn)
			return budget.charge(2 * parsedBytes(fn, 0))
		})
	case 6: // string_table
		if typ != protowire.BytesType {
			return 0, fmt.Errorf("pprof string_table: unexpected wire type %d", typ)
		}
		if len(p.StringTable) >= maxStringTableEntries {
			return 0, errors.New("pprof string_table exceeds limit")
		}
		raw, n := protowire.ConsumeBytes(b)
		if n < 0 {
			return 0, protowire.ParseError(n)
		}
		s := clipText(raw, maxTableStringBytes)
		p.StringTable = append(p.StringTable, s)
		return n, budget.charge(parsedBytes(s, 0) + int64(len(s)))
	case 9, 10, 12, 14: // time_nanos, duration_nanos, period, default_sample_type
		return consumeProfileScalar(p, num, typ, b)
	case 11: // period_type
		return consumeSubMsg(typ, b, 0, 1, "period_type", func(sub []byte) error {
			vt, err := unmarshalValueType(sub)
			if err != nil {
				return err
			}
			p.PeriodType = vt
			return nil
		})
	default:
		n := protowire.ConsumeFieldValue(num, typ, b)
		if n < 0 {
			return 0, protowire.ParseError(n)
		}
		return n, nil
	}
}

func consumeProfileScalar(p *PprofProfile, num protowire.Number, typ protowire.Type, b []byte) (int, error) {
	if typ != protowire.VarintType {
		return 0, fmt.Errorf("pprof field %d: unexpected wire type %d", num, typ)
	}
	v, n := protowire.ConsumeVarint(b)
	if n < 0 {
		return 0, protowire.ParseError(n)
	}
	switch num {
	case 9:
		p.TimeNanos = int64(v)
	case 10:
		p.DurationNanos = int64(v)
	case 12:
		p.Period = int64(v)
	case 14:
		p.DefaultSampleType = int64(v)
	}
	return n, nil
}

func consumeSubMsg(typ protowire.Type, b []byte, current, limit int, name string, fn func([]byte) error) (int, error) {
	if typ != protowire.BytesType {
		return 0, fmt.Errorf("pprof %s: unexpected wire type %d", name, typ)
	}
	if current >= limit {
		return 0, fmt.Errorf("pprof %s exceeds limit %d", name, limit)
	}
	sub, n := protowire.ConsumeBytes(b)
	if n < 0 {
		return 0, protowire.ParseError(n)
	}
	if err := fn(sub); err != nil {
		return 0, err
	}
	return n, nil
}

func unmarshalValueType(b []byte) (PprofValueType, error) {
	var vt PprofValueType
	for step := 0; len(b) > 0; step++ {
		if step >= 32 {
			return vt, errors.New("value_type exceeds field limit")
		}
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return vt, protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case (num == 1 || num == 2) && typ == protowire.VarintType:
			v, vn := protowire.ConsumeVarint(b)
			if vn < 0 {
				return vt, protowire.ParseError(vn)
			}
			if num == 1 {
				vt.Type = int64(v)
			} else {
				vt.Unit = int64(v)
			}
			b = b[vn:]
		default:
			fn := protowire.ConsumeFieldValue(num, typ, b)
			if fn < 0 {
				return vt, protowire.ParseError(fn)
			}
			b = b[fn:]
		}
	}
	return vt, nil
}

func unmarshalSample(b []byte) (PprofSample, error) {
	var s PprofSample
	for step := 0; len(b) > 0; step++ {
		if step >= maxLocationsPerSample+maxSampleTypes+maxLabelsPerSample+64 {
			return s, errors.New("sample exceeds field limit")
		}
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return s, protowire.ParseError(n)
		}
		b = b[n:]
		consumed, err := consumeSampleField(&s, num, typ, b)
		if err != nil {
			return s, err
		}
		b = b[consumed:]
	}
	return s, nil
}

func consumeSampleField(s *PprofSample, num protowire.Number, typ protowire.Type, b []byte) (int, error) {
	switch num {
	case 1: // location_id (packed or unpacked)
		return consumeUint64Repeated(&s.LocationIDs, typ, b, maxLocationsPerSample)
	case 2: // value (packed or unpacked)
		return consumeInt64Repeated(&s.Values, typ, b, maxSampleTypes)
	case 3: // label
		return consumeSubMsg(typ, b, len(s.Labels), maxLabelsPerSample, "label", func(sub []byte) error {
			lbl, err := unmarshalLabel(sub)
			if err != nil {
				return err
			}
			s.Labels = append(s.Labels, lbl)
			return nil
		})
	default:
		n := protowire.ConsumeFieldValue(num, typ, b)
		if n < 0 {
			return 0, protowire.ParseError(n)
		}
		return n, nil
	}
}

func consumeUint64Repeated(dst *[]uint64, typ protowire.Type, b []byte, limit int) (int, error) {
	if typ == protowire.VarintType {
		v, n := protowire.ConsumeVarint(b)
		if n < 0 {
			return 0, protowire.ParseError(n)
		}
		if len(*dst) >= limit {
			return 0, errors.New("sample location_id count exceeds limit")
		}
		*dst = append(*dst, v)
		return n, nil
	}
	if typ != protowire.BytesType {
		return 0, fmt.Errorf("expected varint or packed bytes, got wire type %d", typ)
	}
	sub, n := protowire.ConsumeBytes(b)
	if n < 0 {
		return 0, protowire.ParseError(n)
	}
	for len(sub) > 0 {
		if len(*dst) >= limit {
			return 0, errors.New("sample location_id count exceeds limit")
		}
		v, vn := protowire.ConsumeVarint(sub)
		if vn < 0 {
			return 0, protowire.ParseError(vn)
		}
		*dst = append(*dst, v)
		sub = sub[vn:]
	}
	return n, nil
}

func consumeInt64Repeated(dst *[]int64, typ protowire.Type, b []byte, limit int) (int, error) {
	if typ == protowire.VarintType {
		v, n := protowire.ConsumeVarint(b)
		if n < 0 {
			return 0, protowire.ParseError(n)
		}
		if len(*dst) >= limit {
			return 0, errors.New("sample value count exceeds limit")
		}
		*dst = append(*dst, int64(v))
		return n, nil
	}
	if typ != protowire.BytesType {
		return 0, fmt.Errorf("expected varint or packed bytes, got wire type %d", typ)
	}
	sub, n := protowire.ConsumeBytes(b)
	if n < 0 {
		return 0, protowire.ParseError(n)
	}
	for len(sub) > 0 {
		if len(*dst) >= limit {
			return 0, errors.New("packed sample value count exceeds limit")
		}
		v, vn := protowire.ConsumeVarint(sub)
		if vn < 0 {
			return 0, protowire.ParseError(vn)
		}
		*dst = append(*dst, int64(v))
		sub = sub[vn:]
	}
	return n, nil
}

func unmarshalLabel(b []byte) (PprofLabel, error) {
	var lbl PprofLabel
	for step := 0; len(b) > 0; step++ {
		if step >= 32 {
			return lbl, errors.New("label exceeds field limit")
		}
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return lbl, protowire.ParseError(n)
		}
		b = b[n:]
		if num >= 1 && num <= 4 && typ == protowire.VarintType {
			v, vn := protowire.ConsumeVarint(b)
			if vn < 0 {
				return lbl, protowire.ParseError(vn)
			}
			switch num {
			case 1:
				lbl.Key = int64(v)
			case 2:
				lbl.Str = int64(v)
			case 3:
				lbl.Num = int64(v)
			case 4:
				lbl.NumUnit = int64(v)
			}
			b = b[vn:]
			continue
		}
		fn := protowire.ConsumeFieldValue(num, typ, b)
		if fn < 0 {
			return lbl, protowire.ParseError(fn)
		}
		b = b[fn:]
	}
	return lbl, nil
}

func unmarshalMapping(b []byte) (PprofMapping, error) {
	var m PprofMapping
	for step := 0; len(b) > 0; step++ {
		if step >= 64 {
			return m, errors.New("mapping exceeds field limit")
		}
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return m, protowire.ParseError(n)
		}
		b = b[n:]
		if (num == 1 || num == 5) && typ == protowire.VarintType {
			v, vn := protowire.ConsumeVarint(b)
			if vn < 0 {
				return m, protowire.ParseError(vn)
			}
			if num == 1 {
				m.ID = v
			} else {
				m.Filename = int64(v)
			}
			b = b[vn:]
			continue
		}
		fn := protowire.ConsumeFieldValue(num, typ, b)
		if fn < 0 {
			return m, protowire.ParseError(fn)
		}
		b = b[fn:]
	}
	return m, nil
}

func unmarshalLocation(b []byte) (PprofLocation, error) {
	var loc PprofLocation
	for step := 0; len(b) > 0; step++ {
		if step >= maxLinesPerLocation+32 {
			return loc, errors.New("location exceeds field limit")
		}
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return loc, protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case (num == 1 || num == 2 || num == 3) && typ == protowire.VarintType:
			v, vn := protowire.ConsumeVarint(b)
			if vn < 0 {
				return loc, protowire.ParseError(vn)
			}
			switch num {
			case 1:
				loc.ID = v
			case 2:
				loc.MappingID = v
			case 3:
				loc.Address = v
			}
			b = b[vn:]
		case num == 4 && typ == protowire.BytesType:
			sub, vn := protowire.ConsumeBytes(b)
			if vn < 0 {
				return loc, protowire.ParseError(vn)
			}
			if len(loc.Lines) >= maxLinesPerLocation {
				return loc, errors.New("location line count exceeds limit")
			}
			ln, err := unmarshalLine(sub)
			if err != nil {
				return loc, err
			}
			loc.Lines = append(loc.Lines, ln)
			b = b[vn:]
		default:
			fn := protowire.ConsumeFieldValue(num, typ, b)
			if fn < 0 {
				return loc, protowire.ParseError(fn)
			}
			b = b[fn:]
		}
	}
	return loc, nil
}

func unmarshalLine(b []byte) (PprofLine, error) {
	var ln PprofLine
	for step := 0; len(b) > 0; step++ {
		if step >= 16 {
			return ln, errors.New("line exceeds field limit")
		}
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return ln, protowire.ParseError(n)
		}
		b = b[n:]
		if (num == 1 || num == 2) && typ == protowire.VarintType {
			v, vn := protowire.ConsumeVarint(b)
			if vn < 0 {
				return ln, protowire.ParseError(vn)
			}
			if num == 1 {
				ln.FunctionID = v
			} else {
				ln.Line = int64(v)
			}
			b = b[vn:]
			continue
		}
		fn := protowire.ConsumeFieldValue(num, typ, b)
		if fn < 0 {
			return ln, protowire.ParseError(fn)
		}
		b = b[fn:]
	}
	return ln, nil
}

func unmarshalFunction(b []byte) (PprofFunction, error) {
	var fn PprofFunction
	for step := 0; len(b) > 0; step++ {
		if step >= 32 {
			return fn, errors.New("function exceeds field limit")
		}
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return fn, protowire.ParseError(n)
		}
		b = b[n:]
		if num >= 1 && num <= 4 && typ == protowire.VarintType {
			v, vn := protowire.ConsumeVarint(b)
			if vn < 0 {
				return fn, protowire.ParseError(vn)
			}
			switch num {
			case 1:
				fn.ID = v
			case 2:
				fn.Name = int64(v)
			case 3:
				fn.SystemName = int64(v)
			case 4:
				fn.Filename = int64(v)
			}
			b = b[vn:]
			continue
		}
		cn := protowire.ConsumeFieldValue(num, typ, b)
		if cn < 0 {
			return fn, protowire.ParseError(cn)
		}
		b = b[cn:]
	}
	return fn, nil
}

type sampleTypeSpec struct {
	name       string
	unit       string
	countIndex int
}

// sampleAggKey says which samples are added up. Stacks and label sets are compared by identity: there
// is only one of each content.
type sampleAggKey struct {
	spec   int // the first with its name and unit
	stack  *pprofStack
	labels *pprofLabelSet
}

type pprofStack struct {
	text    string
	charged bool // the memory of text is in the budget, but not yet in that of a row
}

type pprofLabelSet struct {
	service, traceID, spanID string
	labels                   map[string]string
}

// pprofConverter turns the samples of a profile into rows. It builds every distinct stack and label
// set once, however many samples have it.
type pprofConverter struct {
	table    []string
	opts     PprofDecodeOptions
	budget   *decodeBudget
	locs     map[uint64]PprofLocation
	fns      map[uint64]PprofFunction
	mapFiles map[uint64]string

	key           []byte // reused
	stacksByIDs   map[string]*pprofStack
	stacksByText  map[string]*pprofStack
	labelsByRaw   map[string]*pprofLabelSet
	labelsByValue map[string]*pprofLabelSet
}

func convertPprofToSamples(p *PprofProfile, opts PprofDecodeOptions, budget *decodeBudget) ([]ProfileSample, error) {
	if len(p.Samples) == 0 {
		return nil, nil
	}
	tsNs := p.TimeNanos
	if tsNs <= 0 {
		if !opts.Now.IsZero() {
			tsNs = opts.Now.UnixNano()
		} else {
			tsNs = time.Now().UnixNano()
		}
	}

	c := &pprofConverter{
		table: p.StringTable, opts: opts, budget: budget,
		locs:         make(map[uint64]PprofLocation, len(p.Locations)),
		fns:          make(map[uint64]PprofFunction, len(p.Functions)),
		mapFiles:     make(map[uint64]string, len(p.Mappings)),
		stacksByIDs:  make(map[string]*pprofStack),
		stacksByText: make(map[string]*pprofStack),
		labelsByRaw:  make(map[string]*pprofLabelSet), labelsByValue: make(map[string]*pprofLabelSet),
	}
	for _, loc := range p.Locations {
		c.locs[loc.ID] = loc
	}
	for _, fn := range p.Functions {
		c.fns[fn.ID] = fn
	}
	for _, m := range p.Mappings {
		c.mapFiles[m.ID] = stringAt(p.StringTable, m.Filename)
	}

	specs := resolveSampleTypeSpecs(p, opts)
	firstSpec := make([]int, len(specs))
	for i, spec := range specs {
		firstSpec[i] = slices.IndexFunc(specs, func(s sampleTypeSpec) bool { return s.name == spec.name && s.unit == spec.unit })
	}
	rows := make(map[sampleAggKey]int)
	var out []ProfileSample

	for _, sample := range p.Samples {
		var stack *pprofStack
		var labels *pprofLabelSet
		for idx, spec := range specs {
			if idx >= len(sample.Values) {
				break
			}
			val := sample.Values[idx]
			if val <= 0 {
				continue
			}
			cnt := int64(1)
			if spec.countIndex >= 0 && spec.countIndex < len(sample.Values) && sample.Values[spec.countIndex] > 0 {
				cnt = sample.Values[spec.countIndex]
			}
			if stack == nil {
				var err error
				if stack, err = c.stack(sample.LocationIDs); err != nil {
					return nil, err
				}
				if labels, err = c.labelSet(sample.Labels); err != nil {
					return nil, err
				}
			}
			key := sampleAggKey{spec: firstSpec[idx], stack: stack, labels: labels}
			if i, ok := rows[key]; ok {
				out[i].Value += val
				out[i].Count += cnt
				continue
			}
			row := ProfileSample{
				TimestampUnixNano: tsNs,
				DurationNs:        p.DurationNanos,
				ServiceName:       labels.service,
				ProfileType:       spec.name,
				Unit:              spec.unit,
				Stack:             stack.text,
				Value:             val,
				Count:             cnt,
				TraceID:           labels.traceID,
				SpanID:            labels.spanID,
				Labels:            labels.labels,
				NodeID:            opts.NodeID,
			}
			cost := row.ApproxBytes() + rowOverhead
			if stack.charged {
				cost -= int64(len(stack.text))
				stack.charged = false
			}
			if err := budget.charge(cost); err != nil {
				return nil, err
			}
			rows[key] = len(out)
			out = append(out, row)
		}
	}
	return out, nil
}

func resolveSampleTypeSpecs(p *PprofProfile, opts PprofDecodeOptions) []sampleTypeSpec {
	if len(p.SampleTypes) == 0 {
		pt := strings.TrimSpace(opts.ProfileType)
		if pt == "" {
			pt = "samples"
		}
		unit := strings.TrimSpace(opts.Unit)
		if unit == "" {
			unit = "count"
		}
		return []sampleTypeSpec{{name: pt, unit: unit, countIndex: -1}}
	}

	specs := make([]sampleTypeSpec, len(p.SampleTypes))
	for i, vt := range p.SampleTypes {
		name := strings.TrimSpace(stringAt(p.StringTable, vt.Type))
		unit := strings.TrimSpace(stringAt(p.StringTable, vt.Unit))
		if name == "" {
			name = "samples"
		}
		if unit == "" {
			unit = "count"
		}
		specs[i] = sampleTypeSpec{name: name, unit: unit, countIndex: -1}
	}

	if len(specs) == 1 {
		if pt := strings.TrimSpace(opts.ProfileType); pt != "" {
			specs[0].name = pt
		}
		if u := strings.TrimSpace(opts.Unit); u != "" {
			specs[0].unit = u
		}
	}

	for i := range specs {
		specs[i].countIndex = findSiblingCountIndex(specs, i)
	}
	return specs
}

func findSiblingCountIndex(specs []sampleTypeSpec, idx int) int {
	if strings.EqualFold(specs[idx].unit, "count") {
		return idx
	}
	prefix, _, hasSep := strings.Cut(specs[idx].name, "_")
	fallback := -1
	for j, s := range specs {
		if j == idx || !strings.EqualFold(s.unit, "count") {
			continue
		}
		if hasSep && strings.HasPrefix(s.name, prefix+"_") {
			return j
		}
		if fallback < 0 {
			fallback = j
		}
	}
	return fallback
}

// stackCut says which frames to keep of a stack with too many: the first head ones and those from
// tail on, with TruncatedFrame between them. The leaf is always kept, because it is what the value
// of the stack belongs to.
func stackCut(frames, limit int) (head, tail int) {
	if frames <= limit {
		return frames, frames
	}
	head = max(limit-1, 0) / 2
	return head, frames - max(limit-1-head, 1)
}

// TruncateStack replaces frames in the middle of a root-to-leaf stack with TruncatedFrame if there are
// more than limit, which must be at least 2.
func TruncateStack(frames []string, limit int) []string {
	head, tail := stackCut(len(frames), limit)
	if head == tail {
		return frames
	}
	return slices.Concat(frames[:head], []string{TruncatedFrame}, frames[tail:])
}

// stack returns the root-to-leaf stack of locIDs, which start with the leaf.
func (c *pprofConverter) stack(locIDs []uint64) (*pprofStack, error) {
	c.key = c.key[:0]
	for _, id := range locIDs {
		c.key = binary.LittleEndian.AppendUint64(c.key, id)
	}
	if st, ok := c.stacksByIDs[string(c.key)]; ok {
		return st, nil
	}

	total := 0
	for _, id := range locIDs {
		total += max(len(c.locs[id].Lines), 1)
	}
	head, tail := stackCut(total, maxStackDepth)
	frames := make([]string, 0, maxStackDepth)
	size, pos := 0, 0
	for i := len(locIDs) - 1; i >= 0; i-- {
		loc, ok := c.locs[locIDs[i]]
		n := max(len(loc.Lines), 1)
		if pos > head && pos+n <= tail { // nothing to keep in here
			pos += n
			continue
		}
		for j := n - 1; j >= 0; j-- {
			if pos == head && head < tail {
				frames = append(frames, TruncatedFrame)
			}
			if pos < head || pos >= tail {
				var frame string
				switch {
				case !ok:
					frame = fmt.Sprintf("loc#%d", locIDs[i])
				case len(loc.Lines) == 0:
					frame = formatAddressFrame(loc, c.mapFiles)
				default:
					frame = formatFunctionFrame(loc.Lines[j].FunctionID, c.fns, c.table)
				}
				frames = append(frames, frame)
				size += len(frame) + 1
			}
			pos++
		}
	}
	if len(frames) == 0 {
		frames = append(frames, "unknown")
	}

	if err := c.budget.charge(int64(size + len(c.key) + rowOverhead)); err != nil {
		return nil, err
	}
	text := strings.Join(frames, ";")
	st, ok := c.stacksByText[text]
	if !ok {
		st = &pprofStack{text: text, charged: true}
		c.stacksByText[text] = st
	}
	c.stacksByIDs[string(c.key)] = st
	return st, nil
}

// labelSet returns what the labels of a sample say.
func (c *pprofConverter) labelSet(raw []PprofLabel) (*pprofLabelSet, error) {
	c.key = c.key[:0]
	for _, lbl := range raw {
		for _, v := range []int64{lbl.Key, lbl.Str, lbl.Num, lbl.NumUnit} {
			c.key = binary.LittleEndian.AppendUint64(c.key, uint64(v))
		}
	}
	if set, ok := c.labelsByRaw[string(c.key)]; ok {
		return set, nil
	}
	set := &pprofLabelSet{}
	set.service, set.traceID, set.spanID, set.labels = extractSampleLabels(raw, c.table, c.opts)
	if err := c.budget.charge(int64(2*attrBytes(set.labels) + len(c.key) + rowOverhead)); err != nil {
		return nil, err
	}
	value := strings.Join([]string{set.service, set.traceID, set.spanID, canonicalLabelsKey(set.labels)}, "\x1e")
	if same, ok := c.labelsByValue[value]; ok {
		set = same
	} else {
		c.labelsByValue[value] = set
	}
	c.labelsByRaw[string(c.key)] = set
	return set, nil
}

func formatFunctionFrame(fnID uint64, fnMap map[uint64]PprofFunction, table []string) string {
	fn, ok := fnMap[fnID]
	if !ok {
		return fmt.Sprintf("func#%d", fnID)
	}
	name := strings.TrimSpace(stringAt(table, fn.Name))
	if name == "" {
		name = strings.TrimSpace(stringAt(table, fn.SystemName))
	}
	if name == "" {
		return fmt.Sprintf("func#%d", fnID)
	}
	return sanitizeFrameName(name)
}

func formatAddressFrame(loc PprofLocation, mapFiles map[uint64]string) string {
	addr := fmt.Sprintf("0x%x", loc.Address)
	if fname := strings.TrimSpace(mapFiles[loc.MappingID]); fname != "" {
		return sanitizeFrameName(pathBase(fname)) + ":" + addr
	}
	return addr
}

func extractSampleLabels(
	raw []PprofLabel,
	table []string,
	opts PprofDecodeOptions,
) (service, traceID, spanID string, labels map[string]string) {
	service = strings.TrimSpace(opts.ServiceName)
	traceID = strings.TrimSpace(opts.TraceID)
	spanID = strings.TrimSpace(opts.SpanID)

	for _, lbl := range raw {
		key := strings.TrimSpace(stringAt(table, lbl.Key))
		if key == "" {
			continue
		}
		val := strings.TrimSpace(stringAt(table, lbl.Str))
		if val == "" && (lbl.Num != 0 || lbl.NumUnit != 0) {
			val = strconv.FormatInt(lbl.Num, 10)
			if unit := strings.TrimSpace(stringAt(table, lbl.NumUnit)); unit != "" {
				val += unit
			}
		}
		if labels == nil {
			labels = make(map[string]string, len(raw))
		}
		labels[key] = val

		switch key {
		case "service.name", "service":
			if service == "" && val != "" {
				service = val
			}
		case "trace_id", "otel.trace_id":
			if traceID == "" && val != "" {
				traceID = val
			}
		case "span_id", "otel.span_id":
			if spanID == "" && val != "" {
				spanID = val
			}
		}
	}
	if service == "" {
		service = "unknown-service"
	}
	return service, traceID, spanID, labels
}

// DecodeFoldedStacks parses text/plain folded stacks ("frame1;frame2;frame3 123\n")
// into aggregated ProfileSample rows.
func DecodeFoldedStacks(data []byte, opts PprofDecodeOptions) ([]ProfileSample, error) {
	if len(data) == 0 {
		return nil, errors.New("empty folded stack payload")
	}
	if len(data) > maxPprofDecompressedBytes {
		return nil, fmt.Errorf("%w: payload exceeds %d bytes", ErrProfileTooLarge, maxPprofDecompressedBytes)
	}
	tsNs := time.Now().UnixNano()
	if !opts.Now.IsZero() {
		tsNs = opts.Now.UnixNano()
	}
	svc := strings.TrimSpace(opts.ServiceName)
	if svc == "" {
		svc = "unknown-service"
	}
	pt := strings.TrimSpace(opts.ProfileType)
	if pt == "" {
		pt = "cpu"
	}
	unit := strings.TrimSpace(opts.Unit)
	if unit == "" {
		unit = "count"
	}
	traceID := strings.TrimSpace(opts.TraceID)
	spanID := strings.TrimSpace(opts.SpanID)

	budget := newDecodeBudget(opts)
	rows := make(map[string]int)
	var out []ProfileSample
	i := -1
	for rawLine := range bytes.SplitSeq(data, []byte("\n")) {
		if i++; i >= maxFoldedLines {
			return nil, fmt.Errorf("%w: folded stacks exceed %d lines", ErrProfileTooLarge, maxFoldedLines)
		}
		rawLine = bytes.TrimSpace(rawLine)
		if len(rawLine) == 0 || rawLine[0] == '#' {
			continue
		}
		line := string(rawLine)
		sep := strings.LastIndexAny(line, " \t")
		if sep <= 0 || sep >= len(line)-1 {
			return nil, fmt.Errorf("folded stack line %d: expected '<stack> <value>'", i+1)
		}
		val, err := strconv.ParseInt(strings.TrimSpace(line[sep+1:]), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("folded stack line %d: invalid value: %w", i+1, err)
		}
		if val <= 0 {
			continue
		}
		stack := normalizeFoldedStack(line[:sep])
		if stack == "" {
			continue
		}
		if i, ok := rows[stack]; ok {
			out[i].Value += val
			out[i].Count++
			continue
		}
		row := ProfileSample{
			TimestampUnixNano: tsNs,
			ServiceName:       svc,
			ProfileType:       pt,
			Unit:              unit,
			Stack:             stack,
			Value:             val,
			Count:             1,
			TraceID:           traceID,
			SpanID:            spanID,
			NodeID:            opts.NodeID,
		}
		if err := budget.charge(row.ApproxBytes() + rowOverhead); err != nil {
			return nil, err
		}
		rows[stack] = len(out)
		out = append(out, row)
	}
	return out, nil
}

func normalizeFoldedStack(raw string) string {
	total := 0
	for part := range strings.SplitSeq(raw, ";") {
		if strings.TrimSpace(part) != "" {
			total++
		}
	}
	head, tail := stackCut(total, maxStackDepth)
	frames := make([]string, 0, min(total, maxStackDepth))
	pos := 0
	for part := range strings.SplitSeq(raw, ";") {
		f := strings.TrimSpace(part)
		if f == "" {
			continue
		}
		if pos == head && head < tail {
			frames = append(frames, TruncatedFrame)
		}
		if pos < head || pos >= tail {
			frames = append(frames, sanitizeFrameName(f))
		}
		pos++
	}
	return strings.Join(frames, ";")
}

// EncodePprof serializes a PprofProfile into standard protobuf wire format, optionally gzip-compressed.
func EncodePprof(p *PprofProfile, gzipped bool) ([]byte, error) {
	if p == nil {
		return nil, errors.New("nil pprof profile")
	}
	var b []byte
	for _, vt := range p.SampleTypes {
		b = appendSubMsg(b, 1, marshalValueType(vt))
	}
	for _, s := range p.Samples {
		b = appendSubMsg(b, 2, marshalSample(s))
	}
	for _, m := range p.Mappings {
		b = appendSubMsg(b, 3, marshalMapping(m))
	}
	for _, loc := range p.Locations {
		b = appendSubMsg(b, 4, marshalLocation(loc))
	}
	for _, fn := range p.Functions {
		b = appendSubMsg(b, 5, marshalFunction(fn))
	}
	for _, s := range p.StringTable {
		b = protowire.AppendTag(b, 6, protowire.BytesType)
		b = protowire.AppendString(b, s)
	}
	if p.TimeNanos != 0 {
		b = protowire.AppendTag(b, 9, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(p.TimeNanos))
	}
	if p.DurationNanos != 0 {
		b = protowire.AppendTag(b, 10, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(p.DurationNanos))
	}
	if p.PeriodType.Type != 0 || p.PeriodType.Unit != 0 {
		b = appendSubMsg(b, 11, marshalValueType(p.PeriodType))
	}
	if p.Period != 0 {
		b = protowire.AppendTag(b, 12, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(p.Period))
	}
	if p.DefaultSampleType != 0 {
		b = protowire.AppendTag(b, 14, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(p.DefaultSampleType))
	}
	if !gzipped {
		return b, nil
	}
	var out bytes.Buffer
	gz := gzip.NewWriter(&out)
	if _, err := gz.Write(b); err != nil {
		_ = gz.Close()
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func appendSubMsg(dst []byte, num protowire.Number, sub []byte) []byte {
	dst = protowire.AppendTag(dst, num, protowire.BytesType)
	return protowire.AppendBytes(dst, sub)
}

func marshalValueType(vt PprofValueType) []byte {
	var b []byte
	if vt.Type != 0 {
		b = protowire.AppendTag(b, 1, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(vt.Type))
	}
	if vt.Unit != 0 {
		b = protowire.AppendTag(b, 2, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(vt.Unit))
	}
	return b
}

func marshalSample(s PprofSample) []byte {
	var b []byte
	if len(s.LocationIDs) > 0 {
		var packed []byte
		for _, id := range s.LocationIDs {
			packed = protowire.AppendVarint(packed, id)
		}
		b = appendSubMsg(b, 1, packed)
	}
	if len(s.Values) > 0 {
		var packed []byte
		for _, v := range s.Values {
			packed = protowire.AppendVarint(packed, uint64(v))
		}
		b = appendSubMsg(b, 2, packed)
	}
	for _, lbl := range s.Labels {
		b = appendSubMsg(b, 3, marshalLabel(lbl))
	}
	return b
}

func marshalLabel(lbl PprofLabel) []byte {
	var b []byte
	if lbl.Key != 0 {
		b = protowire.AppendTag(b, 1, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(lbl.Key))
	}
	if lbl.Str != 0 {
		b = protowire.AppendTag(b, 2, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(lbl.Str))
	}
	if lbl.Num != 0 {
		b = protowire.AppendTag(b, 3, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(lbl.Num))
	}
	if lbl.NumUnit != 0 {
		b = protowire.AppendTag(b, 4, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(lbl.NumUnit))
	}
	return b
}

func marshalMapping(m PprofMapping) []byte {
	var b []byte
	if m.ID != 0 {
		b = protowire.AppendTag(b, 1, protowire.VarintType)
		b = protowire.AppendVarint(b, m.ID)
	}
	if m.Filename != 0 {
		b = protowire.AppendTag(b, 5, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(m.Filename))
	}
	return b
}

func marshalLocation(loc PprofLocation) []byte {
	var b []byte
	if loc.ID != 0 {
		b = protowire.AppendTag(b, 1, protowire.VarintType)
		b = protowire.AppendVarint(b, loc.ID)
	}
	if loc.MappingID != 0 {
		b = protowire.AppendTag(b, 2, protowire.VarintType)
		b = protowire.AppendVarint(b, loc.MappingID)
	}
	if loc.Address != 0 {
		b = protowire.AppendTag(b, 3, protowire.VarintType)
		b = protowire.AppendVarint(b, loc.Address)
	}
	for _, ln := range loc.Lines {
		var lb []byte
		if ln.FunctionID != 0 {
			lb = protowire.AppendTag(lb, 1, protowire.VarintType)
			lb = protowire.AppendVarint(lb, ln.FunctionID)
		}
		if ln.Line != 0 {
			lb = protowire.AppendTag(lb, 2, protowire.VarintType)
			lb = protowire.AppendVarint(lb, uint64(ln.Line))
		}
		b = appendSubMsg(b, 4, lb)
	}
	return b
}

func marshalFunction(fn PprofFunction) []byte {
	var b []byte
	if fn.ID != 0 {
		b = protowire.AppendTag(b, 1, protowire.VarintType)
		b = protowire.AppendVarint(b, fn.ID)
	}
	if fn.Name != 0 {
		b = protowire.AppendTag(b, 2, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(fn.Name))
	}
	if fn.SystemName != 0 {
		b = protowire.AppendTag(b, 3, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(fn.SystemName))
	}
	if fn.Filename != 0 {
		b = protowire.AppendTag(b, 4, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(fn.Filename))
	}
	return b
}

func stringAt(table []string, idx int64) string {
	if idx < 0 || int(idx) >= len(table) {
		return ""
	}
	return table[idx]
}

func canonicalLabelsKey(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('\x1f')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
	}
	return b.String()
}

// clipText returns s, without its middle if it is longer than limit bytes. What tells long C++ names or
// paths apart is often at their end.
func clipText[T string | []byte](s T, limit int) string {
	if len(s) <= limit {
		return string(s)
	}
	const gap = "\u2026"
	tail := len(s) - limit/4
	for tail < len(s) && !utf8.RuneStart(s[tail]) {
		tail++
	}
	head := limit - limit/4 - len(gap)
	for head > 0 && !utf8.RuneStart(s[head]) {
		head--
	}
	return string(s[:head]) + gap + string(s[tail:])
}

func sanitizeFrameName(s string) string {
	s = clipText(s, maxFrameNameBytes)
	s = strings.ReplaceAll(s, ";", "_")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	return s
}

func pathBase(p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	if idx := strings.LastIndex(p, "/"); idx >= 0 {
		return p[idx+1:]
	}
	return p
}
