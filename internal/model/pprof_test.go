package model

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

func TestDecodeRealRuntimePprofProfiles(t *testing.T) {
	// Ensure we have live heap allocations for the heap profile.
	junk := make([][]byte, 32)
	for i := range junk {
		junk[i] = make([]byte, 4096)
	}
	runtime.KeepAlive(junk)

	var heapBuf bytes.Buffer
	if err := pprof.WriteHeapProfile(&heapBuf); err != nil {
		t.Fatalf("WriteHeapProfile: %v", err)
	}
	heapSamples, err := DecodePprof(heapBuf.Bytes(), PprofDecodeOptions{
		ServiceName: "collector-test",
		NodeID:      "node-1",
	})
	if err != nil {
		t.Fatalf("DecodePprof(heap): %v", err)
	}
	if len(heapSamples) == 0 {
		t.Fatal("expected non-empty heap profile samples")
	}
	seenTypes := make(map[string]bool)
	for _, s := range heapSamples {
		seenTypes[s.ProfileType] = true
		if s.ServiceName != "collector-test" || s.NodeID != "node-1" {
			t.Fatalf("unexpected metadata: %+v", s)
		}
		if s.Value <= 0 || s.Count <= 0 || s.Stack == "" {
			t.Fatalf("invalid heap sample: %+v", s)
		}
	}
	if !seenTypes["alloc_space"] && !seenTypes["inuse_space"] && !seenTypes["alloc_objects"] {
		t.Errorf("expected standard Go heap profile types, got %v", seenTypes)
	}

	var goroutineBuf bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&goroutineBuf, 0); err != nil {
		t.Fatalf("goroutine WriteTo: %v", err)
	}
	gSamples, err := DecodePprof(goroutineBuf.Bytes(), PprofDecodeOptions{
		ServiceName: "collector-test",
	})
	if err != nil {
		t.Fatalf("DecodePprof(goroutine): %v", err)
	}
	if len(gSamples) == 0 {
		t.Fatal("expected non-empty goroutine samples")
	}
	foundRootToLeaf := false
	for _, s := range gSamples {
		if s.ProfileType != "goroutine" || s.Unit != "count" {
			t.Errorf("unexpected goroutine type/unit: %s/%s", s.ProfileType, s.Unit)
		}
		idxRunner := strings.Index(s.Stack, "testing.tRunner")
		idxTest := strings.Index(s.Stack, "TestDecodeRealRuntimePprofProfiles")
		if idxRunner >= 0 && idxTest > idxRunner {
			foundRootToLeaf = true
		}
	}
	if !foundRootToLeaf {
		t.Errorf("expected root-to-leaf goroutine stack containing testing.tRunner before TestDecodeRealRuntimePprofProfiles")
	}
}

func TestDecodePprofStackReversalInlinesFallbacksAndAggregation(t *testing.T) {
	prof := &PprofProfile{
		StringTable: []string{
			"",                 // 0
			"samples",          // 1
			"count",            // 2
			"cpu",              // 3
			"nanoseconds",      // 4
			"main.root",        // 5
			"pkg.outerCaller",  // 6
			"pkg.innerLeaf",    // 7
			"sys_only_fn",      // 8
			"/usr/lib/libc.so", // 9
			"service.name",     // 10
			"orders-svc",       // 11
			"otel.trace_id",    // 12
			"0102030405060708", // 13
			"otel.span_id",     // 14
			"abcdef0123456789", // 15
			"region",           // 16
			"us-east-1",        // 17
		},
		SampleTypes: []PprofValueType{
			{Type: 1, Unit: 2},
			{Type: 3, Unit: 4},
		},
		Mappings: []PprofMapping{
			{ID: 1, Filename: 9},
		},
		Functions: []PprofFunction{
			{ID: 1, Name: 5},
			{ID: 2, Name: 6},
			{ID: 3, Name: 7},
			{ID: 4, Name: 0, SystemName: 8},
		},
		Locations: []PprofLocation{
			// Loc 1: root
			{ID: 1, Lines: []PprofLine{{FunctionID: 1}}},
			// Loc 2: inlined location — Line[0] is leaf, Line[1] is outer caller
			{ID: 2, Lines: []PprofLine{{FunctionID: 3}, {FunctionID: 2}}},
			// Loc 3: system_name fallback
			{ID: 3, Lines: []PprofLine{{FunctionID: 4}}},
			// Loc 4: no lines, address + mapping fallback
			{ID: 4, MappingID: 1, Address: 0x401234},
		},
		Samples: []PprofSample{
			// LocationIDs are leaf-to-root: [4 (leaf), 2 (inlined), 3, 1 (root)]
			{
				LocationIDs: []uint64{4, 2, 3, 1},
				Values:      []int64{3, 30_000_000},
				Labels: []PprofLabel{
					{Key: 10, Str: 11},
					{Key: 12, Str: 13},
					{Key: 14, Str: 15},
					{Key: 16, Str: 17},
				},
			},
			// Duplicate stack + labels should aggregate
			{
				LocationIDs: []uint64{4, 2, 3, 1},
				Values:      []int64{2, 20_000_000},
				Labels: []PprofLabel{
					{Key: 10, Str: 11},
					{Key: 12, Str: 13},
					{Key: 14, Str: 15},
					{Key: 16, Str: 17},
				},
			},
		},
		TimeNanos:     1700000000000000000,
		DurationNanos: 10_000_000_000,
	}

	raw, err := EncodePprof(prof, true)
	if err != nil {
		t.Fatalf("EncodePprof: %v", err)
	}
	got, err := DecodePprof(raw, PprofDecodeOptions{NodeID: "n1"})
	if err != nil {
		t.Fatalf("DecodePprof: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 aggregated rows (samples + cpu), got %d: %+v", len(got), got)
	}
	wantStack := "main.root;sys_only_fn;pkg.outerCaller;pkg.innerLeaf;libc.so:0x401234"
	var cpuRow *ProfileSample
	for i := range got {
		if got[i].ProfileType == "cpu" {
			cpuRow = &got[i]
		}
	}
	if cpuRow == nil {
		t.Fatalf("missing cpu row: %+v", got)
	}
	if cpuRow.Stack != wantStack {
		t.Errorf("stack = %q, want %q", cpuRow.Stack, wantStack)
	}
	if cpuRow.Value != 50_000_000 || cpuRow.Count != 5 {
		t.Errorf("aggregated value/count = %d/%d, want 50000000/5", cpuRow.Value, cpuRow.Count)
	}
	if cpuRow.ServiceName != "orders-svc" || cpuRow.TraceID != "0102030405060708" || cpuRow.SpanID != "abcdef0123456789" {
		t.Errorf("extracted labels mismatch: %+v", cpuRow)
	}
	if cpuRow.ApproxBytes() <= 0 {
		t.Errorf("ApproxBytes = %d, want > 0", cpuRow.ApproxBytes())
	}
}

func TestDecodePprofUnpackedRepeatedFieldsAndOverride(t *testing.T) {
	// Manually build a profile using UNPACKED repeated location_id (field 1) and value (field 2).
	var sampleBytes []byte
	sampleBytes = protowire.AppendTag(sampleBytes, 1, protowire.VarintType)
	sampleBytes = protowire.AppendVarint(sampleBytes, 2) // leaf
	sampleBytes = protowire.AppendTag(sampleBytes, 1, protowire.VarintType)
	sampleBytes = protowire.AppendVarint(sampleBytes, 1) // root
	sampleBytes = protowire.AppendTag(sampleBytes, 2, protowire.VarintType)
	sampleBytes = protowire.AppendVarint(sampleBytes, 42)

	var b []byte
	b = appendSubMsg(b, 1, marshalValueType(PprofValueType{Type: 1, Unit: 2}))
	b = appendSubMsg(b, 2, sampleBytes)
	b = appendSubMsg(b, 4, marshalLocation(PprofLocation{ID: 1, Lines: []PprofLine{{FunctionID: 1}}}))
	b = appendSubMsg(b, 4, marshalLocation(PprofLocation{ID: 2, Lines: []PprofLine{{FunctionID: 2}}}))
	b = appendSubMsg(b, 5, marshalFunction(PprofFunction{ID: 1, Name: 3}))
	b = appendSubMsg(b, 5, marshalFunction(PprofFunction{ID: 2, Name: 4}))
	for _, s := range []string{"", "raw", "ns", "rootFn", "leafFn"} {
		b = protowire.AppendTag(b, 6, protowire.BytesType)
		b = protowire.AppendString(b, s)
	}

	got, err := DecodePprof(b, PprofDecodeOptions{
		ProfileType: "wall",
		Unit:        "nanoseconds",
		Now:         time.Unix(1700000000, 0),
	})
	if err != nil {
		t.Fatalf("DecodePprof unpacked: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("want 1 sample, got %d", len(got))
	}
	if got[0].Stack != "rootFn;leafFn" || got[0].ProfileType != "wall" || got[0].Unit != "nanoseconds" || got[0].Value != 42 || got[0].Count != 1 {
		t.Errorf("unexpected decoded row: %+v", got[0])
	}
	if got[0].ServiceName != "unknown-service" {
		t.Errorf("default service = %q, want unknown-service", got[0].ServiceName)
	}
}

func TestDecodeFoldedStacksAndLimits(t *testing.T) {
	input := "# comment\n\nmain;a;b 10\nmain;a;b 5\nmain;c 20\n"
	got, err := DecodeFoldedStacks([]byte(input), PprofDecodeOptions{
		ServiceName: "api",
		ProfileType: "cpu",
		Unit:        "nanoseconds",
	})
	if err != nil {
		t.Fatalf("DecodeFoldedStacks: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 aggregated stacks, got %d", len(got))
	}
	if got[0].Stack != "main;a;b" || got[0].Value != 15 || got[0].Count != 2 {
		t.Errorf("row[0] = %+v", got[0])
	}
	if got[1].Stack != "main;c" || got[1].Value != 20 || got[1].Count != 1 {
		t.Errorf("row[1] = %+v", got[1])
	}

	if _, err := DecodeFoldedStacks([]byte("badline"), PprofDecodeOptions{}); err == nil {
		t.Error("expected error for malformed folded stack line")
	}
}

func TestDecodePprofRejectsGzipBomb(t *testing.T) {
	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	zeros := make([]byte, 1<<20)
	for i := 0; i < 34; i++ { // 34 MiB decompressed > 32 MiB limit
		if _, err := gz.Write(zeros); err != nil {
			t.Fatal(err)
		}
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := DecodePprof(gzBuf.Bytes(), PprofDecodeOptions{}); err == nil {
		t.Fatal("expected gzip bomb > 32 MiB to be rejected")
	}
}

func TestDecodePprofDepthCap(t *testing.T) {
	const totalFrames = 180
	prof := &PprofProfile{
		StringTable: []string{"", "cpu", "nanoseconds"},
		SampleTypes: []PprofValueType{{Type: 1, Unit: 2}},
	}
	locIDs := make([]uint64, totalFrames)
	for i := 1; i <= totalFrames; i++ {
		strIdx := int64(len(prof.StringTable))
		prof.StringTable = append(prof.StringTable, "fn_"+string(rune('a'+(i%26))))
		prof.Functions = append(prof.Functions, PprofFunction{ID: uint64(i), Name: strIdx})
		prof.Locations = append(prof.Locations, PprofLocation{ID: uint64(i), Lines: []PprofLine{{FunctionID: uint64(i)}}})
		locIDs[i-1] = uint64(i)
	}
	prof.Samples = []PprofSample{{LocationIDs: locIDs, Values: []int64{100}}}
	raw, err := EncodePprof(prof, false)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodePprof(raw, PprofDecodeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	frames := strings.Split(got[0].Stack, ";")
	if len(frames) != maxStackDepth {
		t.Errorf("depth = %d, want capped at %d", len(frames), maxStackDepth)
	}
}

// allocated returns the bytes that do allocates.
func allocated(do func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	do()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// deepProfile has one sample whose stack is f0 (root) to f<frames-1> (leaf).
func deepProfile(frames int) *PprofProfile {
	prof := &PprofProfile{
		StringTable: []string{"", "cpu", "nanoseconds"},
		SampleTypes: []PprofValueType{{Type: 1, Unit: 2}},
		Samples:     []PprofSample{{Values: []int64{100}}},
	}
	for i := range frames {
		id := uint64(i + 1)
		prof.Functions = append(prof.Functions, PprofFunction{ID: id, Name: int64(len(prof.StringTable))})
		prof.StringTable = append(prof.StringTable, fmt.Sprintf("f%d", i))
		prof.Locations = append(prof.Locations, PprofLocation{ID: id, Lines: []PprofLine{{FunctionID: id}}})
		prof.Samples[0].LocationIDs = append([]uint64{id}, prof.Samples[0].LocationIDs...)
	}
	return prof
}

func foldedFrames(n int) string {
	frames := make([]string, n)
	for i := range frames {
		frames[i] = fmt.Sprintf("f%d", i)
	}
	return strings.Join(frames, ";")
}

// Small payloads that name a long string many times over must not take much memory.
func TestDecodeDoesNotMultiplyLongNames(t *testing.T) {
	const samples, long = 20, 20 << 10
	hundred := make([]uint64, 100)
	for i := range hundred {
		hundred[i] = 1
	}
	// Each sample gets a numeric label of its own, so that they are not added up.
	profile := func(name string) *PprofProfile {
		p := &PprofProfile{
			StringTable: []string{"", "cpu", "nanoseconds", "n", name},
			SampleTypes: []PprofValueType{{Type: 1, Unit: 2}},
			Functions:   []PprofFunction{{ID: 1, Name: 4}},
			Mappings:    []PprofMapping{{ID: 1, Filename: 4}},
			Locations:   []PprofLocation{{ID: 1, Lines: []PprofLine{{FunctionID: 1}}}},
		}
		for i := range samples {
			p.Samples = append(p.Samples, PprofSample{
				LocationIDs: hundred, Values: []int64{1}, Labels: []PprofLabel{{Key: 3, Num: int64(i + 1)}},
			})
		}
		return p
	}
	name := strings.Repeat("x", long)
	functions, separators, mappings := profile(name), profile(strings.Repeat(";", long)), profile(name)
	mappings.Locations[0] = PprofLocation{ID: 1, MappingID: 1, Address: 1}
	labels := profile(name)
	for i := range labels.Samples {
		labels.Samples[i].LocationIDs = hundred[:1]
		for j := range 60 { // the unit makes a new string for each label
			labels.Samples[i].Labels = append(labels.Samples[i].Labels, PprofLabel{Key: int64(j%4 + 1), Num: int64(i + 1), NumUnit: 4})
		}
	}
	for what, prof := range map[string]*PprofProfile{
		"function names": functions, "names of separators": separators, "mapping names": mappings, "label units": labels,
	} {
		raw, err := EncodePprof(prof, true)
		if err != nil {
			t.Fatal(err)
		}
		var rows []ProfileSample
		n := allocated(func() { rows, err = DecodePprof(raw, PprofDecodeOptions{}) })
		if err != nil || len(rows) != samples {
			t.Errorf("%s: %d rows, %v", what, len(rows), err)
		}
		if n > 12<<20 {
			t.Errorf("%s: %d bytes sent made the decoder allocate %d", what, len(raw), n)
		}
	}
}

func TestDecodeStopsAtItsMemoryBudget(t *testing.T) {
	const limit = 1 << 20
	// 3000 samples of 60 frames with one location, told apart by a label: about 3 MiB of stacks.
	expanding := &PprofProfile{
		StringTable: []string{"", "cpu", "nanoseconds", "n", strings.Repeat("x", 17)},
		SampleTypes: []PprofValueType{{Type: 1, Unit: 2}, {Type: 2, Unit: 1}},
		Functions:   []PprofFunction{{ID: 1, Name: 4}},
		Locations:   []PprofLocation{{ID: 1}},
	}
	for range 60 {
		expanding.Locations[0].Lines = append(expanding.Locations[0].Lines, PprofLine{FunctionID: 1})
	}
	for i := range 3000 {
		expanding.Samples = append(expanding.Samples, PprofSample{
			LocationIDs: []uint64{1}, Values: []int64{1, 1}, Labels: []PprofLabel{{Key: 3, Num: int64(i + 1)}},
		})
	}
	expandingRaw, err := EncodePprof(expanding, true)
	if err != nil {
		t.Fatal(err)
	}
	var zeros bytes.Buffer
	gz := gzip.NewWriter(&zeros)
	_, _ = gz.Write(make([]byte, 3<<20))
	_ = gz.Close()
	var folded strings.Builder
	for i := range 5000 {
		fmt.Fprintf(&folded, "main;f%d 1\n", i)
	}
	service := strings.Repeat("s", 1000)

	for what, decode := range map[string]func(PprofDecodeOptions) ([]ProfileSample, error){
		"rows":          func(o PprofDecodeOptions) ([]ProfileSample, error) { return DecodePprof(expandingRaw, o) },
		"decompression": func(o PprofDecodeOptions) ([]ProfileSample, error) { return DecodePprof(zeros.Bytes(), o) },
		"locations": func(o PprofDecodeOptions) ([]ProfileSample, error) {
			return DecodePprof(bytes.Repeat([]byte{4<<3 | 2, 0}, 50000), o)
		},
		"samples": func(o PprofDecodeOptions) ([]ProfileSample, error) {
			return DecodePprof(bytes.Repeat([]byte{2<<3 | 2, 0}, 50000), o)
		},
		"strings": func(o PprofDecodeOptions) ([]ProfileSample, error) {
			return DecodePprof(bytes.Repeat([]byte{6<<3 | 2, 0}, 50000), o)
		},
		"folded": func(o PprofDecodeOptions) ([]ProfileSample, error) {
			o.ServiceName = service
			return DecodeFoldedStacks([]byte(folded.String()), o)
		},
	} {
		var err error
		n := allocated(func() { _, err = decode(PprofDecodeOptions{MaxBytes: limit}) })
		if !errors.Is(err, ErrProfileTooLarge) {
			t.Errorf("%s above the limit: got %v", what, err)
		}
		if n > 6*limit {
			t.Errorf("%s: allocated %d bytes with a limit of %d", what, n, limit)
		}
		full := errors.New("full")
		_, err = decode(PprofDecodeOptions{Reserve: func(total int64) error {
			if total > limit {
				return full
			}
			return nil
		}})
		if !errors.Is(err, full) {
			t.Errorf("%s: a refused reservation gives %v", what, err)
		}
	}
}

// Many folded lines must not take memory before they are counted.
func TestDecodeFoldedStacksOfEmptyLinesAndFrames(t *testing.T) {
	var err error
	newlines := bytes.Repeat([]byte("\n"), 1<<20)
	n := allocated(func() { _, err = DecodeFoldedStacks(newlines, PprofDecodeOptions{}) })
	if err == nil || n > 1<<20 {
		t.Errorf("a million empty lines: %v, %d bytes allocated", err, n)
	}
	line := strings.Repeat(";", 1<<20) + "leaf 1"
	var rows []ProfileSample
	n = allocated(func() { rows, err = DecodeFoldedStacks([]byte(line), PprofDecodeOptions{}) })
	if err != nil || len(rows) != 1 || rows[0].Stack != "leaf" || n > 6<<20 {
		t.Errorf("a million empty frames: %d rows, %v, %d bytes allocated", len(rows), err, n)
	}
}

// A large profile as real programs write it: deep stacks, long names, two sample types.
func TestDecodeLargeOrdinaryProfile(t *testing.T) {
	prof := &PprofProfile{
		StringTable: []string{"", "samples", "count", "cpu", "nanoseconds"},
		SampleTypes: []PprofValueType{{Type: 1, Unit: 2}, {Type: 3, Unit: 4}},
	}
	for i := range 2000 {
		id := uint64(i + 1)
		prof.Functions = append(prof.Functions, PprofFunction{ID: id, Name: int64(len(prof.StringTable))})
		prof.StringTable = append(prof.StringTable, fmt.Sprintf("org/springframework/web/servlet/FrameworkServlet$Handler%d.service", i))
		prof.Locations = append(prof.Locations, PprofLocation{ID: id, Lines: []PprofLine{{FunctionID: id}}})
	}
	const samples, depth = 5000, 90
	for i := range samples {
		s := PprofSample{Values: []int64{1, 10_000_000}}
		for j := range depth {
			s.LocationIDs = append(s.LocationIDs, uint64((i+j*j)%2000+1))
		}
		s.LocationIDs[0] = uint64(i%2000 + 1)
		s.LocationIDs[1] = uint64(i/2000 + 1)
		prof.Samples = append(prof.Samples, s)
	}
	raw, err := EncodePprof(prof, true)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := DecodePprof(raw, PprofDecodeOptions{})
	if err != nil || len(rows) != 2*samples {
		t.Fatalf("got %d rows, %v; want %d", len(rows), err, 2*samples)
	}
	if n := strings.Count(rows[0].Stack, ";") + 1; n != depth || strings.Contains(rows[0].Stack, "[truncated]") {
		t.Errorf("the stack has %d frames, want all %d", n, depth)
	}
}

func TestDeepStacksKeepRootAndLeaf(t *testing.T) {
	// 600 is more location IDs than used to be read, 200 and 129 more than are stored.
	for _, frames := range []int{128, 129, 200, 600, 5000} {
		raw, err := EncodePprof(deepProfile(frames), false)
		if err != nil {
			t.Fatal(err)
		}
		pprofRows, err := DecodePprof(raw, PprofDecodeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		foldedRows, err := DecodeFoldedStacks([]byte(foldedFrames(frames)+" 100"), PprofDecodeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		// The same stack as one location with a line for each inlined function.
		inlined := deepProfile(frames)
		var lines []PprofLine
		for i := frames; i > 0; i-- {
			lines = append(lines, PprofLine{FunctionID: uint64(i)})
		}
		inlined.Locations = nil
		inlined.Samples[0].LocationIDs = nil
		for id := uint64(1); len(lines) > 0; id++ {
			n := min(len(lines), 60)
			inlined.Locations = append(inlined.Locations, PprofLocation{ID: id, Lines: lines[:n]})
			inlined.Samples[0].LocationIDs = append(inlined.Samples[0].LocationIDs, id)
			lines = lines[n:]
		}
		if raw, err = EncodePprof(inlined, false); err != nil {
			t.Fatal(err)
		}
		inlinedRows, err := DecodePprof(raw, PprofDecodeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for what, rows := range map[string][]ProfileSample{"pprof": pprofRows, "folded": foldedRows, "inlined": inlinedRows} {
			got := strings.Split(rows[0].Stack, ";")
			if len(got) != min(frames, maxStackDepth) || got[0] != "f0" || got[len(got)-1] != fmt.Sprintf("f%d", frames-1) {
				t.Errorf("%s, %d frames: got %d from %s to %s", what, frames, len(got), got[0], got[len(got)-1])
			}
			if n := strings.Count(rows[0].Stack, "[truncated]"); n != min(max(frames-maxStackDepth, 0), 1) {
				t.Errorf("%s, %d frames: truncation is marked %d times", what, frames, n)
			}
			if rows[0].Stack != pprofRows[0].Stack {
				t.Errorf("%s, %d frames: differs from the plain profile", what, frames)
			}
		}
	}
}

func TestLongNamesKeepBothEnds(t *testing.T) {
	name := "begin" + strings.Repeat("\u00e9", 2000) + "end"
	rows, err := DecodeFoldedStacks([]byte(name+" 1"), PprofDecodeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got := rows[0].Stack
	if len(got) > 1024 || !strings.HasPrefix(got, "begin") || !strings.HasSuffix(got, "end") || !utf8.ValidString(got) {
		t.Errorf("got %d bytes: %q", len(got), got)
	}
}
