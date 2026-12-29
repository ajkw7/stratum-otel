package storage

import (
	"bytes"
	"reflect"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/ipc"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
)

func TestProfilesAreStoredFilteredCompactedAndExpired(t *testing.T) {
	dir := t.TempDir()
	st := openStore(t, dir, config.StorageConfig{Compaction: true, Retention: time.Hour})
	samples := []model.ProfileSample{
		{
			TimestampUnixNano: 100,
			DurationNs:        10_000_000_000,
			ServiceName:       "order-svc",
			ProfileType:       "cpu",
			Unit:              "nanoseconds",
			Stack:             "runtime.mcall;order/handler.Create;encoding/json.Marshal",
			Value:             50_000_000,
			Count:             5,
			TraceID:           "trace-1",
			SpanID:            "span-1",
			Labels:            map[string]string{"env": "prod"},
			NodeID:            "n1",
		},
		{
			TimestampUnixNano: 200,
			DurationNs:        5_000_000_000,
			ServiceName:       "auth-svc",
			ProfileType:       "inuse_space",
			Unit:              "bytes",
			Stack:             "runtime.mcall;auth/jwt.Verify;crypto/rsa.Verify",
			Value:             65536,
			Count:             4,
			TraceID:           "trace-2",
			NodeID:            "n1",
		},
	}

	for _, s := range samples {
		st.AppendProfiles([]model.ProfileSample{s})
		n, err := st.Flush()
		if err != nil || n.Profiles != 1 {
			t.Fatalf("flush: %+v %v", n, err)
		}
	}
	st.AppendProfiles([]model.ProfileSample{{
		TimestampUnixNano: 300,
		ServiceName:       "order-svc",
		ProfileType:       "cpu",
		Unit:              "nanoseconds",
		Stack:             "runtime.mcall;order/repo.Query",
		Value:             10_000_000,
		Count:             1,
	}})

	for name, tc := range map[string]struct {
		filter ProfileFilter
		want   []int64
	}{
		"all":          {ProfileFilter{}, []int64{100, 200, 300}},
		"service":      {ProfileFilter{Service: "order-svc"}, []int64{100, 300}},
		"profile_type": {ProfileFilter{ProfileType: "inuse_space"}, []int64{200}},
		"unit":         {ProfileFilter{Unit: "bytes"}, []int64{200}},
		"trace":        {ProfileFilter{TraceID: "trace-1"}, []int64{100}},
		"text_nocase":  {ProfileFilter{Text: "MARSHAL"}, []int64{100}},
		"time_window":  {ProfileFilter{StartNs: 150, EndNs: 250}, []int64{200}},
	} {
		got, err := st.QueryProfiles(tc.filter)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var times []int64
		for _, r := range got {
			times = append(times, r.TimestampUnixNano)
		}
		if !reflect.DeepEqual(times, tc.want) {
			t.Errorf("%s: got %v, want %v", name, times, tc.want)
		}
	}

	// Simulate restart from persisted Parquet segments.
	reloaded := openStore(t, crash(t, dir), config.StorageConfig{})
	gotReloaded, err := reloaded.QueryProfiles(ProfileFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotReloaded, samples) {
		t.Errorf("after restart: got %+v, want %+v", gotReloaded, samples)
	}

	// Arrow IPC export check.
	var buf bytes.Buffer
	if err := reloaded.ExportProfilesArrow(&buf, ProfileFilter{}); err != nil {
		t.Fatal(err)
	}
	reader, err := ipc.NewReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	if !reader.Next() || reader.RecordBatch().NumRows() != 2 {
		t.Fatal("Arrow IPC export missing expected profile rows")
	}

	// Compaction check.
	for range compactionFanIn {
		st.AppendProfiles(samples[:1])
		if _, err := st.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	before := st.Stats()
	st.Maintain(time.Now())
	after := st.Stats()
	if after.SegmentCount >= before.SegmentCount || after.ProfileRowsDisk != before.ProfileRowsDisk {
		t.Errorf("compaction: %d rows in %d segments, before %d in %d",
			after.ProfileRowsDisk, after.SegmentCount, before.ProfileRowsDisk, before.SegmentCount)
	}

	// Retention expiry check.
	st.Maintain(time.Now().Add(2 * time.Hour))
	if n := st.Stats().ProfileRowsDisk; n != 0 {
		t.Errorf("%d profile rows left after retention expiry", n)
	}
}
