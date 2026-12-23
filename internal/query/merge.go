package query

import "sort"

// maxPartialSamples bounds the values sent per point for merging percentiles. Buckets with more
// values send evenly spaced ones, which makes the merged percentile an approximation.
const maxPartialSamples = 1024

// addPartials records on pt what mergePoints needs to combine it with other nodes' points.
func addPartials(pt *TimeSeriesPoint, vals []float64, agg string) {
	pt.Count = uint64(len(vals))
	pt.Sum = aggregate(vals, "sum")
	if agg != "p95" {
		return
	}
	sorted := append([]float64(nil), vals...)
	sort.Float64s(sorted)
	if len(sorted) > maxPartialSamples {
		picked := make([]float64, maxPartialSamples)
		for i := range picked {
			picked[i] = sorted[i*(len(sorted)-1)/(maxPartialSamples-1)]
		}
		sorted = picked
	}
	pt.Samples = sorted
}

// needsPartials reports whether node results for agg cannot be combined from their values alone.
func needsPartials(agg string) bool {
	switch agg {
	case "count", "sum", "min", "max":
		return false
	default: // avg, p95
		return true
	}
}

// mergePoints combines the points several nodes returned for the same series and bucket.
func mergePoints(pts []TimeSeriesPoint, agg string) float64 {
	vals := make([]float64, len(pts))
	for i, pt := range pts {
		vals[i] = pt.Value
	}
	switch agg {
	case "count":
		return aggregate(vals, "sum")
	case "sum", "min", "max":
		return aggregate(vals, agg)
	case "p95":
		return mergedPercentile(pts, 95)
	default: // avg
		sum, count := 0.0, uint64(0)
		for _, pt := range pts {
			sum += pt.Sum
			count += pt.Count
		}
		if count == 0 {
			return 0
		}
		return sum / float64(count)
	}
}

// mergedPercentile computes a percentile over the samples of all pts. Each sample stands for
// Count/len(Samples) values; when that is 1 throughout, the result equals percentile.
func mergedPercentile(pts []TimeSeriesPoint, pct float64) float64 {
	type sample struct{ value, weight float64 }
	var samples []sample
	total := 0.0
	for _, pt := range pts {
		for _, v := range pt.Samples {
			samples = append(samples, sample{v, float64(pt.Count) / float64(len(pt.Samples))})
		}
		total += float64(pt.Count)
	}
	if len(samples) == 0 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i].value < samples[j].value })

	target := pct / 100 * (total - 1)
	before, prevPos, prevVal := 0.0, 0.0, samples[0].value
	for _, s := range samples {
		pos := before + (s.weight-1)/2 // middle of the ranks the sample stands for
		if pos >= target {
			if pos == prevPos {
				return s.value
			}
			frac := (target - prevPos) / (pos - prevPos)
			return prevVal*(1-max(frac, 0)) + s.value*max(frac, 0)
		}
		before += s.weight
		prevPos, prevVal = pos, s.value
	}
	return prevVal
}
