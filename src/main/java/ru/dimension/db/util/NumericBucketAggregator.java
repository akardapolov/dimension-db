package ru.dimension.db.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import ru.dimension.db.model.output.NumericBucketStat;

public final class NumericBucketAggregator {

  public static final int MAX_BUCKETS = 10_000;
  public static final long MAX_ROWS = 10_000_000L;

  private final long begin;
  private final long end;
  private final long bucketMs;
  private final int bucketCount;
  private final double[] ps;

  private final double[][] values;
  private final int[] sizes;
  private final double[] sums;
  private final double[] mins;
  private final double[] maxs;

  private long total;

  public NumericBucketAggregator(long begin, long end, long bucketMs, double[] ps) {
    if (end <= begin) {
      throw new IllegalArgumentException("end must be greater than begin");
    }
    if (bucketMs <= 0) {
      throw new IllegalArgumentException("bucketMs must be positive");
    }
    if (ps == null) {
      throw new IllegalArgumentException("percentiles must not be null");
    }
    for (double p : ps) {
      if (!(p > 0.0 && p <= 1.0)) {
        throw new IllegalArgumentException("percentile ratio must be in (0, 1]: " + p);
      }
    }

    long count = Math.floorDiv(end - begin - 1, bucketMs) + 1;
    if (count > MAX_BUCKETS) {
      throw new IllegalArgumentException("Too many buckets: " + count + " > " + MAX_BUCKETS);
    }

    this.begin = begin;
    this.end = end;
    this.bucketMs = bucketMs;
    this.bucketCount = (int) count;
    this.ps = ps.clone();
    this.values = new double[bucketCount][];
    this.sizes = new int[bucketCount];
    this.sums = new double[bucketCount];
    this.mins = new double[bucketCount];
    this.maxs = new double[bucketCount];
    Arrays.fill(mins, Double.POSITIVE_INFINITY);
    Arrays.fill(maxs, Double.NEGATIVE_INFINITY);
  }

  public void accept(long ts, double value) {
    if (ts < begin || ts >= end || Double.isNaN(value)) {
      return;
    }

    if (++total > MAX_ROWS) {
      throw new IllegalStateException(
          "Too many rows for exact percentiles (> " + MAX_ROWS + "). Narrow the time range.");
    }

    int bucket = (int) ((ts - begin) / bucketMs);
    double[] arr = values[bucket];
    int n = sizes[bucket];

    if (arr == null) {
      arr = new double[16];
      values[bucket] = arr;
    } else if (n == arr.length) {
      arr = Arrays.copyOf(arr, n * 2);
      values[bucket] = arr;
    }

    arr[n] = value;
    sizes[bucket] = n + 1;
    sums[bucket] += value;
    if (value < mins[bucket]) {
      mins[bucket] = value;
    }
    if (value > maxs[bucket]) {
      maxs[bucket] = value;
    }
  }

  public List<NumericBucketStat> finish() {
    List<NumericBucketStat> result = new ArrayList<>(bucketCount);

    for (int bucket = 0; bucket < bucketCount; bucket++) {
      long start = begin + (long) bucket * bucketMs;
      long stop = Math.min(start + bucketMs, end);
      int n = sizes[bucket];

      if (n == 0) {
        double[] nan = new double[ps.length];
        Arrays.fill(nan, Double.NaN);
        result.add(new NumericBucketStat(start, stop, 0, 0.0, Double.NaN, Double.NaN, Double.NaN, nan));
      } else {
        result.add(new NumericBucketStat(start, stop, n, sums[bucket], mins[bucket], maxs[bucket],
                                         sums[bucket] / n, PercentileUtil.computeAll(values[bucket], n, ps)));
      }
    }

    return result;
  }
}
