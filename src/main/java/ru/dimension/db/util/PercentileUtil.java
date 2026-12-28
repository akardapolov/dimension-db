package ru.dimension.db.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import ru.dimension.db.model.output.StackedColumn;

public final class PercentileUtil {

  public static final int MIN_BUCKETS_FOR_PERCENTILE = 5;

  /** Upper bound for the number of buckets produced by {@link #buildBuckets(long, long, long)}. */
  public static final int MAX_BUCKETS = 10_000;

  /**
   * Tolerance that absorbs the floating-point drift of {@code p * n}
   * (e.g. {@code 0.07 * 100 == 7.000000000000001}).
   */
  private static final double EPSILON = 1e-9;

  private PercentileUtil() {}

  /**
   * Nearest-rank percentile of {@code values}.
   *
   * @param p percentile as a fraction, {@code 0 <= p <= 1} (e.g. {@code 0.95}, not {@code 95})
   * @return 0.0 for an empty list
   */
  public static double compute(List<Double> values, double p) {
    checkPercentile(p);
    if (values == null || values.isEmpty()) {
      return 0.0;
    }

    List<Double> sorted = new ArrayList<>(values);
    sorted.sort(Double::compare);

    int index = (int) Math.ceil(p * sorted.size() - EPSILON) - 1;
    return sorted.get(Math.max(0, Math.min(index, sorted.size() - 1)));
  }

  /**
   * Nearest-rank percentile of an already sorted array of {@code n} values.
   *
   * @param p percentile as a fraction, {@code 0 <= p <= 1}
   * @return {@code Double.NaN} for an empty input
   */
  public static double nearestRankSorted(double[] sorted, int n, double p) {
    checkPercentile(p);
    if (sorted == null || n <= 0) {
      return Double.NaN;
    }

    int index = (int) Math.ceil(p * n - EPSILON) - 1;
    return sorted[Math.min(n - 1, Math.max(0, index))];
  }

  /**
   * Nearest-rank percentiles for all {@code ps} over the first {@code n} entries of {@code values}.
   *
   * @return one result per requested percentile, {@code Double.NaN} for an empty input
   */
  public static double[] computeAll(double[] values, int n, double[] ps) {
    double[] result = new double[ps.length];

    if (values == null || n <= 0) {
      Arrays.fill(result, Double.NaN);
      return result;
    }

    double[] sorted = Arrays.copyOf(values, n);
    Arrays.sort(sorted);

    for (int i = 0; i < ps.length; i++) {
      result[i] = nearestRankSorted(sorted, n, ps[i]);
    }

    return result;
  }

  private static void checkPercentile(double p) {
    if (p < 0 || p > 1 || Double.isNaN(p)) {
      throw new IllegalArgumentException(
          "Percentile must be within [0, 1] (a fraction like 0.95), got " + p);
    }
  }

  /**
   * Buckets are disjoint [cursor, cursor + bucketSize - 1] (millisecond grid),
   * the last bucket ends exactly at {@code end}. begin == end yields a single bucket.
   *
   * @throws IllegalArgumentException when the range would produce more than {@link #MAX_BUCKETS} buckets
   */
  public static List<long[]> buildBuckets(long begin, long end, long bucketSize) {
    List<long[]> buckets = new ArrayList<>();
    if (end < begin) {
      return buckets;
    }
    if (bucketSize <= 0) {
      buckets.add(new long[]{begin, end});
      return buckets;
    }

    // Number of buckets = ceil((end - begin + 1) / bucketSize), computed without overflow
    long expected = bucketSize == 1 ? end - begin + 1 : (end - begin) / bucketSize + 1;
    if (expected > MAX_BUCKETS) {
      throw new IllegalArgumentException(
          "Range [" + begin + ", " + end + "] with bucket size " + bucketSize
              + " ms produces " + expected + " buckets, max allowed is " + MAX_BUCKETS);
    }

    long cursor = begin;
    while (cursor <= end) {
      long bucketEnd = cursor + bucketSize - 1 < cursor ? end : Math.min(cursor + bucketSize - 1, end);
      buckets.add(new long[]{cursor, bucketEnd});
      if (bucketEnd >= end) {
        break;
      }
      cursor = bucketEnd + 1;
    }

    return buckets;
  }

  /**
   * Index of the bucket that contains {@code ts} for the disjoint equal-size buckets built by
   * {@link #buildBuckets(long, long, long)} with {@code bucketSize > 0}.
   *
   * @return bucket index, or {@code -1} when {@code ts} is outside the buckets or the list is empty
   */
  public static int bucketIndex(List<long[]> buckets, long begin, long bucketSize, long ts) {
    if (buckets.isEmpty() || ts < begin || ts > buckets.get(buckets.size() - 1)[1]) {
      return -1;
    }
    long offset = ts - begin;
    int index = bucketSize > 0 ? (int) Math.min(offset / bucketSize, buckets.size() - 1) : 0;
    long[] bucket = buckets.get(index);
    return (ts >= bucket[0] && ts <= bucket[1]) ? index : -1;
  }

  /**
   * Builds the COUNT-percentile answer from per-bucket key counts (one map per bucket of the grid).
   *
   * <ul>
   *   <li>no rows at all -> {@code List.of()};</li>
   *   <li>fewer than {@link #MIN_BUCKETS_FOR_PERCENTILE} non-empty buckets -> one column
   *       [begin, end] with {@code keyCount} = sum over the grid and an empty {@code keyPercentile}
   *       (a percentile of too few points is not a percentile);</li>
   *   <li>otherwise -> one column with {@code keyPercentile}: for every key the nearest-rank percentile
   *       over ALL buckets, a bucket without the key counts as 0.</li>
   * </ul>
   */
  public static List<StackedColumn> buildCountResult(List<Map<String, Integer>> perBucket,
                                                     double p,
                                                     long begin,
                                                     long end) {
    checkPercentile(p);

    Map<String, Integer> totals = new LinkedHashMap<>();
    long nonEmptyBuckets = 0;
    for (Map<String, Integer> bucket : perBucket) {
      if (bucket.isEmpty()) {
        continue;
      }
      nonEmptyBuckets++;
      bucket.forEach((k, v) -> totals.merge(k, v, PercentileUtil::addSaturated));
    }

    if (totals.isEmpty()) {
      return List.of();
    }

    if (nonEmptyBuckets < MIN_BUCKETS_FOR_PERCENTILE) {
      return List.of(StackedColumn.builder()
                         .key(begin)
                         .tail(end)
                         .keyCount(totals)
                         .build());
    }

    Map<String, Double> keyPercentile = new LinkedHashMap<>();
    for (String key : totals.keySet()) {
      List<Double> values = new ArrayList<>(perBucket.size());
      for (Map<String, Integer> bucket : perBucket) {
        values.add(bucket.getOrDefault(key, 0).doubleValue());
      }
      keyPercentile.put(key, compute(values, p));
    }

    return List.of(StackedColumn.builder()
                       .key(begin)
                       .tail(end)
                       .keyPercentile(keyPercentile)
                       .build());
  }

  private static int addSaturated(int a, int b) {
    return (int) Math.min((long) a + b, Integer.MAX_VALUE);
  }
}
