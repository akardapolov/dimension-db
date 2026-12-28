package ru.dimension.db.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import ru.dimension.db.model.output.StackedColumn;

public class PercentileUtilTest {

  private static List<Double> values(int from, int to) {
    List<Double> list = new ArrayList<>();
    for (int i = from; i <= to; i++) {
      list.add((double) i);
    }
    return list;
  }

  @Test
  public void nearestRankIsStableAgainstFloatingPointDrift() {
    // 0.07 * 100 == 7.000000000000001 used to select the 8th element instead of the 7th
    assertEquals(7.0, PercentileUtil.compute(values(1, 100), 0.07));
    assertEquals(95.0, PercentileUtil.compute(values(1, 100), 0.95));
    assertEquals(1.0, PercentileUtil.compute(values(1, 100), 0.0));
    assertEquals(100.0, PercentileUtil.compute(values(1, 100), 1.0));
    assertEquals(0.0, PercentileUtil.compute(List.of(), 0.5));
  }

  @Test
  public void percentileMustBeAFraction() {
    assertThrows(IllegalArgumentException.class, () -> PercentileUtil.compute(values(1, 10), 95));
    assertThrows(IllegalArgumentException.class, () -> PercentileUtil.compute(values(1, 10), -0.1));
  }

  @Test
  public void bucketsAreDisjointAndEndAtEnd() {
    List<long[]> buckets = PercentileUtil.buildBuckets(0, 10, 4);
    assertEquals(3, buckets.size());
    assertEquals(0, buckets.get(0)[0]);
    assertEquals(3, buckets.get(0)[1]);
    assertEquals(4, buckets.get(1)[0]);
    assertEquals(8, buckets.get(2)[0]);
    assertEquals(10, buckets.get(2)[1]);

    assertEquals(1, PercentileUtil.buildBuckets(5, 5, 60000).size());
  }

  @Test
  public void bucketRangeNearLongMaxDoesNotOverflow() {
    List<long[]> buckets = PercentileUtil.buildBuckets(Long.MAX_VALUE - 10, Long.MAX_VALUE, 1000);
    assertEquals(1, buckets.size());
    assertEquals(Long.MAX_VALUE, buckets.get(0)[1]);
  }

  @Test
  public void tooManyBucketsAreRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> PercentileUtil.buildBuckets(0, PercentileUtil.MAX_BUCKETS * 60_000L + 1, 60_000));
  }

  @Test
  public void bucketIndexMatchesLinearScan() {
    long begin = 1_000_000L;
    long bucketSize = 60_000L;
    List<long[]> buckets = PercentileUtil.buildBuckets(begin, begin + 10 * bucketSize + 123, bucketSize);
    assertEquals(11, buckets.size());

    for (int b = 0; b < buckets.size(); b++) {
      long[] bucket = buckets.get(b);
      assertEquals(b, PercentileUtil.bucketIndex(buckets, begin, bucketSize, bucket[0]));
      assertEquals(b, PercentileUtil.bucketIndex(buckets, begin, bucketSize, bucket[1]));
    }
    assertEquals(-1, PercentileUtil.bucketIndex(buckets, begin, bucketSize, begin - 1));
    assertEquals(-1, PercentileUtil.bucketIndex(buckets, begin, bucketSize, buckets.get(10)[1] + 1));
  }

  @SafeVarargs
  private static List<Map<String, Integer>> buckets(Map<String, Integer>... maps) {
    return List.of(maps);
  }

  @Test
  void countResultNoRowsIsEmptyList() {
    assertTrue(PercentileUtil.buildCountResult(
        buckets(Map.of(), Map.of(), Map.of()), 0.5, 0, 10).isEmpty());
    assertTrue(PercentileUtil.buildCountResult(List.of(), 0.5, 0, 10).isEmpty());
  }

  @Test
  void countResultFewerThanFiveBucketsFallsBackToKeyCount() {
    List<StackedColumn> r = PercentileUtil.buildCountResult(
        buckets(Map.of("A", 2), Map.of("A", 1, "B", 3), Map.of(), Map.of("B", 1), Map.of("A", 1)),
        0.9, 100, 200);
    assertEquals(1, r.size());
    assertEquals(Map.of("A", 4, "B", 4), r.getFirst().getKeyCount());
    assertTrue(r.getFirst().getKeyPercentile().isEmpty());
    assertEquals(100, r.getFirst().getKey());
    assertEquals(200, r.getFirst().getTail());
  }

  @Test
  void countResultExactlyFiveBucketsComputesPercentile() {
    List<StackedColumn> r = PercentileUtil.buildCountResult(
        buckets(Map.of("A", 1), Map.of("A", 2), Map.of("A", 3), Map.of("A", 4), Map.of("A", 5)),
        0.5, 0, 10);
    assertEquals(3.0, r.getFirst().getKeyPercentile().get("A"));
    assertTrue(r.getFirst().getKeyCount().isEmpty());
  }

  @Test
  void countResultKeyMissingInBucketCountsAsZero() {
    List<StackedColumn> r50 = PercentileUtil.buildCountResult(
        buckets(Map.of("A", 4), Map.of("B", 1), Map.of("B", 1), Map.of("B", 1), Map.of("B", 1), Map.of("B", 1)),
        0.5, 0, 10);
    assertEquals(0.0, r50.getFirst().getKeyPercentile().get("A"));   // [0,0,0,0,0,4] -> sorted[2]
    assertEquals(1.0, r50.getFirst().getKeyPercentile().get("B"));   // [0,1,1,1,1,1] -> sorted[2]

    List<StackedColumn> r99 = PercentileUtil.buildCountResult(
        buckets(Map.of("A", 4), Map.of("B", 1), Map.of("B", 1), Map.of("B", 1), Map.of("B", 1), Map.of("B", 1)),
        0.99, 0, 10);
    assertEquals(4.0, r99.getFirst().getKeyPercentile().get("A"));
  }
}
