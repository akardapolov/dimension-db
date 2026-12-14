package ru.dimension.db.util;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import ru.dimension.db.model.output.NumericBucketStat;

class NumericBucketAggregatorTest {

  @Test
  void oneToTwenty() {
    NumericBucketAggregator aggregator = new NumericBucketAggregator(0, 1000, 1000,
                                                                    new double[]{0.5, 0.9, 0.95, 0.99});
    for (int i = 1; i <= 20; i++) {
      aggregator.accept(i, i);
    }

    NumericBucketStat stat = aggregator.finish().getFirst();

    assertEquals(20, stat.count());
    assertEquals(10.5, stat.avg(), 1e-9);
    assertEquals(210.0, stat.sum(), 1e-9);
    assertEquals(1.0, stat.min(), 1e-9);
    assertEquals(20.0, stat.max(), 1e-9);
    assertArrayEquals(new double[]{10, 18, 19, 20}, stat.percentiles(), 1e-9);
  }

  @Test
  void emptyBucketIsNanNotZero() {
    NumericBucketAggregator aggregator = new NumericBucketAggregator(0, 2000, 1000, new double[]{0.5});
    aggregator.accept(1500, 7);

    List<NumericBucketStat> result = aggregator.finish();

    assertEquals(2, result.size());
    assertTrue(result.get(0).isEmpty());
    assertTrue(Double.isNaN(result.get(0).avg()));
    assertTrue(Double.isNaN(result.get(0).min()));
    assertTrue(Double.isNaN(result.get(0).max()));
    assertTrue(Double.isNaN(result.get(0).percentiles()[0]));
    assertEquals(7.0, result.get(1).percentiles()[0], 1e-9);
  }

  @Test
  void bucketBoundaryAndPartialLast() {
    NumericBucketAggregator aggregator = new NumericBucketAggregator(0, 2500, 1000, new double[]{0.5});
    aggregator.accept(999, 1);
    aggregator.accept(1000, 2);
    aggregator.accept(2499, 3);
    aggregator.accept(2500, 99);

    List<NumericBucketStat> result = aggregator.finish();

    assertEquals(3, result.size());
    assertEquals(1000, result.get(0).bucketEnd());
    assertEquals(1, result.get(0).count());
    assertEquals(1, result.get(1).count());
    assertEquals(2500, result.get(2).bucketEnd());
    assertEquals(1, result.get(2).count());
  }

  @Test
  void nanValuesAreIgnored() {
    NumericBucketAggregator aggregator = new NumericBucketAggregator(0, 1000, 1000, new double[]{0.5});
    aggregator.accept(100, Double.NaN);
    aggregator.accept(200, 5);

    NumericBucketStat stat = aggregator.finish().getFirst();

    assertEquals(1, stat.count());
    assertEquals(5.0, stat.sum(), 1e-9);
  }

  @Test
  void rejectsInvalidArguments() {
    assertThrows(IllegalArgumentException.class,
                 () -> new NumericBucketAggregator(100, 100, 10, new double[]{0.5}));
    assertThrows(IllegalArgumentException.class,
                 () -> new NumericBucketAggregator(0, 100, 0, new double[]{0.5}));
    assertThrows(IllegalArgumentException.class,
                 () -> new NumericBucketAggregator(0, 100, 10, new double[]{0.0}));
    assertThrows(IllegalArgumentException.class,
                 () -> new NumericBucketAggregator(0, 100, 10, new double[]{1.5}));
    assertThrows(IllegalArgumentException.class,
                 () -> new NumericBucketAggregator(0, 100, 10, null));
    assertThrows(IllegalArgumentException.class,
                 () -> new NumericBucketAggregator(0, (long) NumericBucketAggregator.MAX_BUCKETS * 10 + 10,
                                                   10, new double[]{0.5}));
  }
}
