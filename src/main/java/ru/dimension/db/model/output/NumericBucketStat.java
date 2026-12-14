package ru.dimension.db.model.output;

public record NumericBucketStat(long bucketStart,
                                long bucketEnd,
                                long count,
                                double sum,
                                double min,
                                double max,
                                double avg,
                                double[] percentiles) {

  public boolean isEmpty() {
    return count == 0;
  }
}
