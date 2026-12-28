package ru.dimension.db.storage;

public interface HistogramDAO {

  void put(byte tableId,
           long blockId,
           int colId,
           int[][] data);

  void putCompressed(byte tableId,
                     long blockId,
                     int colId,
                     int[][] data);

  void putCompressedKeysValues(byte tableId,
                               long blockId,
                               int colId,
                               int[] keys,
                               int[] values);

  int[][] get(byte tableId,
              long blockId,
              int colId);

  /**
   * Appends the runs of a new batch to a block that already exists ({@code existingRowCount}
   * rows are already stored in it). {@code indices} are relative to the new batch and are
   * shifted by {@code existingRowCount}; when the block does not hold this column yet the
   * shifted runs are written as is.
   */
  default void merge(byte tableId,
                     long blockId,
                     int colId,
                     int[] indices,
                     int[] values,
                     int existingRowCount,
                     boolean compression) {
    throw new UnsupportedOperationException("Histogram merge is not supported by this backend");
  }
}
