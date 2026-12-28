package ru.dimension.db.storage.bdb.impl;

import com.sleepycat.persist.EntityStore;
import com.sleepycat.persist.PrimaryIndex;
import java.io.IOException;
import java.util.Arrays;
import lombok.extern.log4j.Log4j2;
import org.xerial.snappy.Snappy;
import ru.dimension.db.metadata.CompressType;
import ru.dimension.db.storage.HistogramDAO;
import ru.dimension.db.storage.bdb.QueryBdbApi;
import ru.dimension.db.storage.bdb.entity.ColumnKey;
import ru.dimension.db.storage.bdb.entity.column.HColumn;

/**
 * HISTOGRAM blocks follow the same duplicate-blockId policy as {@link RawBdbImpl}: identical
 * content is an idempotent no-op; different content of the same block is merged through
 * {@link #merge} (the caller supplies the row count of the existing block, which cannot be
 * derived from a run-length encoded histogram alone).
 */
@Log4j2
public class HistogramBdbImpl extends QueryBdbApi implements HistogramDAO {

  private final PrimaryIndex<ColumnKey, HColumn> primaryIndex;

  public HistogramBdbImpl(EntityStore store) {
    this.primaryIndex = store.getPrimaryIndex(ColumnKey.class, HColumn.class);
  }

  @Override
  public void put(byte tableId,
                  long blockId,
                  int colId,
                  int[][] data) {
    putColumn(new HColumn(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build(),
                          CompressType.NONE, data, null, null));
  }

  private void putColumn(HColumn hColumn) {
    ColumnKey key = hColumn.getColumnKey();
    if (this.primaryIndex.putNoOverwrite(hColumn)) {
      return;
    }
    HColumn existing = this.primaryIndex.get(key);
    if (existing == null) {
      throw new IllegalStateException(
          "Histogram block already exists but cannot be read: " + key);
    }
    if (!histogramColumnEquals(existing, hColumn)) {
      // A different histogram for the same block must go through merge(...): the DAO cannot
      // know the row count of the existing block and therefore cannot shift the run indices.
      throw new IllegalStateException(
          "Histogram block already exists with different data (use merge to append a batch): "
              + key);
    }
    // identical content: idempotent no-op
  }

  @Override
  public void merge(byte tableId,
                    long blockId,
                    int colId,
                    int[] indices,
                    int[] values,
                    int existingRowCount,
                    boolean compression) {
    if (indices.length != values.length) {
      throw new IllegalArgumentException("Histogram indices/values length mismatch for " + tableId
                                             + "::" + blockId + "::" + colId);
    }
    ColumnKey key = ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build();
    HColumn existing = this.primaryIndex.get(key);

    int[] shiftedIndices = new int[indices.length];
    for (int i = 0; i < indices.length; i++) {
      shiftedIndices[i] = Math.addExact(indices[i], existingRowCount);
    }

    int[] mergedIndices;
    int[] mergedValues;
    if (existing == null) {
      mergedIndices = shiftedIndices;
      mergedValues = Arrays.copyOf(values, values.length);
    } else {
      int[][] existingRuns = get(tableId, blockId, colId);
      mergedIndices = Arrays.copyOf(existingRuns[0], existingRuns[0].length + shiftedIndices.length);
      mergedValues = Arrays.copyOf(existingRuns[1], existingRuns[1].length + values.length);
      System.arraycopy(shiftedIndices, 0, mergedIndices, existingRuns[0].length, shiftedIndices.length);
      System.arraycopy(values, 0, mergedValues, existingRuns[1].length, values.length);
    }

    CompressType type = compression ? CompressType.INT : CompressType.NONE;
    HColumn merged;
    try {
      merged = new HColumn(key, type, null,
                           compression ? Snappy.compress(mergedIndices) : null,
                           compression ? Snappy.compress(mergedValues) : null);
      if (!compression) {
        merged.setData(new int[][]{mergedIndices, mergedValues});
      }
    } catch (IOException e) {
      throw new RuntimeException("Failed to compress merged histogram block " + key, e);
    }
    this.primaryIndex.put(merged);
  }

  private static boolean histogramColumnEquals(HColumn a, HColumn b) {
    return a.getCompressionType() == b.getCompressionType()
        && Arrays.deepEquals(a.getData(), b.getData())
        && Arrays.equals(a.getKeysCompressed(), b.getKeysCompressed())
        && Arrays.equals(a.getValuesCompressed(), b.getValuesCompressed());
  }

  @Override
  public void putCompressed(byte tableId,
                            long blockId,
                            int colId,
                            int[][] data) {
    try {
      putColumn(new HColumn(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build(),
                            CompressType.INT, null, Snappy.compress(data[0]), Snappy.compress(data[1])));
    } catch (IOException e) {
      log.catching(e);
      throw new RuntimeException(e);
    }
  }

  @Override
  public void putCompressedKeysValues(byte tableId,
                                      long blockId,
                                      int colId,
                                      int[] keys,
                                      int[] values) {
    try {
      putColumn(new HColumn(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build(),
                            CompressType.INT, null, Snappy.compress(keys), Snappy.compress(values)));
    } catch (IOException e) {
      log.catching(e);
      throw new RuntimeException(e);
    }
  }

  @Override
  public int[][] get(byte tableId,
                     long blockId,
                     int colId) {
    HColumn hColumn = this.primaryIndex.get(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build());

    if (hColumn == null) {
      throw new IllegalStateException(
          "No histogram block found for t::b::c -> " + tableId + "::" + blockId + "::" + colId);
    }

    if (isNotBlockCompressed(hColumn)) {
      return hColumn.getData();
    }

    try {
      int[] keys = Snappy.uncompressIntArray(hColumn.getKeysCompressed());
      int[] values = Snappy.uncompressIntArray(hColumn.getValuesCompressed());
      return new int[][]{keys, values};
    } catch (Exception e) {
      throw new IllegalStateException(
          "Failed to read histogram block for t::b::c -> "
              + tableId + "::" + blockId + "::" + colId, e);
    }
  }
}
