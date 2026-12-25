package ru.dimension.db.storage.bdb.impl;

import com.sleepycat.persist.EntityStore;
import com.sleepycat.persist.PrimaryIndex;
import java.io.IOException;
import lombok.extern.log4j.Log4j2;
import org.xerial.snappy.Snappy;
import ru.dimension.db.metadata.CompressType;
import ru.dimension.db.storage.HistogramDAO;
import ru.dimension.db.storage.bdb.QueryBdbApi;
import ru.dimension.db.storage.bdb.entity.ColumnKey;
import ru.dimension.db.storage.bdb.entity.column.HColumn;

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
    HColumn existing = this.primaryIndex.get(key);
    if (existing != null) {
      if (!histogramColumnEquals(existing, hColumn)) {
        throw new IllegalStateException(
            "Histogram block already exists with different data: tableId=" + key.getTableId()
                + ", blockId=" + key.getBlockId() + ", colId=" + key.getColId());
      }
      return;
    }
    if (!this.primaryIndex.putNoOverwrite(hColumn)) {
      throw new IllegalStateException(
          "Histogram block already exists: tableId=" + key.getTableId()
              + ", blockId=" + key.getBlockId() + ", colId=" + key.getColId());
    }
  }

  private static boolean histogramColumnEquals(HColumn a, HColumn b) {
    return a.getCompressionType() == b.getCompressionType()
        && java.util.Arrays.deepEquals(a.getData(), b.getData())
        && java.util.Arrays.equals(a.getKeysCompressed(), b.getKeysCompressed())
        && java.util.Arrays.equals(a.getValuesCompressed(), b.getValuesCompressed());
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

      int[][] data = new int[2][keys.length];
      data[0] = keys;
      data[1] = Snappy.uncompressIntArray(hColumn.getValuesCompressed());

      return data;
    } catch (Exception e) {
      throw new IllegalStateException(
          "Failed to read histogram block for t::b::c -> "
              + tableId + "::" + blockId + "::" + colId, e);
    }
  }
}
