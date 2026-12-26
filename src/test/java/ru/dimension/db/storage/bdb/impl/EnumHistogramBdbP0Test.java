package ru.dimension.db.storage.bdb.impl;

import java.nio.file.Files;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.dimension.db.backend.BerkleyDB;
import ru.dimension.db.metadata.CompressType;
import ru.dimension.db.storage.bdb.entity.column.EColumn;
import ru.dimension.db.storage.bdb.entity.column.HColumn;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Duplicate blockId policy (same as RawBdbImpl): identical content is an idempotent no-op,
 * different content is merged instead of failing half-way through a block. Reads of missing
 * blocks fail with a clear message instead of empty arrays / NPEs downstream.
 */
public class EnumHistogramBdbP0Test {

  private BerkleyDB bdb;
  private EnumBdbImpl enumDao;
  private HistogramBdbImpl histogramDao;

  @BeforeEach
  public void setUp() throws Exception {
    bdb = new BerkleyDB(Files.createTempDirectory("dimension-enum-hist-p0").toString(), true);
    enumDao = new EnumBdbImpl(bdb.getStore());
    histogramDao = new HistogramBdbImpl(bdb.getStore());
  }

  @AfterEach
  public void tearDown() throws Exception {
    bdb.removeDirectory();
  }

  @Test
  public void duplicateEnumBlockWithDifferentDataMerges() throws Exception {
    byte c0 = Byte.MIN_VALUE;
    byte c1 = (byte) (Byte.MIN_VALUE + 1);
    enumDao.putEColumn((byte) 1, 10L, 5, new int[]{7, 8}, new byte[]{c0, c1}, false);

    // codes are relative to Byte.MIN_VALUE: existing data decodes to [7, 8], fresh to [9, 8]
    enumDao.putEColumn((byte) 1, 10L, 5, new int[]{9, 8}, new byte[]{c0, c1}, false);

    EColumn merged = enumDao.getEColumnValues((byte) 1, 10L, 5);
    assertArrayEquals(new int[]{7, 8, 9}, merged.getValues());
    byte c2 = (byte) (Byte.MIN_VALUE + 2);
    assertArrayEquals(new byte[]{c0, c1, c2, c1}, merged.getDataByte());
  }

  @Test
  public void identicalEnumBlockRewriteIsIdempotent() throws Exception {
    enumDao.putEColumn((byte) 1, 11L, 5, new int[]{7, 8}, new byte[]{0, 1}, false);
    EColumn same = enumDao.putEColumn((byte) 1, 11L, 5, new int[]{7, 8}, new byte[]{0, 1}, false);
    assertEquals(CompressType.NONE, same.getCompressionType());
  }

  @Test
  public void duplicateHistogramBlockWithDifferentDataThrows() {
    histogramDao.put((byte) 2, 20L, 6, new int[][]{{1, 5}, {10, 20}});

    // the DAO cannot shift run indices without the row count of the existing block
    assertThrows(IllegalStateException.class, () ->
        histogramDao.put((byte) 2, 20L, 6, new int[][]{{1, 5}, {99, 99}}));

    assertThrows(IllegalStateException.class, () ->
        histogramDao.putCompressedKeysValues((byte) 2, 20L, 6, new int[]{1}, new int[]{42}));

    // Old data must remain intact after the rejected writes
    assertArrayEquals(new int[][]{{1, 5}, {10, 20}}, histogramDao.get((byte) 2, 20L, 6));
  }

  @Test
  public void histogramMergeShiftsFreshRunsByExistingRowCount() {
    histogramDao.putCompressedKeysValues((byte) 4, 40L, 6, new int[]{0, 3}, new int[]{10, 20});
    // second batch of the same block: 7 rows already stored, new runs start at row 0 and 2
    histogramDao.merge((byte) 4, 40L, 6, new int[]{0, 2}, new int[]{20, 30}, 7, true);
    assertArrayEquals(new int[][]{{0, 3, 7, 9}, {10, 20, 20, 30}}, histogramDao.get((byte) 4, 40L, 6));

    // column not yet part of the block: shifted runs are written as is
    histogramDao.merge((byte) 4, 40L, 9, new int[]{0, 1}, new int[]{1, 2}, 7, false);
    assertArrayEquals(new int[][]{{7, 8}, {1, 2}}, histogramDao.get((byte) 4, 40L, 9));
  }

  @Test
  public void identicalHistogramBlockRewriteIsIdempotent() {
    histogramDao.put((byte) 2, 21L, 6, new int[][]{{1, 5}, {10, 20}});
    histogramDao.put((byte) 2, 21L, 6, new int[][]{{1, 5}, {10, 20}});
    assertArrayEquals(new int[][]{{1, 5}, {10, 20}}, histogramDao.get((byte) 2, 21L, 6));
  }

  @Test
  public void compressedHistogramDuplicateThrowsAndRoundTrips() {
    histogramDao.putCompressed((byte) 3, 30L, 7, new int[][]{{2, 9}, {5, 15}});
    assertThrows(IllegalStateException.class, () ->
        histogramDao.putCompressed((byte) 3, 30L, 7, new int[][]{{2, 9}, {7, 7}}));

    int[][] restored = histogramDao.get((byte) 3, 30L, 7);
    assertArrayEquals(new int[]{2, 9}, restored[0]);
    assertArrayEquals(new int[]{5, 15}, restored[1]);
  }

  @Test
  public void missingEnumBlockThrowsWithContext() {
    IllegalStateException ex = assertThrows(IllegalStateException.class,
        () -> enumDao.getEColumnValues((byte) 9, 99L, 9));
    org.junit.jupiter.api.Assertions.assertTrue(ex.getMessage().contains("9::99::9"));
  }

  @Test
  public void missingHistogramBlockThrowsWithContext() {
    IllegalStateException ex = assertThrows(IllegalStateException.class,
        () -> histogramDao.get((byte) 9, 99L, 9));
    org.junit.jupiter.api.Assertions.assertTrue(ex.getMessage().contains("9::99::9"));
  }

  @Test
  public void hColumnEntityStillConstructibleForTests() {
    // sanity: entity shape unchanged
    new HColumn();
    new EColumn();
  }
}
