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
 * Review P0/P1: EnumDAO and HistogramDAO block writes must detect duplicates
 * instead of silently overwriting, and reads of missing blocks must fail
 * with a clear message instead of empty arrays / NPEs downstream.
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
  public void duplicateEnumBlockWithDifferentDataThrows() throws Exception {
    enumDao.putEColumn((byte) 1, 10L, 5, new int[]{7, 8}, new byte[]{0, 1}, false);

    assertThrows(IllegalStateException.class, () ->
        enumDao.putEColumn((byte) 1, 10L, 5, new int[]{9, 9}, new byte[]{1, 1}, false));

    // Old data must remain intact after the rejected write
    EColumn kept = enumDao.getEColumnValues((byte) 1, 10L, 5);
    assertArrayEquals(new int[]{7, 8}, kept.getValues());
    assertArrayEquals(new byte[]{0, 1}, kept.getDataByte());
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

    assertThrows(IllegalStateException.class, () ->
        histogramDao.put((byte) 2, 20L, 6, new int[][]{{1, 5}, {99, 99}}));

    assertThrows(IllegalStateException.class, () ->
        histogramDao.putCompressedKeysValues((byte) 2, 20L, 6, new int[]{1}, new int[]{42}));

    // Old data must remain intact after the rejected writes
    assertArrayEquals(new int[][]{{1, 5}, {10, 20}}, histogramDao.get((byte) 2, 20L, 6));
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
