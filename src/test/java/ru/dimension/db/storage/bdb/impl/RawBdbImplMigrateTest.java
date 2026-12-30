package ru.dimension.db.storage.bdb.impl;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.dimension.db.backend.BerkleyDB;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.service.mapping.Mapper;
import ru.dimension.db.storage.bdb.entity.Metadata;
import ru.dimension.db.storage.bdb.entity.MetadataKey;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * INT → DOUBLE block migration of legacy NUMBER/INT columns:
 * value-exact conversion with null sentinel mapping, header key update,
 * idempotent re-run, recovery after a partial failure
 * (column already migrated, block header still INT) and missing columns.
 */
public class RawBdbImplMigrateTest {

  private BerkleyDB bdb;
  private RawBdbImpl raw;

  private static final byte TABLE_ID = (byte) 1;
  private static final int COL_ID = 5;

  @BeforeEach
  public void setUp() throws Exception {
    String dir = java.nio.file.Files.createTempDirectory("dimension-migrate").toString();
    bdb = new BerkleyDB(dir, true);
    raw = new RawBdbImpl(bdb.getStore());
  }

  @AfterEach
  public void tearDown() throws Exception {
    bdb.removeDirectory();
  }

  private void writeIntBlock(long blockId, int[] values) {
    raw.putMetadata(TABLE_ID, blockId,
                    new byte[]{CType.INT.getKey()},
                    new int[]{COL_ID}, new int[0], new int[0]);
    raw.putInt(TABLE_ID, blockId, new int[]{COL_ID}, new int[][]{values});
  }

  private Metadata blockHeader(long blockId) {
    return raw.getMetadata(MetadataKey.builder().tableId(TABLE_ID).blockId(blockId).build());
  }

  @Test
  public void migratesValuesAndHeaderKeys() {
    writeIntBlock(100L, new int[]{1, 2, Integer.MAX_VALUE, Mapper.INT_NULL, -7});

    int migrated = raw.migrateIntColumnsToDouble(TABLE_ID, Set.of(COL_ID));

    assertEquals(1, migrated);
    assertArrayEquals(new double[]{1.0, 2.0, Integer.MAX_VALUE, Mapper.DOUBLE_NULL, -7.0},
                      raw.getRawDouble(TABLE_ID, 100L, COL_ID));
    assertArrayEquals(new byte[]{CType.DOUBLE.getKey()}, blockHeader(100L).getRawCTypeKeys());
  }

  @Test
  public void migratesCompressedBlocks() {
    Map<CType, Map<Integer, List<Object>>> data = new LinkedHashMap<>();
    data.put(CType.INT, Map.of(COL_ID, new ArrayList<>(List.of(10, 20, Mapper.INT_NULL))));
    raw.putMetadata(TABLE_ID, 200L,
                    new byte[]{CType.INT.getKey()},
                    new int[]{COL_ID}, new int[0], new int[0]);
    raw.putCompressed(TABLE_ID, 200L, data);

    raw.migrateIntColumnsToDouble(TABLE_ID, Set.of(COL_ID));

    assertArrayEquals(new double[]{10.0, 20.0, Mapper.DOUBLE_NULL},
                      raw.getRawDouble(TABLE_ID, 200L, COL_ID));
  }

  @Test
  public void secondRunIsIdempotent() {
    writeIntBlock(101L, new int[]{5, 6});
    raw.migrateIntColumnsToDouble(TABLE_ID, Set.of(COL_ID));

    int remigrated = raw.migrateIntColumnsToDouble(TABLE_ID, Set.of(COL_ID));

    assertEquals(0, remigrated);
    assertArrayEquals(new double[]{5.0, 6.0}, raw.getRawDouble(TABLE_ID, 101L, COL_ID));
  }

  @Test
  public void recoversAfterPartialFailure() {
    raw.putMetadata(TABLE_ID, 102L,
                    new byte[]{CType.INT.getKey()},
                    new int[]{COL_ID}, new int[0], new int[0]);
    raw.putDouble(TABLE_ID, 102L, new int[]{COL_ID}, new double[][]{{7.0, 8.0}});

    int migrated = raw.migrateIntColumnsToDouble(TABLE_ID, Set.of(COL_ID));

    assertEquals(1, migrated);
    assertArrayEquals(new double[]{7.0, 8.0}, raw.getRawDouble(TABLE_ID, 102L, COL_ID));
    assertArrayEquals(new byte[]{CType.DOUBLE.getKey()}, blockHeader(102L).getRawCTypeKeys());
  }

  @Test
  public void missingColumnDoesNotFailMigration() {
    raw.putMetadata(TABLE_ID, 103L,
                    new byte[]{CType.INT.getKey()},
                    new int[]{COL_ID}, new int[0], new int[0]);

    int migrated = raw.migrateIntColumnsToDouble(TABLE_ID, Set.of(COL_ID));

    assertEquals(1, migrated);
    assertArrayEquals(new byte[]{CType.DOUBLE.getKey()}, blockHeader(103L).getRawCTypeKeys());
    assertEquals(0, raw.getRawDouble(TABLE_ID, 103L, COL_ID).length);
  }

  @Test
  public void untouchedColumnsKeepTheirEncoding() {
    raw.putMetadata(TABLE_ID, 104L,
                    new byte[]{CType.INT.getKey(), CType.LONG.getKey()},
                    new int[]{COL_ID, 6}, new int[0], new int[0]);
    raw.putInt(TABLE_ID, 104L, new int[]{COL_ID}, new int[][]{{1, 2}});
    raw.putLong(TABLE_ID, 104L, new int[]{6}, new long[][]{{42L}});

    raw.migrateIntColumnsToDouble(TABLE_ID, Set.of(COL_ID));

    assertEquals(42L, raw.getRawLong(TABLE_ID, 104L, 6)[0]);
    assertTrue(blockHeader(104L).getRawCTypeKeys()[1] == CType.LONG.getKey());
  }

  @Test
  public void enumColumnInSameBlockIsUntouched() {
    raw.putMetadata(TABLE_ID, 105L,
                    new byte[]{CType.INT.getKey()},
                    new int[]{COL_ID}, new int[]{7}, new int[0]);
    raw.putInt(TABLE_ID, 105L, new int[]{COL_ID}, new int[][]{{1, 2}});
    raw.putEnum(TABLE_ID, 105L, new int[]{7}, new byte[][]{{3, 4}});

    raw.migrateIntColumnsToDouble(TABLE_ID, Set.of(COL_ID));

    assertArrayEquals(new double[]{1.0, 2.0}, raw.getRawDouble(TABLE_ID, 105L, COL_ID));
    assertArrayEquals(new byte[]{3, 4}, raw.getRawByte(TABLE_ID, 105L, 7));
    assertEquals(7, blockHeader(105L).getEnumColIds()[0]);
  }

  @Test
  public void columnStoredAsEnumInAnotherBlockIsUntouched() {
    writeIntBlock(106L, new int[]{1, 2});
    raw.putMetadata(TABLE_ID, 107L,
                    new byte[0], new int[0], new int[]{COL_ID}, new int[0]);
    raw.putEnum(TABLE_ID, 107L, new int[]{COL_ID}, new byte[][]{{3, 4}});

    raw.migrateIntColumnsToDouble(TABLE_ID, Set.of(COL_ID));

    assertArrayEquals(new double[]{1.0, 2.0}, raw.getRawDouble(TABLE_ID, 106L, COL_ID));
    assertArrayEquals(new byte[]{3, 4}, raw.getRawByte(TABLE_ID, 107L, COL_ID));
    assertEquals(0, blockHeader(107L).getRawCTypeKeys().length);
  }
}
