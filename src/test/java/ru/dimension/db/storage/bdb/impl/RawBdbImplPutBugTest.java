package ru.dimension.db.storage.bdb.impl;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.dimension.db.backend.BerkleyDB;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.storage.bdb.entity.Metadata;
import ru.dimension.db.storage.bdb.entity.MetadataKey;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Duplicate blockId writes must merge instead of silently losing the second batch.
 * String lengths are stored in code points; decoding must respect surrogate pairs.
 * Unknown CType in compressed map write must fail loudly, not skip the column.
 */
public class RawBdbImplPutBugTest {

  private BerkleyDB bdb;
  private RawBdbImpl raw;

  @BeforeEach
  public void setUp() throws Exception {
    String dir = java.nio.file.Files.createTempDirectory("dimension-bug56").toString();
    bdb = new BerkleyDB(dir, true);
    raw = new RawBdbImpl(bdb.getStore());
  }

  @AfterEach
  public void tearDown() throws Exception {
    bdb.removeDirectory();
  }

  @Test
  public void duplicateColumnBlockIdMergesData() {
    // Two batches starting with the same timestamp must MERGE into one block,
    // not lose the second batch (and not fail the load).
    raw.putByte((byte) 1, 100L, new int[]{5}, new byte[][]{{1, 2, 3}});
    raw.putByte((byte) 1, 100L, new int[]{5}, new byte[][]{{4, 5}});
    assertArrayEquals(new byte[]{1, 2, 3, 4, 5}, raw.getRawByte((byte) 1, 100L, 5));

    raw.putInt((byte) 1, 101L, new int[]{5}, new int[][]{{1, 2}});
    raw.putInt((byte) 1, 101L, new int[]{5}, new int[][]{{3}});
    assertArrayEquals(new int[]{1, 2, 3}, raw.getRawInt((byte) 1, 101L, 5));

    raw.putLong((byte) 1, 103L, new int[]{5}, new long[][]{{10, 20}});
    raw.putLong((byte) 1, 103L, new int[]{5}, new long[][]{{30}});
    assertArrayEquals(new long[]{10, 20, 30}, raw.getRawLong((byte) 1, 103L, 5));

    raw.putFloat((byte) 1, 104L, new int[]{5}, new float[][]{{1.5f, 2.5f}});
    raw.putFloat((byte) 1, 104L, new int[]{5}, new float[][]{{3.5f}});
    assertArrayEquals(new float[]{1.5f, 2.5f, 3.5f}, raw.getRawFloat((byte) 1, 104L, 5));

    raw.putDouble((byte) 1, 105L, new int[]{5}, new double[][]{{1.5d, 2.5d}});
    raw.putDouble((byte) 1, 105L, new int[]{5}, new double[][]{{3.5d}});
    assertArrayEquals(new double[]{1.5d, 2.5d, 3.5d}, raw.getRawDouble((byte) 1, 105L, 5));

    raw.putString((byte) 1, 102L, new int[]{5}, new String[][]{{"a", "b"}});
    raw.putString((byte) 1, 102L, new int[]{5}, new String[][]{{"c"}});
    assertArrayEquals(new String[]{"a", "b", "c"}, raw.getRawString((byte) 1, 102L, 5));

    raw.putEnum((byte) 1, 106L, new int[]{5}, new byte[][]{{1, 2}});
    raw.putEnum((byte) 1, 106L, new int[]{5}, new byte[][]{{2}});
    assertArrayEquals(new byte[]{1, 2, 2}, raw.getRawByte((byte) 1, 106L, 5));
  }

  @Test
  public void duplicateCompressedColumnMergesData() throws Exception {
    raw.putCompressed((byte) 4, 400L,
        java.util.Collections.emptyList(), java.util.Collections.emptyList(),
        java.util.Collections.emptyList(), java.util.Collections.emptyList(),
        java.util.Collections.emptyList(), java.util.Collections.emptyList(),
        java.util.Collections.emptyList(), java.util.Collections.emptyList(),
        java.util.Collections.emptyList(), java.util.Collections.emptyList(),
        List.of(9), List.of(new ArrayList<>(List.of("a", "b"))));

    raw.putCompressed((byte) 4, 400L,
        java.util.Collections.emptyList(), java.util.Collections.emptyList(),
        java.util.Collections.emptyList(), java.util.Collections.emptyList(),
        java.util.Collections.emptyList(), java.util.Collections.emptyList(),
        java.util.Collections.emptyList(), java.util.Collections.emptyList(),
        java.util.Collections.emptyList(), java.util.Collections.emptyList(),
        List.of(9), List.of(new ArrayList<>(List.of("c"))));

    assertArrayEquals(new String[]{"a", "b", "c"}, raw.getRawString((byte) 4, 400L, 9));
  }

  @Test
  public void duplicateCompressedMapColumnMergesData() {
    Map<CType, Map<Integer, List<Object>>> data = new LinkedHashMap<>();
    data.put(CType.INT, Map.of(7, new ArrayList<>(List.of(1, 2, 3))));
    raw.putCompressed((byte) 5, 500L, data);

    Map<CType, Map<Integer, List<Object>>> more = new LinkedHashMap<>();
    more.put(CType.INT, Map.of(7, new ArrayList<>(List.of(4, 5))));
    raw.putCompressed((byte) 5, 500L, more);

    assertArrayEquals(new int[]{1, 2, 3, 4, 5}, raw.getRawInt((byte) 5, 500L, 7));
  }

  @Test
  public void duplicateMetadataMergesColumnLists() {
    raw.putMetadata((byte) 1, 200L, new byte[]{2}, new int[]{5}, new int[]{}, new int[]{});
    // Same content re-put is a tolerated idempotent no-op
    raw.putMetadata((byte) 1, 200L, new byte[]{2}, new int[]{5}, new int[]{}, new int[]{});
    // A second batch with extra columns extends the block header
    raw.putMetadata((byte) 1, 200L, new byte[]{2, 6}, new int[]{5, 8}, new int[]{3}, new int[]{4});

    Metadata merged = raw.getMetadata(
        MetadataKey.builder().tableId((byte) 1).blockId(200L).build());
    assertArrayEquals(new int[]{5, 8}, merged.getRawColIds());
    assertArrayEquals(new byte[]{2, 6}, merged.getRawCTypeKeys());
    assertArrayEquals(new int[]{3}, merged.getEnumColIds());
    assertArrayEquals(new int[]{4}, merged.getHistogramColIds());
  }

  @Test
  public void rawStringSurvivesEmojiAndOtherNonBmpCharacters() throws Exception {
    List<Integer> tsMapping = new ArrayList<>();
    List<List<Long>> tsData = new ArrayList<>();
    List<Integer> intMapping = new ArrayList<>();
    List<List<Integer>> intData = new ArrayList<>();
    List<Integer> longMapping = new ArrayList<>();
    List<List<Long>> longData = new ArrayList<>();
    List<Integer> floatMapping = new ArrayList<>();
    List<List<Float>> floatData = new ArrayList<>();
    List<Integer> doubleMapping = new ArrayList<>();
    List<List<Double>> doubleData = new ArrayList<>();
    List<Integer> stringMapping = new ArrayList<>(List.of(9));
    List<List<String>> stringData = new ArrayList<>(List.of(new ArrayList<>(List.of("a😀b", "😉", "plain"))));

    raw.putCompressed((byte) 2, 300L, tsMapping, tsData, intMapping, intData, longMapping, longData,
        floatMapping, floatData, doubleMapping, doubleData, stringMapping, stringData);

    String[] result = raw.getRawString((byte) 2, 300L, 9);
    assertArrayEquals(new String[]{"a😀b", "😉", "plain"}, result);
  }

}
