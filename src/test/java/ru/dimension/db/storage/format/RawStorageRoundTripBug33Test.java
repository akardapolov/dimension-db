package ru.dimension.db.storage.format;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.dimension.db.backend.BerkleyDB;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CSType;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.model.profile.cstype.SType;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.service.mapping.Mapper;
import ru.dimension.db.service.store.UStore;
import ru.dimension.db.storage.Converter;
import ru.dimension.db.storage.DimensionDAO;
import ru.dimension.db.storage.bdb.impl.RawBdbImpl;
import ru.dimension.db.storage.format.read.RawStorageReader;
import ru.dimension.db.storage.format.write.RawStorageWriter;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;

/**
 * Bugs 33/34: writer and reader must agree on CType detection, and compressed /
 * uncompressed paths must convert values (incl. nulls) identically.
 */
public class RawStorageRoundTripBug33Test {

  private BerkleyDB bdb;
  private RawBdbImpl raw;
  private long nextBlockId = 1;

  private StorageContext ctx(boolean compression, long blockId) {
    DimensionDAO fakeDao = new ru.dimension.db.common.FakeDimensionDao();
    return StorageContext.builder()
        .tableId((byte) 1)
        .blockId(blockId)
        .timestamps(new long[0])
        .rawDAO(raw)
        .converter(new Converter(fakeDao))
        .compressionEnabled(compression)
        .build();
  }

  @BeforeEach
  public void setUp() throws Exception {
    String dir = Files.createTempDirectory("dimension-bug33").toString();
    bdb = new BerkleyDB(dir, true);
    raw = new RawBdbImpl(bdb.getStore());
    DimensionDAO fakeDao = new ru.dimension.db.common.FakeDimensionDao();
  }

  private static CProfile profile(String dbType, DataType dType, CType cType) {
    CProfile built = CProfile.builder()
        .colId(2)
        .colName("c")
        .colDbTypeName(dbType)
        .csType(CSType.builder().sType(SType.RAW).dType(dType).build())
        .build();
    return built.toBuilder()
        .csType(built.getCsType().toBuilder()
            .cType(cType != null ? cType : ru.dimension.db.service.mapping.Mapper.isCType(built))
            .build())
        .build();
  }

  private void roundTrip(CProfile cProfile, List<Object> values, String[] expected, boolean compression) {
    UStore uStore = new UStore(new Converter(new ru.dimension.db.common.FakeDimensionDao()));
    uStore.addColumn(cProfile, SType.RAW);
    for (int i = 0; i < values.size(); i++) {
      uStore.add(cProfile, i, values.get(i));
    }
    StorageContext context = ctx(compression, nextBlockId++);
    new RawStorageWriter().storeData(context, uStore, cProfile);
    String[] result = new RawStorageReader().getStringValues(context, cProfile);
    assertArrayEquals(expected, result,
        () -> cProfile.getColDbTypeName() + " compression=" + compression);
  }

  @Test
  public void intColumnWithNullsUncompressedAndCompressed() {
    String[] expected = {"1", "", "3"};
    roundTrip(profile("INT", DataType.INT, CType.INT), Arrays.asList(1, null, 3), expected, false);
    roundTrip(profile("INT", DataType.INT, CType.INT), Arrays.asList(1, null, 3), expected, true);
  }

  @Test
  public void longColumnWithNulls() {
    String[] expected = {"10", "", "30"};
    roundTrip(profile("BIGINT", DataType.BIGINT, CType.LONG), Arrays.asList(10L, null, 30L), expected, false);
    roundTrip(profile("BIGINT", DataType.BIGINT, CType.LONG), Arrays.asList(10L, null, 30L), expected, true);
  }

  @Test
  public void doubleColumnWithNumbersNotOnlyDouble() {
    String[] expectedDouble = {"1.5", "", "2.5"};
    roundTrip(profile("DOUBLE", DataType.DOUBLE, CType.DOUBLE), Arrays.asList(1.5d, null, 2.5d), expectedDouble, false);
    roundTrip(profile("DOUBLE", DataType.DOUBLE, CType.DOUBLE), Arrays.asList(1.5d, null, 2.5d), expectedDouble, true);

    String[] expectedMixed = {"3.25", "", "0.5", "7.0"};
    List<Object> mixed = Arrays.asList(new BigDecimal("3.25"), null, 0.5f, 7L);
    roundTrip(profile("DOUBLE", DataType.DOUBLE, CType.DOUBLE), mixed, expectedMixed, false);
    roundTrip(profile("DOUBLE", DataType.DOUBLE, CType.DOUBLE), mixed, expectedMixed, true);
  }

  @Test
  public void stringColumnWithNulls() {
    String[] expected = {"a", "", "c"};
    roundTrip(profile("VARCHAR", DataType.VARCHAR, CType.STRING), Arrays.asList("a", null, "c"), expected, false);
    roundTrip(profile("VARCHAR", DataType.VARCHAR, CType.STRING), Arrays.asList("a", null, "c"), expected, true);
  }

  @Test
  public void parameterizedRoundTripOverDataTypesWithNulls() {
    long ts1 = 1_700_000_000_000L;
    long ts2 = 1_700_086_400_000L;
    record Case(String dbType, DataType dType, List<Object> values, String[] expected) {}
    List<Case> cases = List.of(
        new Case("INTEGER", DataType.INTEGER, Arrays.asList(1, null, 3), new String[]{"1", "", "3"}),
        new Case("BIGINT", DataType.BIGINT, Arrays.asList(10L, null, 30L), new String[]{"10", "", "30"}),
        new Case("DOUBLE", DataType.DOUBLE, Arrays.asList(1.5d, null, 2.5d), new String[]{"1.5", "", "2.5"}),
        new Case("REAL", DataType.REAL, Arrays.asList(1.1f, null, 2.2f), new String[]{"1.1", "", "2.2"}),
        new Case("VARCHAR", DataType.VARCHAR, Arrays.asList("a", null, "c"), new String[]{"a", "", "c"}),
        new Case("TIMESTAMP", DataType.TIMESTAMP, Arrays.asList(ts1, null, ts2),
            new String[]{ru.dimension.db.util.DateHelper.format(ts1), "", ru.dimension.db.util.DateHelper.format(ts2)}));

    for (Case c : cases) {
      roundTrip(profile(c.dbType(), c.dType(), null), c.values(), c.expected(), false);
      roundTrip(profile(c.dbType(), c.dType(), null), c.values(), c.expected(), true);
    }
  }

  @Test
  public void floatColumnWithNulls() {
    String[] expected = {"1.1", "", "2.2"};
    roundTrip(profile("REAL", DataType.REAL, CType.FLOAT), Arrays.asList(1.1f, null, 2.2f), expected, false);
    roundTrip(profile("REAL", DataType.REAL, CType.FLOAT), Arrays.asList(1.1f, null, 2.2f), expected, true);
  }

  @Test
  public void writerAndReaderUseSameCTypeDetection() {
    CProfile p = profile("DOUBLE PRECISION", DataType.DOUBLE_PRECISION, null);
    UStore uStore = new UStore(new Converter(new ru.dimension.db.common.FakeDimensionDao()));
    uStore.addColumn(p, SType.RAW);
    uStore.add(p, 0, 4.5d);
    StorageContext context = ctx(false, nextBlockId++);
    new RawStorageWriter().storeData(context, uStore, p);
    String[] result = new RawStorageReader().getStringValues(context, p);
    assertArrayEquals(new String[]{"4.5"}, result);
  }

  @Test
  public void timestampColumnAfter2038NotCorrupted() {
    long millis = 4102444800000L; // 2100-01-01T00:00:00Z
    CProfile p = profile("TIMESTAMP", DataType.TIMESTAMP, CType.LONG);
    UStore uStore = new UStore(new Converter(new ru.dimension.db.common.FakeDimensionDao()));
    uStore.addColumn(p, SType.RAW);
    uStore.add(p, 0, millis);
    StorageContext context = ctx(false, nextBlockId++);
    new RawStorageWriter().storeData(context, uStore, p);
    String[] result = new RawStorageReader().getStringValues(context, p);
    org.junit.jupiter.api.Assertions.assertTrue(result[0].contains("2100"), result[0]);
  }
}
