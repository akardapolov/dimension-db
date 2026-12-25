package ru.dimension.db.service.store;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CSType;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.model.profile.cstype.SType;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.storage.Converter;
import ru.dimension.db.storage.DimensionDAO;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Bugs 2 and 3: ENUM overflow branch must preserve previously stored values
 * (decoded through the dictionary), and string conversion must go through
 * convertIntToRaw (dictionary lookup), not convertRawToInt (dictionary insert).
 */
public class UStoreOverflowBug2Test {

  private UStore uStore;
  private CProfile cProfile;

  @BeforeEach
  public void setUp() {
    DimensionDAO fakeDao = new FakeDimensionDao();
    uStore = new UStore(new Converter(fakeDao));
    cProfile = CProfile.builder()
        .colId(1)
        .colName("s")
        .colDbTypeName("VARCHAR")
        .csType(CSType.builder().sType(SType.ENUM).cType(CType.STRING).dType(DataType.VARCHAR).build())
        .build();
    uStore.addColumn(cProfile, SType.ENUM);
  }

  @Test
  public void overflowKeepsPreviousValues() {
    int total = 300; // > 256 distinct values -> overflow at the 257th distinct value
    for (int iR = 0; iR < total; iR++) {
      uStore.add(cProfile, iR, "v" + iR);
    }

    Map<Integer, SType> storageTypeMap = uStore.getStorageTypeMap();
    assertEquals(SType.RAW, storageTypeMap.get(1));

    List<Object> rawData = uStore.getRawDataMap().get(1);
    assertEquals(total, rawData.size());
    for (int iR = 0; iR < total; iR++) {
      assertEquals("v" + iR, rawData.get(iR), "Row " + iR);
    }
  }

  @Test
  public void convertIntToObjectReturnsStringForStringColumn() {
    // Decoding must return the dictionary string,
    // not insert/echo the dictionary id back.
    for (int iR = 0; iR < 260; iR++) {
      uStore.add(cProfile, iR, "s" + iR);
    }
    List<Object> rawData = uStore.getRawDataMap().get(1);
    assertEquals("s0", rawData.get(0));
    assertEquals("s259", rawData.get(259));
  }

  /** Overflow must keep original values for non-string columns too. */
  private void overflowFor(CProfile p, java.util.function.IntFunction<Object> valueOf,
                           java.util.function.Function<Object, Object> normalize) {
    ru.dimension.db.storage.Converter c = new Converter(new ru.dimension.db.common.FakeDimensionDao());
    UStore store = new UStore(c);
    store.addColumn(p, SType.ENUM);
    int total = 300;
    for (int iR = 0; iR < total; iR++) {
      store.add(p, iR, valueOf.apply(iR));
    }
    assertEquals(SType.RAW, store.getStorageTypeMap().get(p.getColId()));
    List<Object> rawData = store.getRawDataMap().get(p.getColId());
    assertEquals(total, rawData.size());
    for (int iR = 0; iR < total; iR++) {
      assertEquals(normalize.apply(valueOf.apply(iR)), rawData.get(iR), "Row " + iR);
    }
  }

  @Test
  public void overflowKeepsValuesForIntColumn() {
    overflowFor(
        CProfile.builder().colId(10).colName("i").colDbTypeName("INTEGER")
            .csType(CSType.builder().sType(SType.ENUM).cType(CType.INT).dType(DataType.INTEGER).build())
            .build(),
        i -> i, v -> v);
  }

  @Test
  public void overflowKeepsValuesForLongColumn() {
    overflowFor(
        CProfile.builder().colId(11).colName("l").colDbTypeName("LONG")
            .csType(CSType.builder().sType(SType.ENUM).cType(CType.LONG).dType(DataType.LONG).build())
            .build(),
        i -> (long) i, v -> v);
  }

  @Test
  public void overflowKeepsValuesForDoubleColumn() {
    overflowFor(
        CProfile.builder().colId(12).colName("d").colDbTypeName("DOUBLE")
            .csType(CSType.builder().sType(SType.ENUM).cType(CType.DOUBLE).dType(DataType.DOUBLE).build())
            .build(),
        i -> (double) i, v -> v);
  }

  @Test
  public void overflowKeepsValuesForTimestampColumn() {
    overflowFor(
        CProfile.builder().colId(13).colName("ts").colDbTypeName("TIMESTAMP")
            .csType(CSType.builder().sType(SType.ENUM).cType(CType.LONG).dType(DataType.TIMESTAMP).build())
            .build(),
        i -> new java.sql.Timestamp(1_700_000_000_000L + i * 1000L),
        v -> ((java.sql.Timestamp) v).getTime());
  }

  static class FakeDimensionDao implements DimensionDAO {
    final Map<String, Integer> strings = new HashMap<>();
    int nextId = 1;

    @Override
    public int getOrLoad(String value) {
      return strings.computeIfAbsent(value, k -> nextId++);
    }

    @Override
    public int getOrLoad(double value) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getOrLoad(long value) {
      throw new UnsupportedOperationException();
    }

    @Override
    public String getStringById(int key) {
      return strings.entrySet().stream()
          .filter(e -> e.getValue() == key)
          .map(Map.Entry::getKey)
          .findFirst()
          .orElseThrow(() -> new IllegalStateException("No entry " + key));
    }

    @Override
    public double getDoubleById(int key) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long getLongById(int key) {
      throw new UnsupportedOperationException();
    }
  }
}
