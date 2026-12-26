package ru.dimension.db.storage;

import java.math.BigDecimal;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import ru.dimension.db.common.FakeDimensionDao;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CSType;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.model.profile.cstype.SType;
import ru.dimension.db.metadata.DataType;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * One encoding rule per DType. Encode and decode must round-trip for every DType
 * regardless of the Java class carrying the value.
 */
public class ConverterBug7Test {

  private final FakeDimensionDao dao = new FakeDimensionDao();
  private final Converter converter = new Converter(dao);

  private static CProfile profile(DataType dType, CType cType, String dbType) {
    CProfile built = CProfile.builder()
        .colId(1)
        .colName("c")
        .colDbTypeName(dbType)
        .csType(CSType.builder().sType(SType.RAW).dType(dType).build())
        .build();
    return built.toBuilder()
        .csType(built.getCsType().toBuilder().cType(cType != null ? cType : ru.dimension.db.service.mapping.Mapper.isCType(built)).build())
        .build();
  }

  @Test
  public void intTypeStoresValueItself() {
    CProfile p = profile(DataType.INTEGER, CType.INT, "INTEGER");
    for (Object v : Arrays.asList(42, (short) 42, 42L, (byte) 42, new BigDecimal("42"))) {
      int id = converter.convertRawToInt(v, p);
      assertEquals(42, id, "encode of " + v.getClass().getSimpleName());
      assertEquals("42", converter.convertIntToRaw(id, p));
      assertEquals(42L, converter.convertIntToLong(id, p));
      assertEquals(42.0, converter.convertIntFromDoubleLong(id, p));
    }
  }

  @Test
  public void longTypeUsesLongDictionary() {
    CProfile p = profile(DataType.LONG, CType.LONG, "BIGINT");
    int id = converter.convertRawToInt(1234567890123L, p);
    assertEquals(1234567890123L, converter.convertIntToLong(id, p));
    assertEquals("1234567890123", converter.convertIntToRaw(id, p));
    assertEquals(1234567890123L, converter.convertIntFromDoubleLong(id, p));
  }

  @Test
  public void doubleTypeUsesDoubleDictionary() {
    CProfile p = profile(DataType.DOUBLE, CType.DOUBLE, "DOUBLE");
    for (Object v : Arrays.asList(1.5d, (float) 1.5d, new BigDecimal("1.5"))) {
      int id = converter.convertRawToInt(v, p);
      assertEquals(1.5, converter.convertIntToDouble(id, p), 1e-9, "decode of " + v.getClass().getSimpleName());
      assertEquals("1.5", converter.convertIntToRaw(id, p));
      assertEquals(1.5, converter.convertIntFromDoubleLong(id, p), 1e-9);
    }
  }

  @Test
  public void decimalTypeStoresNumericValueNotId() {
    CProfile p = profile(DataType.NUMBER, CType.DOUBLE, "NUMBER");
    int id = converter.convertRawToInt(new BigDecimal("2.25"), p);
    assertEquals(2.25, converter.convertIntFromDoubleLong(id, p), 1e-9);
    assertEquals("2.25", converter.convertIntToRaw(id, p));
  }

  @Test
  public void stringTypeUsesStringDictionary() {
    CProfile p = profile(DataType.VARCHAR, CType.STRING, "VARCHAR");
    int id = converter.convertRawToInt("hello", p);
    assertEquals("hello", converter.convertIntToRaw(id, p));
  }

  @Test
  public void timestampTypeUsesLongDictionaryWithMillis() {
    CProfile p = profile(DataType.TIMESTAMP, CType.LONG, "TIMESTAMP");
    long millis = 1700000000000L;
    int id = converter.convertRawToInt(new Timestamp(millis), p);
    assertEquals(millis, converter.convertIntToLong(id, p));
  }

  @Test
  public void timeTypeStoresValueItself() {
    CProfile p = profile(DataType.TIME, CType.INT, "TIME");
    Time t = Time.valueOf("12:30:00");
    int id = converter.convertRawToInt(t, p);
    // millis since local midnight (not epoch millis of 1970-01-01 in the local zone)
    int expected = (int) (t.toLocalTime().toNanoOfDay() / 1_000_000L);
    assertEquals(12 * 3_600_000 + 30 * 60_000, expected);
    assertEquals(expected, id);
    assertEquals(String.valueOf(expected), converter.convertIntToRaw(id, p));
  }

  @Test
  public void bitAcceptsNumbers() {
    CProfile p = profile(DataType.BIT, CType.INT, "BIT");
    assertEquals(1, converter.convertRawToInt(1, p));
    assertEquals(0, converter.convertRawToInt(0, p));
    assertEquals(1, converter.convertRawToInt(Boolean.TRUE, p));
  }

  @Test
  public void arrayAcceptsCollections() {
    CProfile p = profile(DataType.ARRAY, CType.STRING, "ARRAY(String)");
    int id = converter.convertRawToInt(Arrays.asList("a", "b"), p);
    assertEquals("[a, b]", converter.convertIntToRaw(id, p));
  }

  @Test
  public void dateTypeRoundTrip() {
    CProfile p = profile(DataType.DATE, CType.LONG, "DATE");
    long millis = Instant.parse("2024-01-15T00:00:00Z").toEpochMilli();
    int id = converter.convertRawToInt(new java.util.Date(millis), p);
    assertEquals(millis, converter.convertIntToLong(id, p));
  }

  @Test
  public void floatValuesFormatIdenticallyAcrossStorageTypes() {
    CProfile raw = profile(DataType.REAL, CType.FLOAT, "REAL");
    int id = converter.convertRawToInt(1.1f, raw);
    assertEquals("1.1", converter.convertIntToRaw(id, raw));
  }

  @Test
  public void bigintAndDoublePrecisionTypes() {
    CProfile bigintP = profile(DataType.BIGINT, CType.LONG, "BIGINT");
    int longId = converter.convertRawToInt(777777777L, bigintP);
    assertEquals(777777777L, converter.convertIntToLong(longId, bigintP));
    assertEquals("777777777", converter.convertIntToRaw(longId, bigintP));

    CProfile doublePrecP = profile(DataType.DOUBLE_PRECISION, CType.DOUBLE, "DOUBLE PRECISION");
    int dpId = converter.convertRawToInt(2.75d, doublePrecP);
    assertEquals(2.75, converter.convertIntToDouble(dpId, doublePrecP), 1e-9);
    assertEquals("2.75", converter.convertIntToRaw(dpId, doublePrecP));
  }

  @Test
  public void mapTypeUsesStringDictionary() {
    CProfile p = profile(DataType.MAP, CType.STRING, "MAP(String, Int64)");
    java.util.LinkedHashMap<String, Integer> map = new java.util.LinkedHashMap<>();
    map.put("a", 1);
    map.put("b", 2);
    int id = converter.convertRawToInt(map, p);
    assertEquals("{a=1, b=2}", converter.convertIntToRaw(id, p));
  }

  @Test
  public void javaSqlArrayAccepted() throws Exception {
    CProfile p = profile(DataType.ARRAY, CType.STRING, "ARRAY(Int64)");
    java.sql.Array sqlArray = new java.sql.Array() {
      @Override public Object getArray() {
        return new Object[]{1, 2, 3};
      }
      @Override public Object getArray(java.util.Map<String, Class<?>> map) { return getArray(); }
      @Override public Object getArray(long index, int count) { return getArray(); }
      @Override public Object getArray(long index, int count, java.util.Map<String, Class<?>> map) { return getArray(); }
      @Override public int getBaseType() { return java.sql.Types.INTEGER; }
      @Override public String getBaseTypeName() { return "INTEGER"; }
      @Override public java.sql.ResultSet getResultSet() { throw new UnsupportedOperationException(); }
      @Override public java.sql.ResultSet getResultSet(long index, int count) { throw new UnsupportedOperationException(); }
      @Override public java.sql.ResultSet getResultSet(java.util.Map<String, Class<?>> map) { throw new UnsupportedOperationException(); }
      @Override public java.sql.ResultSet getResultSet(long index, int count, java.util.Map<String, Class<?>> map) { throw new UnsupportedOperationException(); }
      @Override public void free() { }
    };

    int id = converter.convertRawToInt(sqlArray, p);
    assertEquals("[1, 2, 3]", converter.convertIntToRaw(id, p));
  }

  @Test
  public void localDateRoundTrip() {
    CProfile p = profile(DataType.DATE, CType.LONG, "DATE");
    java.time.LocalDate date = java.time.LocalDate.of(2024, 6, 1);
    int id = converter.convertRawToInt(date, p);
    long expected = date.atStartOfDay(java.time.ZoneOffset.UTC).toInstant().toEpochMilli();
    assertEquals(expected, converter.convertIntToLong(id, p));
  }

  // ---------- P0 review: Mapper / Converter consistency ----------

  @Test
  public void mapperCTypeMatchesDictionaryRule() {
    assertEquals(CType.LONG, ru.dimension.db.service.mapping.Mapper.isCType(
        profile(DataType.BIGINT, null, "BIGINT")));
    assertEquals(CType.DOUBLE, ru.dimension.db.service.mapping.Mapper.isCType(
        profile(DataType.NUMBER, null, "NUMBER")));
    assertEquals(CType.DOUBLE, ru.dimension.db.service.mapping.Mapper.isCType(
        profile(DataType.FLOAT, null, "FLOAT")));
  }

  @Test
  public void convertRawToFloatAcceptsAnyFloatDType() {
    assertEquals(0.5f, ru.dimension.db.service.mapping.Mapper.convertRawToFloat(0.5f,
        profile(DataType.FLOAT, null, "FLOAT")), 1e-6);
    assertEquals(0.5f, ru.dimension.db.service.mapping.Mapper.convertRawToFloat(0.5d,
        profile(DataType.FLOAT, null, "FLOAT")), 1e-6);
    assertEquals(0.5f, ru.dimension.db.service.mapping.Mapper.convertRawToFloat(new java.math.BigDecimal("0.5"),
        profile(DataType.FLOAT, null, "FLOAT")), 1e-6);
  }

  @Test
  public void everyDataTypeIsMappedExplicitly() {
    for (DataType dType : DataType.values()) {
      org.junit.jupiter.api.Assertions.assertNotNull(converter.dictFor(dType), dType.name());
      ru.dimension.db.service.mapping.Mapper.isDBType(profile(dType, null, dType.getValue()));
    }
  }

  @Test
  public void keyValueFailsLoudlyInsteadOfReturningZero() {
    CProfile bigint = profile(DataType.BIGINT, CType.LONG, "BIGINT");
    assertEquals(123456789012L, converter.getKeyValue(123456789012L, bigint));
    assertEquals(7L, converter.getKeyValue(java.math.BigDecimal.valueOf(7), bigint));
    org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
        () -> converter.getKeyValue("not-a-number", bigint));
    org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
        () -> converter.getKeyValue(null, bigint));
  }

  @Test
  public void unsignedLongIsPrintedWithoutSign() {
    CProfile uint64 = profile(DataType.UINT64, CType.LONG, "UINT64");
    int id = converter.convertRawToInt(-1L, uint64);
    assertEquals(-1L, converter.convertIntToLong(id, uint64));
    assertEquals("18446744073709551615", converter.convertIntToRaw(id, uint64));
  }

  @Test
  public void floatColumnUsesFloatNullSentinel() {
    CProfile rawFloat = profile(DataType.FLOAT32, CType.FLOAT, "FLOAT32");
    assertEquals(ru.dimension.db.service.mapping.Mapper.FLOAT_NULL,
        converter.convertIntToDouble(ru.dimension.db.service.mapping.Mapper.INT_NULL, rawFloat));
  }

  @Test
  public void binaryValuesAreNotDecodedAsUtf8() {
    CProfile bytea = profile(DataType.BYTEA, CType.STRING, "BYTEA");
    int idA = converter.convertRawToInt(new byte[]{(byte) 0xFF, (byte) 0xFE}, bytea);
    int idB = converter.convertRawToInt(new byte[]{(byte) 0xFF, (byte) 0xFD}, bytea);
    org.junit.jupiter.api.Assertions.assertNotEquals(idA, idB);
    assertEquals("//4=", converter.convertIntToRaw(idA, bytea));
  }

  @Test
  public void stringValuedDTypesAreEncodedNotNulled() {
    for (DataType dType : java.util.List.of(
        DataType.STRING, DataType.UUID, DataType.UNIQUEIDENTIFIER,
        DataType.INTERVAL, DataType.ENUM)) {
      int id = converter.convertRawToInt("value-x", profile(dType, null, dType.getValue()));
      org.junit.jupiter.api.Assertions.assertNotEquals(ru.dimension.db.service.mapping.Mapper.INT_NULL,
          id, () -> "DType " + dType + " encoded as INT_NULL");
      assertEquals("value-x", converter.convertIntToRaw(id, profile(dType, null, dType.getValue())));
    }

    // DATE32 is a long-dictionary date: encodes from a date value, decodes as a date
    CProfile date32 = profile(DataType.DATE32, null, DataType.DATE32.getValue());
    int id = converter.convertRawToInt(java.time.LocalDate.of(2024, 3, 15), date32);
    org.junit.jupiter.api.Assertions.assertNotEquals(ru.dimension.db.service.mapping.Mapper.INT_NULL, id);
    long expected = java.time.LocalDate.of(2024, 3, 15)
        .atStartOfDay(java.time.ZoneOffset.UTC).toInstant().toEpochMilli();
    assertEquals(expected, converter.convertIntToLong(id, date32));
  }

  @Test
  public void boolRoundTripsThroughValueNotStringDictionary() {
    CProfile boolP = profile(DataType.BOOL, null, "BOOL");
    int id = converter.convertRawToInt(Boolean.TRUE, boolP);
    assertEquals(1, id);
    assertEquals("1", converter.convertIntToRaw(id, boolP));
  }

  @Test
  public void intNullDecodesToNullSentinels() {
    assertEquals(ru.dimension.db.service.mapping.Mapper.LONG_NULL,
        converter.convertIntToLong(ru.dimension.db.service.mapping.Mapper.INT_NULL,
            profile(DataType.LONG, null, "BIGINT")));
    assertEquals(ru.dimension.db.service.mapping.Mapper.DOUBLE_NULL,
        converter.convertIntToDouble(ru.dimension.db.service.mapping.Mapper.INT_NULL,
            profile(DataType.DOUBLE, null, "DOUBLE")));
    assertEquals(ru.dimension.db.service.mapping.Mapper.DOUBLE_NULL,
        converter.convertIntFromDoubleLong(ru.dimension.db.service.mapping.Mapper.INT_NULL,
            profile(DataType.DOUBLE, null, "DOUBLE")));
  }

  @Test
  public void dictLookupForForeignIdFailsLoudlyNotSilently() {
    for (int i = 1; i <= 10; i++) {
      dao.getOrLoad("s" + i);       // string ids 1..10
      dao.getOrLoad(1000.0 + i);    // double ids 1..10
      dao.getOrLoad(2000L + i);     // long ids 1..10
    }

    // Each DType must read its own dictionary for the same id
    CProfile stringP = profile(DataType.VARCHAR, CType.STRING, "VARCHAR");
    CProfile doubleP = profile(DataType.DOUBLE, CType.DOUBLE, "DOUBLE");
    CProfile longP = profile(DataType.LONG, CType.LONG, "BIGINT");

    assertEquals("s3", converter.convertIntToRaw(3, stringP));
    assertEquals(1003.0, converter.convertIntToDouble(3, doubleP), 1e-9);
    assertEquals(2003L, converter.convertIntToLong(3, longP));
    assertEquals(2003L, converter.convertIntFromDoubleLong(3, longP));
    assertEquals(1003.0, converter.convertIntFromDoubleLong(3, doubleP), 1e-9);

    // Small-int (no dictionary) must print the value itself, not a foreign
    // dictionary entry for the same numeric id (old fallback read doubleById(5))
    assertEquals("5", converter.convertIntToRaw(5, profile(DataType.SMALLINT, CType.INT, "SMALLINT")));

    // An id absent from the target dictionary must fail loudly
    org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
        () -> converter.convertIntToRaw(42, stringP));
  }
}
