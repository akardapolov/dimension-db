package ru.dimension.db.service.mapping;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CSType;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.model.profile.cstype.SType;

public class MapperTest {

  private static CProfile profile(String dbTypeName, DataType dType) {
    return CProfile.builder()
        .colId(1)
        .colName("c")
        .colDbTypeName(dbTypeName)
        .csType(CSType.builder().sType(SType.RAW).dType(dType).cType(Mapper.isCType(profileOf(dbTypeName))).build())
        .build();
  }

  private static CProfile profileOf(String dbTypeName) {
    return CProfile.builder().colId(1).colName("c").colDbTypeName(dbTypeName)
        .csType(CSType.builder().sType(SType.RAW).dType(Mapper.isDBType(simple(dbTypeName))).build()).build();
  }

  private static CProfile simple(String dbTypeName) {
    return CProfile.builder().colId(1).colName("c").colDbTypeName(dbTypeName).csType(CSType.builder().build()).build();
  }

  @Test
  public void compositeTypesWinOverInnerTypeNames() {
    assertEquals(DataType.ARRAY, Mapper.isDBType(simple("Array(DateTime)")));
    assertEquals(DataType.ARRAY, Mapper.isDBType(simple("Array(Decimal(10,2))")));
    assertEquals(DataType.MAP, Mapper.isDBType(simple("Map(String, Int64)")));
    assertEquals(DataType.NULLABLE, Mapper.isDBType(simple("Nullable(DateTime)")));
    assertEquals(CType.STRING, Mapper.isCType(simple("Array(DateTime)")));
    assertEquals(CType.STRING, Mapper.isCType(simple("Array(Decimal(10,2))")));
  }

  @Test
  public void typeNamesWithParametersAreResolved() {
    assertEquals(DataType.VARCHAR, Mapper.isDBType(simple("VARCHAR(255)")));
    assertEquals(DataType.NUMBER, Mapper.isDBType(simple("NUMBER(10,2)")));
    assertEquals(DataType.TIMESTAMPTZ, Mapper.isDBType(simple("TIMESTAMP(6) WITH TIME ZONE")));
  }

  @Test
  public void unsignedBigintIsUint64() {
    assertEquals(DataType.UINT64, Mapper.isDBType(simple("BIGINT UNSIGNED")));
    assertEquals(DataType.UINT32, Mapper.isDBType(simple("INT UNSIGNED")));
  }

  @Test
  public void int8IsBigintOnPostgresAndOneByteOnClickHouse() {
    assertEquals(CType.LONG, Mapper.isCType(simple("int8")));
    assertEquals(CType.INT, Mapper.isCType(simple("Int8")));
  }

  @Test
  public void boolIsStoredAsIntegerValue() {
    assertEquals(CType.INT, Mapper.isCType(simple("BOOL")));
    assertEquals(1, Mapper.convertRawToInt(Boolean.TRUE, profile("BOOL", DataType.BOOL)));
    assertEquals("1", Mapper.convertRawToString(Boolean.TRUE, profile("BOOL", DataType.BOOL)));
  }

  @Test
  public void numberIsADoubleNotNullSentinel() {
    CProfile number = profile("NUMBER", DataType.NUMBER);
    assertEquals(1.5, Mapper.convertRawToDouble(new BigDecimal("1.5"), number));
    assertEquals("1.5", Mapper.convertRawToString(new BigDecimal("1.5"), number));
    assertEquals("1000", Mapper.convertRawToString(new BigDecimal("1E+3"), number));
  }

  @Test
  public void unexpectedTypesFailInsteadOfReturningNullSentinels() {
    CProfile bigint = profile("BIGINT", DataType.BIGINT);
    assertThrows(IllegalArgumentException.class, () -> Mapper.convertRawToLong(new Object(), bigint));
    assertThrows(IllegalArgumentException.class, () -> Mapper.convertRawToLong(BigInteger.ONE.shiftLeft(70), bigint));
    assertThrows(IllegalArgumentException.class, () -> Mapper.convertRawToLong("abc", bigint));
    assertThrows(IllegalArgumentException.class, () -> Mapper.convertRawToInt(1.5, profile("INT", DataType.INT)));
    assertThrows(IllegalArgumentException.class, () -> Mapper.convertRawToInt(Long.valueOf(1L << 40), profile("INT", DataType.INT)));
    CProfile text = profile("VARCHAR", DataType.VARCHAR);
    assertThrows(IllegalStateException.class, () -> Mapper.convertRawToDouble(1, text));
  }

  @Test
  public void timeIsMillisSinceMidnight() {
    CProfile time = profile("TIME", DataType.TIME);
    assertEquals(45_000_000, Mapper.convertRawToInt(java.sql.Time.valueOf("12:30:00"), time));
    assertEquals(3_600_000, Mapper.convertRawToInt(java.time.LocalTime.of(1, 0), time));
  }

  @Test
  public void epochMillisShareOneConversionForRawAndDictionaryPaths() {
    CProfile ts = profile("TIMESTAMP", DataType.TIMESTAMP);
    LocalDateTime ldt = LocalDateTime.of(2024, 1, 15, 12, 0);
    long expected = ldt.atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli();
    assertEquals(expected, Mapper.convertRawToLong(ldt, ts));
    assertEquals(expected, Mapper.toEpochMilli(ldt, ts));
    assertEquals(expected, Mapper.toEpochMilli(Timestamp.valueOf(ldt), ts));
    assertEquals(expected, Mapper.toEpochMilli(java.util.Date.from(ldt.atZone(java.time.ZoneId.systemDefault()).toInstant()), ts));

    long utcMidnight = LocalDate.of(2024, 1, 15).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
    assertEquals(utcMidnight, Mapper.toEpochMilli(LocalDate.of(2024, 1, 15), ts));
    assertEquals(utcMidnight, Mapper.toEpochMilli("2024-01-15", ts));
    assertEquals(utcMidnight, Mapper.toEpochMilli("2024-01-15 00:00:00", ts));
    assertEquals(utcMidnight + 123, Mapper.toEpochMilli("2024-01-15 00:00:00.123", ts));
    assertEquals(Instant.parse("2024-01-15T00:00:00.123Z").toEpochMilli(), Mapper.toEpochMilli(Instant.parse("2024-01-15T00:00:00.123Z"), ts));

    assertThrows(IllegalArgumentException.class, () -> Mapper.toEpochMilli("yesterday", ts));
    assertThrows(IllegalArgumentException.class, () -> Mapper.toEpochMilli(new byte[]{1, 2}, ts));
    assertThrows(IllegalArgumentException.class, () -> Mapper.toEpochMilli(new Object(), ts));
  }

  @Test
  public void charValuesAreTrimmedOnBothPathsAndBinaryIsBase64() {
    CProfile ch = profile("CHAR", DataType.CHAR);
    assertEquals("ab", Mapper.convertRawToString("ab   ", ch));
    CProfile bytea = profile("BYTEA", DataType.BYTEA);
    assertEquals("//4=", Mapper.convertRawToString(new byte[]{(byte) 0xFF, (byte) 0xFE}, bytea));
    assertEquals("//4=", Mapper.bytesToString(new byte[]{(byte) 0xFF, (byte) 0xFE}, DataType.BYTEA));
    assertEquals("\uFFFD\uFFFD", Mapper.bytesToString(new byte[]{(byte) 0xFF, (byte) 0xFE}, DataType.TEXT));
  }

  @Test
  public void unsignedLongIsRenderedWithoutSign() {
    CProfile uint64 = profile("UInt64", DataType.UINT64);
    assertEquals("18446744073709551615", Mapper.convertRawToString(-1L, uint64));
  }
}
