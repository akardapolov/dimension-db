package ru.dimension.db.service.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;
import ru.dimension.db.common.FakeDimensionDao;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CSType;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.service.mapping.Mapper;
import ru.dimension.db.storage.Converter;

/**
 * Unit tests for the package-private {@code formatFloatingPoint} helper of {@link GroupByServiceImpl}.
 * The helper normalizes FLOAT/DOUBLE keys: no scientific notation, no loss of precision,
 * and at least one decimal digit (e.g. {@code 1000} -> {@code 1000.0}).
 */
class GroupByServiceImplTest {

  @Test
  void doubleValueKeepsPrecisionAndGetsDecimal() {
    // Full double precision preserved, at least one decimal digit.
    assertEquals("0.30000001192092896", GroupByServiceImpl.formatFloatingPoint("0.30000001192092896", CType.DOUBLE));
    assertEquals("1000.0", GroupByServiceImpl.formatFloatingPoint("1000.0", CType.DOUBLE));
    assertEquals("1000.0", GroupByServiceImpl.formatFloatingPoint("1000", CType.DOUBLE));
  }

  @Test
  void doubleValueScientificNotationIsExpanded() {
    // The core fix from 204092f: 1.7073877482E10 -> 17073877482.0
    assertEquals("17073877482.0", GroupByServiceImpl.formatFloatingPoint("1.7073877482E10", CType.DOUBLE));
    // Small values in scientific notation become fixed-point.
    assertEquals("0.00001", GroupByServiceImpl.formatFloatingPoint("1.0E-5", CType.DOUBLE));
  }

  @Test
  void floatValueIsNormalizedToFloatRepresentation() {
    // A double string parsed as a float collapses to the float representation.
    assertEquals("0.3", GroupByServiceImpl.formatFloatingPoint("0.30000001192092896", CType.FLOAT));
    assertEquals("0.1", GroupByServiceImpl.formatFloatingPoint("0.10000000149011612", CType.FLOAT));
    // Already a clean float.
    assertEquals("0.5", GroupByServiceImpl.formatFloatingPoint("0.5", CType.FLOAT));
  }

  @Test
  void nonFloatingPointTypesAreUnchanged() {
    assertEquals("17073877482", GroupByServiceImpl.formatFloatingPoint("17073877482", CType.LONG));
    assertEquals("123", GroupByServiceImpl.formatFloatingPoint("123", CType.INT));
    assertEquals("abc", GroupByServiceImpl.formatFloatingPoint("abc", CType.STRING));
  }

  @Test
  void nullAndBlankAndNonNumericAreUnchanged() {
    assertNull(GroupByServiceImpl.formatFloatingPoint(null, CType.DOUBLE));
    assertEquals("", GroupByServiceImpl.formatFloatingPoint("", CType.DOUBLE));
    assertEquals("   ", GroupByServiceImpl.formatFloatingPoint("   ", CType.DOUBLE));
    // NaN / Infinity are not parseable by BigDecimal -> returned unchanged.
    assertEquals("NaN", GroupByServiceImpl.formatFloatingPoint("NaN", CType.DOUBLE));
    assertEquals("Infinity", GroupByServiceImpl.formatFloatingPoint("Infinity", CType.DOUBLE));
  }

  private static CProfile numberProfile(CType cType) {
    return CProfile.builder()
        .colId(1)
        .colName("WAIT_CLASS_ID")
        .colDbTypeName("NUMBER")
        .csType(CSType.builder().sType(ru.dimension.db.model.profile.cstype.SType.RAW)
                     .dType(DataType.NUMBER).cType(cType).build())
        .build();
  }

  @Test
  void sameValueFromRawDoubleAndEnumDictionaryRendersTheSameKey() {
    FakeDimensionDao dao = new FakeDimensionDao();
    Converter converter = new Converter(dao);
    CProfile rawColumn = numberProfile(CType.DOUBLE);
    CProfile enumColumn = numberProfile(CType.DOUBLE);
    double value = 1740759767.0;

    String rawKey = GroupByServiceImpl.formatFloatingPoint(
        Mapper.convertRawToString(value, rawColumn), rawColumn.getCsType().getCType());
    String stringArrayKey = GroupByServiceImpl.formatFloatingPoint(
        String.valueOf(value), rawColumn.getCsType().getCType());
    int code = converter.convertRawToInt(value, enumColumn);
    String enumKey = GroupByServiceImpl.formatFloatingPoint(
        converter.convertIntToRaw(code, enumColumn), enumColumn.getCsType().getCType());

    assertEquals("1740759767.0", rawKey);
    assertEquals(rawKey, stringArrayKey);
    assertEquals(rawKey, enumKey);
  }

  @Test
  void enumDecodingIsTheSameForLegacyIntAndMigratedDoubleCType() {
    FakeDimensionDao dao = new FakeDimensionDao();
    Converter converter = new Converter(dao);
    CProfile migrated = numberProfile(CType.DOUBLE);
    CProfile legacy = numberProfile(CType.INT);
    double value = 4108307767.0;

    int code = converter.convertRawToInt(value, migrated);

    assertEquals("4108307767", converter.convertIntToRaw(code, migrated));
    assertEquals(converter.convertIntToRaw(code, migrated), converter.convertIntToRaw(code, legacy));
  }
}
