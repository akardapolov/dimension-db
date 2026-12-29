package ru.dimension.db.service.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;
import ru.dimension.db.model.profile.cstype.CType;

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
}
