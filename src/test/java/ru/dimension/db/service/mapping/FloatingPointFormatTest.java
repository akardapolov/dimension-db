package ru.dimension.db.service.mapping;

import org.junit.jupiter.api.Test;
import ru.dimension.db.model.profile.cstype.CType;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Canonical FLOAT/DOUBLE key formatting: no scientific notation, at least one decimal digit,
 * precision preserved, non-numeric and extreme-exponent inputs returned unchanged,
 * and the array overload never mutates its input.
 */
public class FloatingPointFormatTest {

  @Test
  public void negativeValuesKeepSignAndGetDecimalDigit() {
    assertEquals("-42.5", FloatingPointFormat.format("-42.5", CType.DOUBLE));
    assertEquals("-1000.0", FloatingPointFormat.format("-1000", CType.DOUBLE));
    assertEquals("-1000.0", FloatingPointFormat.format("-1E+3", CType.DOUBLE));
  }

  @Test
  public void zerosAreRenderedWithSingleDecimalDigit() {
    assertEquals("0.0", FloatingPointFormat.format("0", CType.DOUBLE));
    assertEquals("0.0", FloatingPointFormat.format("0.0", CType.DOUBLE));
    assertEquals("0.0", FloatingPointFormat.format("-0.0", CType.DOUBLE));
  }

  @Test
  public void scientificNotationIsExpanded() {
    assertEquals("10000000000.0", FloatingPointFormat.format("1E+10", CType.DOUBLE));
    assertEquals("4108307767.0", FloatingPointFormat.format("4.108307767E9", CType.DOUBLE));
    assertEquals("0.00001", FloatingPointFormat.format("1E-5", CType.DOUBLE));
  }

  @Test
  public void surroundingSpacesAreTrimmed() {
    assertEquals("42.5", FloatingPointFormat.format("  42.5  ", CType.DOUBLE));
    assertEquals("1000.0", FloatingPointFormat.format(" 1E+3 ", CType.DOUBLE));
  }

  @Test
  public void extremeExponentsAreReturnedUnchanged() {
    assertEquals("1E999999999", FloatingPointFormat.format("1E999999999", CType.DOUBLE));
    assertEquals("1E-999999999", FloatingPointFormat.format("1E-999999999", CType.DOUBLE));
  }

  @Test
  public void nullBlankAndNonNumericAreUnchanged() {
    assertNull(FloatingPointFormat.format((String) null, CType.DOUBLE));
    assertEquals("", FloatingPointFormat.format("", CType.DOUBLE));
    assertEquals("NaN", FloatingPointFormat.format("NaN", CType.DOUBLE));
    assertEquals("Infinity", FloatingPointFormat.format("Infinity", CType.DOUBLE));
    assertEquals("abc", FloatingPointFormat.format("abc", CType.DOUBLE));
  }

  @Test
  public void nonFloatingCTypeIsUnchanged() {
    assertEquals("17073877482", FloatingPointFormat.format("17073877482", CType.LONG));
    assertEquals("123", FloatingPointFormat.format("123", CType.INT));
    assertEquals("abc", FloatingPointFormat.format("abc", CType.STRING));
    assertEquals("4108307767", FloatingPointFormat.format("4108307767", null));
  }

  @Test
  public void floatNormalizesToFloatRepresentation() {
    assertEquals("0.3", FloatingPointFormat.format("0.30000001192092896", CType.FLOAT));
    assertEquals("0.1", FloatingPointFormat.format("0.10000000149011612", CType.FLOAT));
  }

  @Test
  public void arrayOverloadReturnsCopyAndDoesNotMutateInput() {
    String[] input = {"1E+10", null, "abc", "42"};
    String[] result = FloatingPointFormat.format(input, CType.DOUBLE);

    assertNotSame(input, result);
    assertArrayEquals(new String[]{"10000000000.0", null, "abc", "42.0"}, result);
    assertArrayEquals(new String[]{"1E+10", null, "abc", "42"}, input);
  }

  @Test
  public void arrayOverloadReturnsSameInstanceForNonFloatingCType() {
    String[] input = {"1E+10", "42"};

    assertEquals(input, FloatingPointFormat.format(input, CType.LONG));
    assertArrayEquals(new String[]{"1E+10", "42"}, input);
  }
}
