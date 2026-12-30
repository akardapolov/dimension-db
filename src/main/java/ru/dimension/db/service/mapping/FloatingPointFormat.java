package ru.dimension.db.service.mapping;

import java.math.BigDecimal;
import ru.dimension.db.model.profile.cstype.CType;

/**
 * Canonical textual form of FLOAT/DOUBLE values used for group keys and filter comparison:
 * no scientific notation, no precision loss, and at least one decimal digit
 * (e.g. {@code 1000} -> {@code 1000.0}, {@code 1.7073877482E10} -> {@code 17073877482.0}).
 * The same form is produced for RAW values and for dictionary-backed (ENUM/HISTOGRAM) values.
 */
public final class FloatingPointFormat {

  private FloatingPointFormat() {
  }

  public static String format(String value, CType cType) {
    if (value == null || value.isBlank()
        || (cType != CType.FLOAT && cType != CType.DOUBLE)) {
      return value;
    }
    try {
      String s = value.trim();
      if (cType == CType.FLOAT) {
        s = Float.toString(Float.parseFloat(s));
      }
      BigDecimal bd = new BigDecimal(s).stripTrailingZeros();
      if (bd.scale() > 400 || bd.scale() < -400) {
        return value;
      }
      if (bd.scale() < 1) {
        bd = bd.setScale(1);
      }
      return bd.toPlainString();
    } catch (NumberFormatException e) {
      return value;
    }
  }

  public static String[] format(String[] values, CType cType) {
    if (values == null || (cType != CType.FLOAT && cType != CType.DOUBLE)) {
      return values;
    }
    String[] result = new String[values.length];
    for (int i = 0; i < values.length; i++) {
      result[i] = format(values[i], cType);
    }
    return result;
  }
}
