package ru.dimension.db.util;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.StringJoiner;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.experimental.UtilityClass;

@UtilityClass
public class MapArrayUtil {

  /** Textual form of an array; nested arrays are rendered element-wise, not via identity hash. */
  public static String arrayToString(Object obj) {
    return switch (obj) {
      case long[] longArray -> Arrays.toString(longArray);
      case int[] intArray -> Arrays.toString(intArray);
      case short[] shortArray -> Arrays.toString(shortArray);
      case byte[] byteArray -> Arrays.toString(byteArray);
      case double[] doubleArray -> Arrays.toString(doubleArray);
      case float[] floatArray -> Arrays.toString(floatArray);
      case boolean[] booleanArray -> Arrays.toString(booleanArray);
      case char[] charArray -> Arrays.toString(charArray);
      case Object[] objectArray -> Arrays.deepToString(objectArray);
      case null, default -> throw new IllegalArgumentException("Object is not an array of a supported type.");
    };
  }

  @FunctionalInterface
  public interface KeyParser<K> {

    K parse(String input);
  }

  @FunctionalInterface
  public interface ValueParser<V> {

    V parse(String input);
  }

  /**
   * Parses {@code {k1=v1, k2=v2}} / {@code {k1:v1}} like strings into a typed, insertion-ordered map.
   * Entries whose value is not a plain decimal number are skipped.
   *
   * @param kvDelimiter separator between key and value, treated literally (not as a regex)
   */
  public static <K, V> Map<K, V> parseStringToTypedMap(String input,
                                                        KeyParser<K> keyParser,
                                                        ValueParser<V> valueParser,
                                                        String kvDelimiter) {
    Map<K, V> map = new LinkedHashMap<>();
    String quotedDelimiter = Pattern.quote(kvDelimiter);
    String keyPattern = "[^" + quotedDelimiter + ",{}\\r\\n\\s][^" + quotedDelimiter + ",{}\\r\\n]*?";
    String valuePattern = "[-+]?[0-9]+(?:\\.[0-9]+)?(?:[eE][-+]?[0-9]+)?";

    Pattern p = Pattern.compile("(" + keyPattern + ")\\s*" + quotedDelimiter + "\\s*(" + valuePattern + ")");
    Matcher m = p.matcher(input);

    while (m.find()) {
      K key = keyParser.parse(unquote(m.group(1)));
      V value = valueParser.parse(m.group(2));
      map.put(key, value);
    }

    return map;
  }

  /** Strips a matching pair of surrounding quotes ({@code '}, {@code "} or backtick). */
  private static String unquote(String s) {
    if (s.length() >= 2) {
      char first = s.charAt(0);
      if ((first == '\'' || first == '"' || first == '`') && s.charAt(s.length() - 1) == first) {
        return s.substring(1, s.length() - 1);
      }
    }
    return s;
  }

  public static Number parseNumber(String input) {
    if (input.indexOf('.') >= 0 || input.indexOf('e') >= 0 || input.indexOf('E') >= 0) {
      return Double.valueOf(input);
    }

    try {
      return Long.valueOf(input);
    } catch (NumberFormatException e) {
      return Double.valueOf(input);
    }
  }

  /**
   * Splits the textual form produced by {@link #arrayToString(Object)} (or a JDBC driver) into elements.
   * Only the outer brackets are removed; brackets inside elements are preserved.
   *
   * @param d element delimiter, treated literally (not as a regex)
   */
  public static String[] parseStringToTypedArray(String input,
                                                  String d) {
    String stripped = input == null ? "" : input.strip();
    if (stripped.isEmpty() || stripped.equals("[]")) {
      return new String[0];
    }

    String dsv = stripped;
    if (dsv.startsWith("[") && dsv.endsWith("]")) {
      dsv = dsv.substring(1, dsv.length() - 1);
    }
    if (dsv.isBlank()) {
      return new String[0];
    }

    return dsv.split(Pattern.quote(d), -1);
  }

  /** Valid JSON with control characters escaped; non-finite numbers are rendered as {@code null}. */
  public static String mapToJson(Map<?, ?> map) {
    StringJoiner sj = new StringJoiner(",", "{", "}");
    for (Map.Entry<?, ?> entry : map.entrySet()) {
      String key = String.valueOf(entry.getKey());
      String value = toJsonValue(entry.getValue());
      sj.add(toJsonString(key) + ":" + value);
    }
    return sj.toString();
  }

  /** ClickHouse map literal: {@code {'k1':v1, 'k2':v2}}; quotes in keys are escaped with a backslash. */
  public static String mapToJsonRaw(Map<?, ?> map) {
    StringJoiner sj_map = new StringJoiner(", ", "{", "}");
    map.forEach((key, val) -> sj_map.add("'" + String.valueOf(key).replace("\\", "\\\\").replace("'", "\\'") + "':" + val));
    return sj_map.toString();
  }

  private static String toJsonValue(Object value) {
    if (value instanceof Map<?, ?>) {
      return mapToJson((Map<?, ?>) value);
    } else if (value instanceof String) {
      return toJsonString((String) value);
    } else if (value instanceof Double d) {
      return d.isNaN() || d.isInfinite() ? "null" : d.toString();
    } else if (value instanceof Float f) {
      return f.isNaN() || f.isInfinite() ? "null" : f.toString();
    } else if (value instanceof Number) {
      return value.toString();
    } else if (value instanceof Boolean) {
      return value.toString();
    } else if (value == null) {
      return "null";
    } else {
      return toJsonString(value.toString());
    }
  }

  private static String toJsonString(String value) {
    StringBuilder sb = new StringBuilder(value.length() + 2);
    sb.append('"');
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      switch (c) {
        case '\\' -> sb.append("\\\\");
        case '"' -> sb.append("\\\"");
        case '\n' -> sb.append("\\n");
        case '\r' -> sb.append("\\r");
        case '\t' -> sb.append("\\t");
        case '\b' -> sb.append("\\b");
        case '\f' -> sb.append("\\f");
        default -> {
          if (c < 0x20) {
            sb.append(String.format("\\u%04x", (int) c));
          } else {
            sb.append(c);
          }
        }
      }
    }
    sb.append('"');
    return sb.toString();
  }
}
