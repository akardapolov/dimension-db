package ru.dimension.db.util;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.StringJoiner;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.experimental.UtilityClass;

@UtilityClass
public class MapArrayUtil {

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
      case Object[] objectArray -> Arrays.toString(objectArray);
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

  public static <K, V> Map<K, V> parseStringToTypedMap(String input,
                                                       KeyParser<K> keyParser,
                                                       ValueParser<V> valueParser,
                                                       String KVDelimiter) {
    Map<K, V> map = new HashMap<>();
    String quotedDelimiter = Pattern.quote(KVDelimiter);
    String keyPattern = "[^" + quotedDelimiter + ",{}\\r\\n\\s][^" + quotedDelimiter + ",{}\\r\\n]*?";
    String valuePattern = "[-+]?[0-9]+(?:\\.[0-9]+)?(?:[eE][-+]?[0-9]+)?";

    Pattern p = Pattern.compile("(" + keyPattern + ")\\s*" + quotedDelimiter + "\\s*(" + valuePattern + ")");
    Matcher m = p.matcher(input);

    while (m.find()) {
      K key = keyParser.parse(m.group(1));
      V value = valueParser.parse(m.group(2));
      map.put(key, value);
    }

    return map;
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

  public static String[] parseStringToTypedArray(String input,
                                                 String d) {
    String stripped = input.strip();
    if (stripped.isEmpty() || stripped.equals("[]")) {
      return new String[0];
    }

    String dsv = input.replace("[", "").replace("]", "");
    if (dsv.isEmpty()) {
      return new String[0];
    }

    return dsv.split(d, -1);
  }

  public static String mapToJson(Map<?, ?> map) {
    StringJoiner sj = new StringJoiner(",", "{", "}");
    for (Map.Entry<?, ?> entry : map.entrySet()) {
      String key = String.valueOf(entry.getKey());
      String value = toJsonValue(entry.getValue());
      sj.add(toJsonString(key) + ":" + value);
    }
    return sj.toString();
  }

  public static String mapToJsonRaw(Map<?, ?> map) {
    StringJoiner sj_map = new StringJoiner(", ", "{", "}");
    map.forEach((key, val) -> sj_map.add("'" + key + "':" + val));
    return sj_map.toString();
  }

  private static String toJsonValue(Object value) {
    if (value instanceof Map<?, ?>) {
      return mapToJson((Map<?, ?>) value);
    } else if (value instanceof String) {
      return toJsonString((String) value);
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
    return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
  }
}
