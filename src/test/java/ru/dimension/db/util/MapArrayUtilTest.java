package ru.dimension.db.util;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class MapArrayUtilTest {

  @Test
  public void nestedArraysAreRenderedByValue() {
    assertEquals("[[1, 2], [3]]", MapArrayUtil.arrayToString(new Object[]{new int[]{1, 2}, new int[]{3}}));
    assertEquals("[1, 2, 3]", MapArrayUtil.arrayToString(new int[]{1, 2, 3}));
    assertEquals("[a, b]", MapArrayUtil.arrayToString(List.of("a", "b").toArray()));
  }

  @Test
  public void arrayParsingTreatsDelimiterLiterallyAndKeepsInnerBrackets() {
    // "|" is a regex metacharacter: as a literal delimiter it must not split "a" from ""
    assertArrayEquals(new String[]{"a", "b, c"}, MapArrayUtil.parseStringToTypedArray("[a|b, c]", "|"));
    assertArrayEquals(new String[]{"a, b"}, MapArrayUtil.parseStringToTypedArray("[a, b]", "."));
    // elements keep their leading blank (callers trim), brackets inside elements are preserved
    assertArrayEquals(new String[]{"[x]", " y"}, MapArrayUtil.parseStringToTypedArray("[[x], y]", ","));
    assertArrayEquals(new String[0], MapArrayUtil.parseStringToTypedArray("[ ]", ","));
    assertArrayEquals(new String[0], MapArrayUtil.parseStringToTypedArray("[]", ","));
  }

  @Test
  public void mapParsingKeepsOrderAndStripsQuotes() {
    Map<String, Long> parsed = MapArrayUtil.parseStringToTypedMap(
        "{KeyOne:1234567890,'KeyTwo':2345678901, Bad:NaN}", String::new, Long::parseLong, ":");
    assertEquals(2, parsed.size());
    assertEquals(List.of("KeyOne", "KeyTwo"), new java.util.ArrayList<>(parsed.keySet()));
    assertEquals(2345678901L, parsed.get("KeyTwo"));
  }

  @Test
  public void jsonEscapesControlCharactersAndNonFiniteNumbers() {
    String json = MapArrayUtil.mapToJson(Map.of("k\n\"1\"", "v\t", "nan", Double.NaN, "inf", Double.POSITIVE_INFINITY));
    assertTrue(json.contains("\"k\\n\\\"1\\\"\":\"v\\t\""), json);
    assertTrue(json.contains("\"nan\":null"), json);
    assertTrue(json.contains("\"inf\":null"), json);
  }

  @Test
  public void clickHouseLiteralEscapesQuotesInKeys() {
    assertEquals("{'it\\'s':1}", MapArrayUtil.mapToJsonRaw(Map.of("it's", 1)));
  }
}
