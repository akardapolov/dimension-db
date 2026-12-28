package ru.dimension.db.storage.helper;

import ru.dimension.db.util.CachedLastLinkedHashMap;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Bytes are issued sequentially from -128 (Byte.MIN_VALUE), so byte b maps to
 * dictionary index b - Byte.MIN_VALUE for the full 0..255 range. Decoding must
 * not collapse bytes -128 and 0 onto the same index.
 */
public class EnumHelperBug1Test {

  private static int[] buildDictionary(int count) {
    int[] values = new int[count];
    for (int i = 0; i < count; i++) {
      values[i] = 1_000_000 + i;
    }
    return values;
  }

  private static byte[] buildCodes(int count) {
    byte[] codes = new byte[count];
    for (int i = 0; i < count; i++) {
      codes[i] = (byte) (Byte.MIN_VALUE + i);
    }
    return codes;
  }

  @Test
  public void roundTrip128() {
    int[] dict = buildDictionary(128);
    byte[] codes = buildCodes(128);
    for (int i = 0; i < 128; i++) {
      assertEquals(dict[i], EnumHelper.getIndexValue(dict, codes[i]));
    }
  }

  @Test
  public void roundTrip129() {
    int[] dict = buildDictionary(129);
    byte[] codes = buildCodes(129);
    // 129th value has code 0 and must decode to dict[128], not dict[0]
    assertEquals(dict[128], EnumHelper.getIndexValue(dict, codes[128]));
  }

  @Test
  public void roundTrip256() {
    int[] dict = buildDictionary(256);
    byte[] codes = buildCodes(256);
    for (int i = 0; i < 256; i++) {
      assertEquals(dict[i], EnumHelper.getIndexValue(dict, codes[i]));
    }
  }

  @Test
  public void roundTrip257ViaWriterDictionary() {
    // Full writer-side emulation with 257 distinct values (256 + overflow attempt is
    // handled by UStore; here we verify decode of the full code range for a 257-value dict,
    // including the boundary code 127 -> dict[255]).
    int[] dict = buildDictionary(257);
    byte[] codes = buildCodes(256);
    for (int i = 0; i < 256; i++) {
      assertEquals(dict[i], EnumHelper.getIndexValue(dict, codes[i]));
    }
    assertEquals(dict[255], EnumHelper.getIndexValue(dict, Byte.MAX_VALUE));
  }

  @Test
  public void getByteValueIssuesSequentialCodesFromMinus128() throws Exception {
    CachedLastLinkedHashMap<Integer, Byte> values = new CachedLastLinkedHashMap<>();
    int[] ints = new int[130];
    byte[] bytes = new byte[130];
    for (int i = 0; i < 130; i++) {
      ints[i] = 500 + i;
      bytes[i] = EnumHelper.getByteValue(values, ints[i]);
    }
    // Codes must be strictly increasing from Byte.MIN_VALUE
    assertEquals(Byte.MIN_VALUE, bytes[0]);
    assertEquals((byte) 1, bytes[129]); // 130th value -> code 1
    assertArrayEquals(new int[]{500, 629}, new int[]{
        EnumHelper.getIndexValue(buildDictionaryFromMap(values), bytes[0]),
        EnumHelper.getIndexValue(buildDictionaryFromMap(values), bytes[129])
    });
  }

  private static int[] buildDictionaryFromMap(CachedLastLinkedHashMap<Integer, Byte> values) {
    int[] arr = new int[values.size()];
    int i = 0;
    for (Integer key : values.keySet()) {
      arr[i++] = key;
    }
    return arr;
  }
}
