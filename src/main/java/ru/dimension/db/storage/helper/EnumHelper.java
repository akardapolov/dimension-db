package ru.dimension.db.storage.helper;

import ru.dimension.db.exception.EnumByteExceedException;
import ru.dimension.db.util.CachedLastLinkedHashMap;

public class EnumHelper {

  public static byte getByteValue(CachedLastLinkedHashMap<Integer, Byte> values,
                                  int valueInt)
      throws EnumByteExceedException {
    if (values.isEmpty()) {
      values.put(valueInt, Byte.MIN_VALUE);
      return Byte.MIN_VALUE;
    }

    if (values.get(valueInt) != null) {
      return values.get(valueInt);
    } else {
      if (values.getLast() == Byte.MAX_VALUE) {
        throw new EnumByteExceedException("Exceed number of distinct values for column");
      }

      byte value = (byte) (values.getLast() + 1);
      values.put(valueInt, value);

      return value;
    }
  }

  public static int getIndexValue(int[] values,
                                  byte valueByte) {
    // Codes are issued sequentially starting from Byte.MIN_VALUE,
    // so byte b maps to dictionary index b - Byte.MIN_VALUE for the whole 0..255 range.
    return values[valueByte - Byte.MIN_VALUE];
  }
}
