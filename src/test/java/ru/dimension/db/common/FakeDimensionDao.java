package ru.dimension.db.common;

import java.util.HashMap;
import java.util.Map;
import ru.dimension.db.storage.DimensionDAO;

/**
 * Mirrors DimensionBdbImpl — three dictionaries with INDEPENDENT id counters,
 * so the same id can point to different values in string/long/double dictionaries.
 */
public class FakeDimensionDao implements DimensionDAO {
  private final Map<String, Integer> strings = new HashMap<>();
  private final Map<Long, Integer> longs = new HashMap<>();
  private final Map<Double, Integer> doubles = new HashMap<>();
  private int nextStringId = 1;
  private int nextLongId = 1;
  private int nextDoubleId = 1;

  @Override
  public int getOrLoad(String value) {
    return strings.computeIfAbsent(value, k -> nextStringId++);
  }

  @Override
  public int getOrLoad(double value) {
    return doubles.computeIfAbsent(value, k -> nextDoubleId++);
  }

  @Override
  public int getOrLoad(long value) {
    return longs.computeIfAbsent(value, k -> nextLongId++);
  }

  @Override
  public String getStringById(int key) {
    return strings.entrySet().stream()
        .filter(e -> e.getValue() == key)
        .map(Map.Entry::getKey)
        .findFirst()
        .orElseThrow(() -> new IllegalStateException("No string dictionary entry for id=" + key));
  }

  @Override
  public double getDoubleById(int key) {
    return doubles.entrySet().stream()
        .filter(e -> e.getValue() == key)
        .map(Map.Entry::getKey)
        .findFirst()
        .orElseThrow(() -> new IllegalStateException("No double dictionary entry for id=" + key));
  }

  @Override
  public long getLongById(int key) {
    return longs.entrySet().stream()
        .filter(e -> e.getValue() == key)
        .map(Map.Entry::getKey)
        .findFirst()
        .orElseThrow(() -> new IllegalStateException("No long dictionary entry for id=" + key));
  }
}
