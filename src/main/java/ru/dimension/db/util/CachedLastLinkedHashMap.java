package ru.dimension.db.util;

import java.io.Serializable;
import java.util.LinkedHashMap;

/**
 * Insertion-ordered map with access to the most recently inserted value.
 *
 * <p>{@link #getLast()} is derived from the insertion order (Java 21 SequencedCollection),
 * so it stays correct for {@code putIfAbsent}, {@code computeIfAbsent}, {@code merge},
 * {@code putAll}, {@code remove} and {@code clear} as well. Re-putting an existing key does
 * not change the insertion order and therefore does not change {@code getLast()}.
 */
public class CachedLastLinkedHashMap<K, V> extends LinkedHashMap<K, V> implements Serializable {

  private static final long serialVersionUID = 1L;

  /**
   * @return value of the most recently inserted entry, or {@code null} when the map is empty
   */
  public V getLast() {
    return isEmpty() ? null : lastEntry().getValue();
  }
}
