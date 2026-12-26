package ru.dimension.db.service.store;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.service.CommonServiceApi;
import ru.dimension.db.util.CachedLastLinkedHashMap;

/**
 * Timestamp column buffer of one block (the first timestamp column of the table).
 *
 * <p>Input rows are not required to be sorted: {@code getBlockId()} is the minimum and
 * {@code getTail()} is the maximum timestamp of the block, so the block key covers every
 * row it holds. Rows are still expected to arrive with consecutive {@code iR} indexes.
 */
@Getter
public class TStore extends CommonServiceApi {

  private final int initialCapacity;

  private final List<List<Long>> rawData;
  private final CachedLastLinkedHashMap<Integer, Integer> mapping;

  private long blockId = Long.MAX_VALUE;
  private long tail = Long.MIN_VALUE;

  public TStore(int initialCapacity,
                List<CProfile> cProfiles) {
    this.initialCapacity = initialCapacity;

    rawData = new ArrayList<>(this.initialCapacity);
    mapping = new CachedLastLinkedHashMap<>();

    fillArrayList(rawData, 1);
    fillTimestampMap(cProfiles, mapping);
  }

  /**
   * The mapping is keyed by colId (see fillTimestampMap), so the column
   * is addressed by colId, not by its position in the cProfiles list.
   */
  public void add(int colId,
                  int iR,
                  long key) {
    Integer slot = mapping.get(colId);
    if (slot == null) {
      throw new IllegalArgumentException("Column is not a timestamp column: colId=" + colId);
    }
    this.rawData.get(slot).add(iR, key);
    blockId = Math.min(blockId, key);
    tail = Math.max(tail, key);
  }

  public int size() {
    return this.rawData.getFirst().size();
  }

  public int[] mappingToArray() {
    return this.mapping.keySet().stream().mapToInt(i -> i).toArray();
  }

  public long[][] dataToArray() {
    return getArrayLong(rawData);
  }
}
