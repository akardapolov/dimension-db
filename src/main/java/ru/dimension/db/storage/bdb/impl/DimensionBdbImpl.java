package ru.dimension.db.storage.bdb.impl;

import com.sleepycat.je.UniqueConstraintException;
import com.sleepycat.persist.EntityStore;
import com.sleepycat.persist.EntityCursor;
import com.sleepycat.persist.PrimaryIndex;
import com.sleepycat.persist.SecondaryIndex;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.extern.log4j.Log4j2;
import ru.dimension.db.storage.DimensionDAO;
import ru.dimension.db.storage.bdb.entity.dictionary.DIntDouble;
import ru.dimension.db.storage.bdb.entity.dictionary.DIntLong;
import ru.dimension.db.storage.bdb.entity.dictionary.DIntString;

@Log4j2
public class DimensionBdbImpl implements DimensionDAO {
  private AtomicInteger longIdCounter;
  private AtomicInteger doubleIdCounter;
  private AtomicInteger stringIdCounter;

  private final SecondaryIndex<Long, Integer, DIntLong> secondaryIndexLong;
  private final SecondaryIndex<Double, Integer, DIntDouble> secondaryIndexDouble;
  private final SecondaryIndex<String, Integer, DIntString> secondaryIndexString;
  private final PrimaryIndex<Integer, DIntLong> primaryIndexLong;
  private final PrimaryIndex<Integer, DIntDouble> primaryIndexDouble;
  private final PrimaryIndex<Integer, DIntString> primaryIndexString;

  public DimensionBdbImpl(EntityStore store) {
    this.primaryIndexLong = store.getPrimaryIndex(Integer.class, DIntLong.class);
    this.secondaryIndexLong = store.getSecondaryIndex(primaryIndexLong, Long.class, "value");

    this.primaryIndexDouble = store.getPrimaryIndex(Integer.class, DIntDouble.class);
    this.secondaryIndexDouble = store.getSecondaryIndex(primaryIndexDouble, Double.class, "value");

    this.primaryIndexString = store.getPrimaryIndex(Integer.class, DIntString.class);
    this.secondaryIndexString = store.getSecondaryIndex(primaryIndexString, String.class, "value");

    this.longIdCounter = new AtomicInteger(getMaxKey(primaryIndexLong));
    this.doubleIdCounter = new AtomicInteger(getMaxKey(primaryIndexDouble));
    this.stringIdCounter = new AtomicInteger(getMaxKey(primaryIndexString));
  }

  private static int getMaxKey(PrimaryIndex<Integer, ?> primaryIndex) {
    try (EntityCursor<Integer> keys = primaryIndex.keys()) {
      Integer last = keys.last();
      return last != null ? last : 0;
    }
  }

  @Override
  public int getOrLoad(double value) {
    // First try: Fast-path for existing values
    DIntDouble entity = secondaryIndexDouble.get(value);
    if (entity != null) {
      return entity.getParam();
    }

    // Second try: Attempt insertion with new ID
    while (true) {
      int newId = doubleIdCounter.incrementAndGet();
      try {
        if (primaryIndexDouble.putNoOverwrite(new DIntDouble(newId, value))) {
          return newId;
        }
      } catch (UniqueConstraintException e) {
        // Collision: Value added concurrently
        return secondaryIndexDouble.get(value).getParam();
      }
      // Occupied id: skip it and try the next one
    }
  }

  @Override
  public int getOrLoad(String value) {
    // First try: Fast-path for existing values
    DIntString entity = secondaryIndexString.get(value);
    if (entity != null) {
      return entity.getParam();
    }

    // Second try: Attempt insertion with new ID
    while (true) {
      int newId = stringIdCounter.incrementAndGet();
      try {
        if (primaryIndexString.putNoOverwrite(new DIntString(newId, value))) {
          return newId;
        }
      } catch (UniqueConstraintException e) {
        return secondaryIndexString.get(value).getParam();
      }
    }
  }

  @Override
  public int getOrLoad(long value) {
    // First try: Fast-path for existing values
    DIntLong entity = secondaryIndexLong.get(value);
    if (entity != null) {
      return entity.getParam();
    }

    // Second try: Attempt insertion with new ID
    while (true) {
      int newId = longIdCounter.incrementAndGet();
      try {
        if (primaryIndexLong.putNoOverwrite(new DIntLong(newId, value))) {
          return newId;
        }
      } catch (UniqueConstraintException e) {
        return secondaryIndexLong.get(value).getParam();
      }
    }
  }

  @Override
  public String getStringById(int key) {
    DIntString entity = this.primaryIndexString.get(key);
    if (entity == null) {
      throw new IllegalStateException("No string dictionary entry for id=" + key);
    }
    return entity.getValue();
  }

  @Override
  public double getDoubleById(int key) {
    DIntDouble entity = this.primaryIndexDouble.get(key);
    if (entity == null) {
      throw new IllegalStateException("No double dictionary entry for id=" + key);
    }
    return entity.getValue();
  }

  @Override
  public long getLongById(int key) {
    DIntLong entity = this.primaryIndexLong.get(key);
    if (entity == null) {
      throw new IllegalStateException("No long dictionary entry for id=" + key);
    }
    return entity.getValue();
  }
}
