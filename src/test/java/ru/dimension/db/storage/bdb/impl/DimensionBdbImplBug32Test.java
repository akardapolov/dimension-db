package ru.dimension.db.storage.bdb.impl;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.dimension.db.backend.BerkleyDB;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Dictionary id counters initialized as count() + 1 collide with occupied keys when
 * there are gaps in ids; putNoReturn silently overwrites existing dictionary entries.
 */
public class DimensionBdbImplBug32Test {

  private BerkleyDB bdb;
  private DimensionBdbImpl dimensionBdb;
  private String directory;

  @BeforeEach
  public void setUp() throws IOException {
    directory = Files.createTempDirectory("dimension-bug32").toString();
    bdb = new BerkleyDB(directory, true);
    dimensionBdb = new DimensionBdbImpl(bdb.getStore());
  }

  @AfterEach
  public void tearDown() throws IOException {
    bdb.removeDirectory();
  }

  @Test
  public void reOpenMustNotOverwriteExistingDictionaryValues() {
    // 1. Load values, note ids
    int idA = dimensionBdb.getOrLoad("alpha");
    int idB = dimensionBdb.getOrLoad("beta");
    int idC = dimensionBdb.getOrLoad("gamma");

    // 2. Simulate historical id gap: id 13 was used in the past (a concurrent duplicate
    //    incremented the counter and its id was later reused by a new value), ids 4..12 missing.
    com.sleepycat.persist.PrimaryIndex<Integer, ru.dimension.db.storage.bdb.entity.dictionary.DIntString> pIdx =
        bdb.getStore().getPrimaryIndex(Integer.class, ru.dimension.db.storage.bdb.entity.dictionary.DIntString.class);
    pIdx.putNoReturn(new ru.dimension.db.storage.bdb.entity.dictionary.DIntString(13, "skip"));

    // Reopen: counter must be initialized from the maximum existing key, not count()+1
    bdb.closeDatabase();
    try {
      bdb = new BerkleyDB(directory, false);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    DimensionBdbImpl reopened = new DimensionBdbImpl(bdb.getStore());

    // Add enough new values after restart to walk the counter over the gap at id 13.
    // With the buggy counter (count()+1 = 5) the id 13 is reached and "skip" gets overwritten.
    int[] newIds = new int[15];
    for (int i = 0; i < newIds.length; i++) {
      newIds[i] = reopened.getOrLoad("delta-" + i);
    }

    // Old values must stay intact
    assertEquals("alpha", reopened.getStringById(idA));
    assertEquals("beta", reopened.getStringById(idB));
    assertEquals("gamma", reopened.getStringById(idC));
    assertEquals("skip", reopened.getStringById(13));
    // New values must be readable and stable
    for (int i = 0; i < newIds.length; i++) {
      assertEquals("delta-" + i, reopened.getStringById(newIds[i]));
    }
  }

  @Test
  public void getByIdMissingKeyThrowsClearException() {
    RuntimeException stringEx = assertThrows(IllegalStateException.class,
        () -> dimensionBdb.getStringById(999999));
    RuntimeException longEx = assertThrows(IllegalStateException.class,
        () -> dimensionBdb.getLongById(999999));
    RuntimeException doubleEx = assertThrows(IllegalStateException.class,
        () -> dimensionBdb.getDoubleById(999999));

    org.junit.jupiter.api.Assertions.assertTrue(stringEx.getMessage().contains("999999"));
    org.junit.jupiter.api.Assertions.assertTrue(longEx.getMessage().contains("999999"));
    org.junit.jupiter.api.Assertions.assertTrue(doubleEx.getMessage().contains("999999"));
  }

  @Test
  public void longAndDoubleDictionariesAlsoSurviveRestartWithGaps() {
    List<Integer> longIds = new ArrayList<>();
    for (long v = 0; v < 5; v++) {
      longIds.add(dimensionBdb.getOrLoad(v));
    }
    int dId = dimensionBdb.getOrLoad(3.14);

    com.sleepycat.persist.PrimaryIndex<Integer, ru.dimension.db.storage.bdb.entity.dictionary.DIntLong> pLong =
        bdb.getStore().getPrimaryIndex(Integer.class, ru.dimension.db.storage.bdb.entity.dictionary.DIntLong.class);
    com.sleepycat.persist.PrimaryIndex<Integer, ru.dimension.db.storage.bdb.entity.dictionary.DIntDouble> pDouble =
        bdb.getStore().getPrimaryIndex(Integer.class, ru.dimension.db.storage.bdb.entity.dictionary.DIntDouble.class);
    pLong.putNoReturn(new ru.dimension.db.storage.bdb.entity.dictionary.DIntLong(7, 777L));
    pDouble.putNoReturn(new ru.dimension.db.storage.bdb.entity.dictionary.DIntDouble(2, 55.5));

    reopen();

    int newLong = dimensionBdb.getOrLoad(888L);
    int newDouble = dimensionBdb.getOrLoad(9.99);

    for (int i = 0; i < longIds.size(); i++) {
      assertEquals((long) i, dimensionBdb.getLongById(longIds.get(i)));
    }
    assertEquals(3.14, dimensionBdb.getDoubleById(dId));
    assertEquals(777L, dimensionBdb.getLongById(7));
    assertEquals(55.5, dimensionBdb.getDoubleById(2));
    assertEquals(888L, dimensionBdb.getLongById(newLong));
    assertEquals(9.99, dimensionBdb.getDoubleById(newDouble));
  }

  private void reopen() {
    try {
      bdb.closeDatabase();
      bdb = new BerkleyDB(directory, false);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    dimensionBdb = new DimensionBdbImpl(bdb.getStore());
  }
}
