package ru.dimension.db;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import ru.dimension.db.backend.BerkleyDB;
import ru.dimension.db.config.DBaseConfig;
import ru.dimension.db.core.DStore;
import ru.dimension.db.exception.SqlColMetadataException;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.model.CompareFunction;
import ru.dimension.db.model.filter.CompositeFilter;
import ru.dimension.db.model.filter.FilterCondition;
import ru.dimension.db.model.filter.LogicalOperator;
import ru.dimension.db.model.output.NumericBucketStat;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.SProfile;
import ru.dimension.db.model.profile.TProfile;
import ru.dimension.db.model.profile.cstype.CSType;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.model.profile.cstype.SType;
import ru.dimension.db.model.profile.table.AType;
import ru.dimension.db.model.profile.table.BType;
import ru.dimension.db.model.profile.table.IType;
import ru.dimension.db.model.profile.table.TType;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class DBase16NumericBucketStatsTest {

  @TempDir
  static File databaseDir;

  private final String tableName = "numeric_bucket_stats_test";
  private final long startTime = 1707387748310L;
  private final long second = 1000L;

  private BerkleyDB berkleyDB;
  private DStore dStore;
  private TProfile tProfile;

  @BeforeAll
  public void init() throws Exception {
    berkleyDB = new BerkleyDB(databaseDir.getAbsolutePath(), true);
    DBaseConfig dBaseConfig = new DBaseConfig().setConfigDirectory(databaseDir.getAbsolutePath());
    DBase dBase = new DBase(dBaseConfig, berkleyDB.getStore());
    dStore = dBase.getDStore();

    SProfile sProfile = new SProfile();
    sProfile.setTableName(tableName);
    sProfile.setTableType(TType.TIME_SERIES);
    sProfile.setIndexType(IType.GLOBAL);
    sProfile.setAnalyzeType(AType.ON_LOAD);
    sProfile.setBackendType(BType.BERKLEYDB);
    sProfile.setCompression(false);

    Map<String, CSType> csTypeMap = new LinkedHashMap<>();
    csTypeMap.put("ID", CSType.builder().isTimeStamp(true).sType(SType.RAW)
        .cType(CType.LONG).dType(DataType.LONG).build());
    csTypeMap.put("VALUE", CSType.builder().isTimeStamp(false).sType(SType.RAW)
        .cType(CType.DOUBLE).dType(DataType.DOUBLE).build());
    csTypeMap.put("CLASS", CSType.builder().isTimeStamp(false).sType(SType.RAW)
        .cType(CType.STRING).dType(DataType.STRING).build());

    sProfile.setCsTypeMap(csTypeMap);

    tProfile = dStore.loadDirectTableMetadata(sProfile);

    List<Object> timestamps = new ArrayList<>();
    List<Object> values = new ArrayList<>();
    List<Object> classes = new ArrayList<>();

    for (int i = 0; i < 20; i++) {
      timestamps.add(startTime + i * second);
      values.add((double) (i + 1));
      classes.add(i < 10 ? "A" : "B");
    }

    List<List<Object>> data = new ArrayList<>();
    data.add(timestamps);
    data.add(values);
    data.add(classes);

    dStore.putDataDirect(tableName, data);
  }

  @Test
  public void oneBucketExactStats() throws Exception {
    List<NumericBucketStat> result = dStore.getNumericBucketStats(
        tableName, valueProfile(), null, startTime, startTime + 20 * second, 20 * second,
        new double[]{0.5, 0.9, 0.95, 0.99});

    assertEquals(1, result.size());

    NumericBucketStat stat = result.getFirst();

    assertEquals(startTime, stat.bucketStart());
    assertEquals(startTime + 20 * second, stat.bucketEnd());
    assertEquals(20, stat.count());
    assertEquals(210.0, stat.sum(), 1e-9);
    assertEquals(10.5, stat.avg(), 1e-9);
    assertEquals(1.0, stat.min(), 1e-9);
    assertEquals(20.0, stat.max(), 1e-9);
    assertArrayEquals(new double[]{10, 18, 19, 20}, stat.percentiles(), 1e-9);
  }

  @Test
  public void emptyBucketsAreNan() throws Exception {
    List<NumericBucketStat> result = dStore.getNumericBucketStats(
        tableName, valueProfile(), null, startTime, startTime + 40 * second, 10 * second,
        new double[]{0.5});

    assertEquals(4, result.size());
    assertEquals(55.0, result.get(0).sum(), 1e-9);
    assertEquals(155.0, result.get(1).sum(), 1e-9);
    assertEquals(startTime + 40 * second, result.get(3).bucketEnd());

    for (int i = 2; i < 4; i++) {
      assertTrue(result.get(i).isEmpty());
      assertTrue(Double.isNaN(result.get(i).avg()));
      assertTrue(Double.isNaN(result.get(i).min()));
      assertTrue(Double.isNaN(result.get(i).max()));
      assertTrue(Double.isNaN(result.get(i).percentiles()[0]));
    }
  }

  @Test
  public void filterByClass() throws Exception {
    CompositeFilter filter = new CompositeFilter(
        List.of(new FilterCondition(classProfile(), new String[]{"A"}, CompareFunction.EQUAL)),
        LogicalOperator.AND);

    List<NumericBucketStat> result = dStore.getNumericBucketStats(
        tableName, valueProfile(), filter, startTime, startTime + 20 * second, 20 * second,
        new double[]{0.5, 0.9, 0.99});

    assertEquals(1, result.size());

    NumericBucketStat stat = result.getFirst();

    assertEquals(10, stat.count());
    assertEquals(55.0, stat.sum(), 1e-9);
    assertEquals(5.5, stat.avg(), 1e-9);
    assertEquals(1.0, stat.min(), 1e-9);
    assertEquals(10.0, stat.max(), 1e-9);
    assertArrayEquals(new double[]{5, 9, 10}, stat.percentiles(), 1e-9);
  }

  @Test
  public void windowStartsInsideBlock() throws Exception {
    long begin = startTime + 5 * second;

    List<NumericBucketStat> result = dStore.getNumericBucketStats(
        tableName, valueProfile(), null, begin, startTime + 20 * second, 5 * second,
        new double[]{0.5});

    assertEquals(3, result.size());
    assertEquals(5, result.get(0).count());
    assertEquals(40.0, result.get(0).sum(), 1e-9);
    assertEquals(8.0, result.get(0).avg(), 1e-9);
    assertEquals(65.0, result.get(1).sum(), 1e-9);
    assertEquals(90.0, result.get(2).sum(), 1e-9);
    assertEquals(15, result.stream().mapToLong(NumericBucketStat::count).sum());
  }

  @Test
  public void beginEqualsEndGivesEmptyList() throws Exception {
    assertTrue(dStore.getNumericBucketStats(tableName, valueProfile(), null,
                                             startTime + 5 * second, startTime + 5 * second,
                                             second, new double[]{0.5}).isEmpty());
  }

  @Test
  public void nonNumericColumnIsRejected() {
    assertThrows(SqlColMetadataException.class,
                 () -> dStore.getNumericBucketStats(tableName, classProfile(), null,
                                                    startTime, startTime + 20 * second,
                                                    20 * second, new double[]{0.5}));
  }

  @Test
  public void invalidBucketWidthIsRejected() {
    assertThrows(IllegalArgumentException.class,
                 () -> dStore.getNumericBucketStats(tableName, valueProfile(), null,
                                                    startTime, startTime + 20 * second,
                                                    0, new double[]{0.5}));
  }

  @Test
  public void partialLastBucketHasShorterEnd() throws Exception {
    List<NumericBucketStat> result = dStore.getNumericBucketStats(
        tableName, valueProfile(), null, startTime, startTime + 25 * second, 10 * second,
        new double[]{0.5});

    assertEquals(3, result.size());
    assertEquals(startTime + 20 * second, result.get(1).bucketEnd());
    assertEquals(startTime + 25 * second, result.get(2).bucketEnd());
    assertEquals(0, result.get(2).count());
    assertFalse(result.get(1).isEmpty());
  }

  private CProfile valueProfile() {
    return tProfile.getCProfiles().stream()
        .filter(p -> "VALUE".equals(p.getColName()))
        .findAny()
        .orElseThrow();
  }

  private CProfile classProfile() {
    return tProfile.getCProfiles().stream()
        .filter(p -> "CLASS".equals(p.getColName()))
        .findAny()
        .orElseThrow();
  }

  @AfterAll
  public void closeDb() throws Exception {
    berkleyDB.closeDatabase();
    berkleyDB.removeDirectory();
  }
}
