package ru.dimension.db.storage.pqsql;

import com.sleepycat.persist.EntityCursor;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.dbcp2.BasicDataSource;
import ru.dimension.db.core.metamodel.MetaModelApi;
import ru.dimension.db.model.GranularityFunction;
import ru.dimension.db.model.GroupFunction;
import ru.dimension.db.model.OrderBy;
import ru.dimension.db.model.PercentileFunction;
import ru.dimension.db.model.filter.CompositeFilter;
import ru.dimension.db.model.output.GanttColumnCount;
import ru.dimension.db.model.output.GanttColumnSum;
import ru.dimension.db.model.output.StackedColumn;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.sql.BatchResultSet;
import ru.dimension.db.storage.RawDAO;
import ru.dimension.db.storage.bdb.entity.Metadata;
import ru.dimension.db.storage.bdb.entity.MetadataKey;
import ru.dimension.db.storage.common.QueryJdbcApi;
import ru.dimension.db.storage.dialect.DatabaseDialect;
import ru.dimension.db.storage.dialect.PgSqlDialect;
import ru.dimension.db.util.CachedLastLinkedHashMap;

@Log4j2
public class RawPgSqlImpl extends QueryJdbcApi implements RawDAO {

  private final MetaModelApi metaModelApi;
  private final DatabaseDialect databaseDialect;

  private final Map<Byte, Metadata> primaryIndex;

  public RawPgSqlImpl(MetaModelApi metaModelApi,
                      BasicDataSource basicDataSource) {
    super(basicDataSource);

    this.metaModelApi = metaModelApi;

    this.databaseDialect = new PgSqlDialect();
    this.primaryIndex = new java.util.concurrent.ConcurrentHashMap<>();
  }

  @Override
  public void putMetadata(byte tableId,
                          long blockId,
                          byte[] rawCTypeKeys,
                          int[] rawColIds,
                          int[] enumColIds,
                          int[] histogramColIds) {
    MetadataKey metadataKey = new MetadataKey(tableId, blockId);
    this.primaryIndex.put(tableId, new Metadata(metadataKey, rawCTypeKeys, rawColIds, enumColIds, histogramColIds));
  }

  @Override
  public void putByte(byte tableId,
                      long blockId,
                      int[] mapping,
                      byte[][] data) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public void putInt(byte tableId,
                     long blockId,
                     int[] mapping,
                     int[][] data) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public void putLong(byte tableId,
                      long blockId,
                      int[] mapping,
                      long[][] data) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public void putFloat(byte tableId,
                       long blockId,
                       int[] mapping,
                       float[][] data) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public void putDouble(byte tableId,
                        long blockId,
                        int[] mapping,
                        double[][] data) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public void putString(byte tableId,
                        long blockId,
                        int[] mapping,
                        String[][] data) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public void putEnum(byte tableId,
                      long blockId,
                      int[] mapping,
                      byte[][] data) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public void putCompressed(byte tableId,
                            long blockId,
                            List<Integer> rawDataTimeStampMapping,
                            List<List<Long>> rawDataTimestamp,
                            List<Integer> rawDataIntMapping,
                            List<List<Integer>> rawDataInt,
                            List<Integer> rawDataLongMapping,
                            List<List<Long>> rawDataLong,
                            List<Integer> rawDataFloatMapping,
                            List<List<Float>> rawDataFloat,
                            List<Integer> rawDataDoubleMapping,
                            List<List<Double>> rawDataDouble,
                            List<Integer> rawDataStringMapping,
                            List<List<String>> rawDataString) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public void putCompressed(byte tableId,
                            long blockId,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataTimeStampMapping,
                            List<List<Long>> rawDataTimestamp,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataIntMapping,
                            List<List<Integer>> rawDataInt,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataLongMapping,
                            List<List<Long>> rawDataLong,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataFloatMapping,
                            List<List<Float>> rawDataFloat,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataDoubleMapping,
                            List<List<Double>> rawDataDouble,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataStringMapping,
                            List<List<String>> rawDataString) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public void putCompressed(byte tableId,
                            long blockId,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataTimeStampMapping,
                            List<List<Long>> rawDataTimestamp) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public void putCompressed(byte tableId,
                            long blockId,
                            Map<CType, Map<Integer, List<Object>>> rawDataByType) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public byte[] getRawByte(byte tableId,
                           long blockId,
                           int colId) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public int[] getRawInt(byte tableId,
                         long blockId,
                         int colId) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public long[] getRawLong(byte tableId,
                           long blockId,
                           int colId) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public float[] getRawFloat(byte tableId,
                             long blockId,
                             int colId) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public double[] getRawDouble(byte tableId,
                               long blockId,
                               int colId) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public String[] getRawString(byte tableId,
                               long blockId,
                               int colId) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public List<Long> getListBlockIds(byte tableId,
                                    long begin,
                                    long end) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public EntityCursor<Metadata> getMetadataEntityCursor(MetadataKey begin,
                                                        MetadataKey end) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public Metadata getMetadata(MetadataKey metadataKey) {
    Metadata metadata = primaryIndex.get(metadataKey.getTableId());

    if (metadata == null) {
      log.info("No data found for metadata key -> " + metadataKey);
      return new Metadata();
    }

    return metadata;
  }

  @Override
  public long getPreviousBlockId(byte tableId,
                                 long blockId) {
    return getLastBlockIdLocal(tableId, 0L, blockId);
  }

  @Override
  public long getFirstBlockId(byte tableId,
                              int tsColId,
                              long begin,
                              long end) {
    return getFirstBlockIdLocal(tableId, begin, end);
  }

  @Override
  public long getLastBlockId(byte tableId) {
    return getLastBlockIdLocal(tableId, 0L, Long.MAX_VALUE);
  }

  @Override
  public long getLastBlockId(byte tableId,
                             int tsColId,
                             long begin,
                             long end) {
    return getLastBlockIdLocal(tableId, begin, end);
  }

  @Override
  public List<StackedColumn> getStacked(String tableName,
                                        CProfile tsCProfile,
                                        CProfile cProfile,
                                        GroupFunction groupFunction,
                                        CompositeFilter compositeFilter,
                                        long begin,
                                        long end) {
    return getStackedCommon(tableName, tsCProfile, cProfile, groupFunction, compositeFilter, begin, end, databaseDialect);
  }

  @Override
  public List<StackedColumn> getStackedRegular(String tableName,
                                               CProfile cProfile,
                                               GroupFunction groupFunction,
                                               CompositeFilter compositeFilter,
                                               int limit) {
    return getStackedCommonRegular(tableName, cProfile, groupFunction, compositeFilter, limit, databaseDialect);
  }

  @Override
  public List<StackedColumn> getStackedPercentile(String tableName,
                                                  CProfile tsCProfile,
                                                  CProfile cProfile,
                                                  GroupFunction groupFunction,
                                                  PercentileFunction percentileFunction,
                                                  GranularityFunction granularityFunction,
                                                  CompositeFilter compositeFilter,
                                                  long begin,
                                                  long end) {
    if (GroupFunction.COUNT.equals(groupFunction)) {
      return getStackedPercentileCountCommon(tableName, tsCProfile, cProfile, percentileFunction,
                                             granularityFunction, compositeFilter, begin, end,
                                             databaseDialect);
    }
    return getStackedPercentileNumericCommon(tableName, tsCProfile, cProfile, percentileFunction,
                                             compositeFilter, begin, end, databaseDialect);
  }

  @Override
  public List<GanttColumnCount> getGanttCount(String tableName,
                                              CProfile tsCProfile,
                                              CProfile firstGrpBy,
                                              CProfile secondGrpBy,
                                              CompositeFilter compositeFilter,
                                              long begin,
                                              long end) {
    return getGanttCountCommon(tableName, tsCProfile, firstGrpBy, secondGrpBy, compositeFilter, begin, end, databaseDialect);
  }

  @Override
  public List<GanttColumnCount> getGanttCountRegular(String tableName,
                                                     CProfile firstGrpBy,
                                                     CProfile secondGrpBy,
                                                     CompositeFilter compositeFilter,
                                                     int limit) {
    return getGanttCountCommonRegular(tableName, firstGrpBy, secondGrpBy, compositeFilter, limit, databaseDialect);
  }

  @Override
  public List<GanttColumnSum> getGanttSum(String tableName,
                                          CProfile tsCProfile,
                                          CProfile firstGrpBy,
                                          CProfile secondGrpBy,
                                          CompositeFilter compositeFilter,
                                          long begin,
                                          long end) {
    return getGanttSumCommon(tableName, tsCProfile, firstGrpBy, secondGrpBy,
                             compositeFilter, begin, end, databaseDialect);
  }

  @Override
  public List<GanttColumnSum> getGanttSumRegular(String tableName,
                                                 CProfile firstGrpBy,
                                                 CProfile secondGrpBy,
                                                 CompositeFilter compositeFilter,
                                                 int limit) {
    return getGanttSumCommonRegular(tableName, firstGrpBy, secondGrpBy, compositeFilter, limit, databaseDialect);
  }

  @Override
  public List<String> getDistinct(String tableName,
                                  CProfile tsCProfile,
                                  CProfile cProfile,
                                  OrderBy orderBy,
                                  CompositeFilter compositeFilter,
                                  int limit,
                                  long begin,
                                  long end) {
    checkDataType(cProfile, "BYTEA");
    checkDataType(cProfile, "LOB");

    if (compositeFilter != null && !compositeFilter.getConditions().isEmpty()) {
      return getDistinctCommon(tableName, tsCProfile, cProfile, orderBy,
                               compositeFilter, limit, begin, end, databaseDialect);
    } else {
      return getDistinctCommon(tableName, tsCProfile, cProfile, orderBy, limit, begin, end, databaseDialect);
    }
  }

  @Override
  public List<String> getDistinctRegular(String tableName,
                                         CProfile cProfile,
                                         OrderBy orderBy,
                                         CompositeFilter compositeFilter,
                                         int limit) {
    checkDataType(cProfile, "BYTEA");
    checkDataType(cProfile, "LOB");
    return getDistinctCommonRegular(tableName, cProfile, orderBy, compositeFilter, limit, databaseDialect);
  }

  @Override
  public BatchResultSet getBatchResultSet(String tableName,
                                          long begin,
                                          long end,
                                          int fetchSize,
                                          List<CProfile> cProfiles) {
    return getBatchResultSetCommon(tableName, begin, end, fetchSize, cProfiles, databaseDialect);
  }

  private long getFirstBlockIdLocal(byte tableId,
                                    long begin,
                                    long end) {
    String tableName = metaModelApi.getTableName(tableId);
    CProfile tsCProfile = metaModelApi.getTimestampCProfile(tableName);

    if (tsCProfile == null) {
      return 0L;
    }

    return getFirstBlockIdLocal(tableName, tsCProfile, begin, end, databaseDialect);
  }

  private long getLastBlockIdLocal(byte tableId,
                                   long begin,
                                   long end) {
    String tableName = metaModelApi.getTableName(tableId);
    CProfile tsCProfile = metaModelApi.getTimestampCProfile(tableName);

    if (tsCProfile == null) {
      return getRowCount(tableName);
    }

    return getLastBlockIdLocal(tableName, tsCProfile, begin, end, databaseDialect);
  }
}