package ru.dimension.db.storage;

import com.sleepycat.persist.EntityCursor;
import java.io.IOException;
import java.util.List;
import java.util.Map;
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
import ru.dimension.db.storage.bdb.entity.Metadata;
import ru.dimension.db.storage.bdb.entity.MetadataKey;
import ru.dimension.db.util.CachedLastLinkedHashMap;

public interface RawDAO {

  void putMetadata(byte tableId,
                   long blockId,
                   byte[] rawCTypeKeys,
                   int[] rawColIds,
                   int[] enumColIds,
                   int[] histogramColIds);

  void putByte(byte tableId,
               long blockId,
               int[] mapping,
               byte[][] data);

  void putInt(byte tableId,
              long blockId,
              int[] mapping,
              int[][] data);

  void putLong(byte tableId,
               long blockId,
               int[] mapping,
               long[][] data);

  void putFloat(byte tableId,
                long blockId,
                int[] mapping,
                float[][] data);

  void putDouble(byte tableId,
                 long blockId,
                 int[] mapping,
                 double[][] data);

  void putString(byte tableId,
                 long blockId,
                 int[] mapping,
                 String[][] data);

  void putEnum(byte tableId,
               long blockId,
               int[] mapping,
               byte[][] data);

  void putCompressed(byte tableId,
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
                     List<List<String>> rawDataString)
      throws IOException;

  void putCompressed(byte tableId,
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
                     List<List<String>> rawDataString);

  void putCompressed(byte tableId,
                     long blockId,
                     CachedLastLinkedHashMap<Integer, Integer> rawDataTimeStampMapping,
                     List<List<Long>> rawDataTimestamp);

  void putCompressed(byte tableId,
                     long blockId,
                     Map<CType, Map<Integer, List<Object>>> rawDataByType);

  byte[] getRawByte(byte tableId,
                    long blockId,
                    int colId);

  int[] getRawInt(byte tableId,
                  long blockId,
                  int colId);

  float[] getRawFloat(byte tableId,
                      long blockId,
                      int colId);

  long[] getRawLong(byte tableId,
                    long blockId,
                    int colId);

  double[] getRawDouble(byte tableId,
                        long blockId,
                        int colId);

  String[] getRawString(byte tableId,
                        long blockId,
                        int colId);

  List<Long> getListBlockIds(byte tableId,
                             long begin,
                             long end);

  EntityCursor<Metadata> getMetadataEntityCursor(MetadataKey begin,
                                                 MetadataKey end);

  Metadata getMetadata(MetadataKey metadataKey);

  /**
   * Block that may have started before {@code blockId} and therefore may hold rows of the
   * requested range: the greatest block id {@code <= blockId} (inclusive), {@code 0} when none.
   * Callers looking for the block preceding {@code begin} pass {@code begin - 1}.
   */
  long getPreviousBlockId(byte tableId,
                          long blockId);

  /** Smallest block id in [{@code begin}, {@code end}]; {@code Long.MAX_VALUE} when there is none. */
  long getFirstBlockId(byte tableId,
                       int tsColId,
                       long begin,
                       long end);

  /** Greatest block id of the table; {@code 0} when the table is empty. */
  long getLastBlockId(byte tableId);

  /**
   * Greatest timestamp found in [{@code begin}, {@code end}], {@code 0} when there are no rows.
   * The block that started before {@code begin} but holds rows inside the range is considered
   * as well. Despite the name, the returned value is a timestamp, not a block id.
   */
  long getLastBlockId(byte tableId,
                      int tsColId,
                      long begin,
                      long end);

  List<StackedColumn> getStacked(String tableName,
                                 CProfile tsCProfile,
                                 CProfile cProfile,
                                 GroupFunction groupFunction,
                                 CompositeFilter compositeFilter,
                                 long begin,
                                 long end);

  List<StackedColumn> getStackedRegular(String tableName,
                                        CProfile cProfile,
                                        GroupFunction groupFunction,
                                        CompositeFilter compositeFilter,
                                        int limit);

  List<StackedColumn> getStackedPercentile(String tableName,
                                           CProfile tsCProfile,
                                           CProfile cProfile,
                                           GroupFunction groupFunction,
                                           PercentileFunction percentileFunction,
                                           GranularityFunction granularityFunction,
                                           CompositeFilter compositeFilter,
                                           long begin,
                                           long end);

  List<GanttColumnCount> getGanttCount(String tableName,
                                       CProfile tsCProfile,
                                       CProfile firstGrpBy,
                                       CProfile secondGrpBy,
                                       CompositeFilter compositeFilter,
                                       long begin,
                                       long end);

  List<GanttColumnCount> getGanttCountRegular(String tableName,
                                              CProfile firstGrpBy,
                                              CProfile secondGrpBy,
                                              CompositeFilter compositeFilter,
                                              int limit);

  List<GanttColumnSum> getGanttSum(String tableName,
                                   CProfile tsCProfile,
                                   CProfile firstGrpBy,
                                   CProfile secondGrpBy,
                                   CompositeFilter compositeFilter,
                                   long begin,
                                   long end);

  List<GanttColumnSum> getGanttSumRegular(String tableName,
                                          CProfile firstGrpBy,
                                          CProfile secondGrpBy,
                                          CompositeFilter compositeFilter,
                                          int limit);

  List<String> getDistinct(String tableName,
                           CProfile tsCProfile,
                           CProfile cProfile,
                           OrderBy orderBy,
                           CompositeFilter compositeFilter,
                           int limit,
                           long begin,
                           long end);

  List<String> getDistinctRegular(String tableName,
                                  CProfile cProfile,
                                  OrderBy orderBy,
                                  CompositeFilter compositeFilter,
                                  int limit);

  BatchResultSet getBatchResultSet(String tableName,
                                   long begin,
                                   long end,
                                   int fetchSize,
                                   List<CProfile> cProfiles);
}