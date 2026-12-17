package ru.dimension.db.service.impl;

import static ru.dimension.db.util.MapArrayUtil.parseStringToTypedArray;
import static ru.dimension.db.util.MapArrayUtil.parseStringToTypedMap;

import com.sleepycat.persist.EntityCursor;
import java.text.Collator;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveAction;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import lombok.extern.log4j.Log4j2;
import ru.dimension.db.core.metamodel.MetaModelApi;
import ru.dimension.db.exception.BeginEndWrongOrderException;
import ru.dimension.db.exception.SqlColMetadataException;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.model.GranularityFunction;
import ru.dimension.db.model.GroupFunction;
import ru.dimension.db.model.OrderBy;
import ru.dimension.db.model.PercentileFunction;
import ru.dimension.db.model.filter.CompositeFilter;
import ru.dimension.db.model.filter.FilterCondition;
import ru.dimension.db.model.output.GanttColumnCount;
import ru.dimension.db.model.output.GanttColumnSum;
import ru.dimension.db.model.output.NumericBucketStat;
import ru.dimension.db.model.output.StackedColumn;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.model.profile.cstype.SType;
import ru.dimension.db.model.profile.table.BType;
import ru.dimension.db.model.profile.table.TType;
import ru.dimension.db.service.CommonServiceApi;
import ru.dimension.db.service.GroupByService;
import ru.dimension.db.service.mapping.Mapper;
import ru.dimension.db.storage.Converter;
import ru.dimension.db.storage.EnumDAO;
import ru.dimension.db.storage.HistogramDAO;
import ru.dimension.db.storage.RawDAO;
import ru.dimension.db.storage.bdb.entity.Metadata;
import ru.dimension.db.storage.bdb.entity.MetadataKey;
import ru.dimension.db.storage.format.StorageContext;
import ru.dimension.db.storage.format.StorageManager;
import ru.dimension.db.util.MapArrayUtil;
import ru.dimension.db.util.NumericBucketAggregator;
import ru.dimension.db.util.PercentileUtil;

@Log4j2
public class GroupByServiceImpl extends CommonServiceApi implements GroupByService {

  private static final int DEFAULT_REGULAR_LIMIT = 100000;

  private final MetaModelApi metaModelApi;
  private final Converter converter;
  private final HistogramDAO histogramDAO;
  private final RawDAO rawDAO;
  private final EnumDAO enumDAO;

  private final StorageManager storageManager;

  public GroupByServiceImpl(MetaModelApi metaModelApi,
                            Converter converter,
                            HistogramDAO histogramDAO,
                            RawDAO rawDAO,
                            EnumDAO enumDAO) {
    this.metaModelApi = metaModelApi;
    this.converter = converter;
    this.histogramDAO = histogramDAO;
    this.rawDAO = rawDAO;
    this.enumDAO = enumDAO;
    this.storageManager = new StorageManager();
  }

  @Override
  public List<StackedColumn> getStacked(String tableName,
                                        CProfile cProfile,
                                        GroupFunction groupFunction,
                                        CompositeFilter compositeFilter,
                                        long begin,
                                        long end) throws SqlColMetadataException {

    if (cProfile.getCsType().isTimeStamp()) {
      throw new SqlColMetadataException("Not supported for timestamp column..");
    }

    boolean mapColumn = DataType.MAP.equals(cProfile.getCsType().getDType());

    if (!mapColumn && (groupFunction == GroupFunction.SUM || groupFunction == GroupFunction.AVG)) {
      CType cType = cProfile.getCsType().getCType();
      if (!(cType == CType.INT || cType == CType.LONG || cType == CType.FLOAT || cType == CType.DOUBLE)) {
        throw new RuntimeException("Group function " + groupFunction + " not supported for non-numeric column: " + cProfile.getColName());
      }
    }

    BType bType = metaModelApi.getBackendType(tableName);
    TType tType = metaModelApi.getTableType(tableName);

    if (!BType.BERKLEYDB.equals(bType)) {
      if (TType.REGULAR.equals(tType)) {
        int limit = computeRegularLimit(begin, end);
        return rawDAO.getStackedRegular(tableName, cProfile, groupFunction, compositeFilter, limit);
      }
      CProfile tsProfile = metaModelApi.getTimestampCProfile(tableName);
      return rawDAO.getStacked(tableName, tsProfile, cProfile, groupFunction, compositeFilter, begin, end);
    }

    CProfile tsProfile = metaModelApi.getTimestampCProfile(tableName);

    if (!tsProfile.getCsType().isTimeStamp()) {
      throw new SqlColMetadataException("Timestamp column not defined..");
    }

    byte tableId = metaModelApi.getTableId(tableName);
    int tsColId = tsProfile.getColId();

    long previousBlockId = this.rawDAO.getPreviousBlockId(tableId, begin);
    Map.Entry<MetadataKey, MetadataKey> keyEntry = getMetadataKeyPair(tableId, begin, end, previousBlockId);

    List<StackedColumn> result = new ArrayList<>();

    boolean aggregateAsSingle = !mapColumn && (groupFunction == GroupFunction.SUM || groupFunction == GroupFunction.AVG);
    double totalSum = 0.0;
    int totalCount = 0;
    boolean anyAccepted = false;

    try (EntityCursor<Metadata> cursor = rawDAO.getMetadataEntityCursor(keyEntry.getKey(), keyEntry.getValue())) {
      Metadata columnKey;

      while ((columnKey = cursor.next()) != null) {
        long blockId = columnKey.getMetadataKey().getBlockId();
        long[] timestamps = rawDAO.getRawLong(tableId, blockId, tsColId);

        StorageContext context = StorageContext.builder()
            .tableId(tableId)
            .blockId(blockId)
            .timestamps(timestamps)
            .rawDAO(rawDAO)
            .enumDAO(enumDAO)
            .histogramDAO(histogramDAO)
            .converter(converter)
            .build();

        SType targetSType = getSType(cProfile.getColId(), columnKey);

        Map<FilterCondition, String[]> filterCache = buildFilterCacheWithFormats(compositeFilter, context, columnKey);
        BitSet acceptedRows = acceptedRows(timestamps, begin, end, compositeFilter, filterCache);

        if (acceptedRows.isEmpty()) {
          continue;
        }

        switch (groupFunction) {
          case COUNT: {
            processStackedCount(context, cProfile, targetSType, acceptedRows, blockId, timestamps, result, compositeFilter);
            break;
          }
          case SUM:
          case AVG: {
            if (mapColumn) {
              processStackedMapAggregate(context, cProfile, targetSType, acceptedRows, blockId, timestamps,
                                         result, compositeFilter, groupFunction);
              break;
            }
            try {
              double[] targetValues = storageManager.readDoubleValues(context, cProfile, targetSType);
              for (int i = acceptedRows.nextSetBit(0); i >= 0 && i < targetValues.length; i = acceptedRows.nextSetBit(i + 1)) {
                totalSum += targetValues[i];
                totalCount++;
              }
              anyAccepted = true;
            } catch (Exception e) {
              log.error("Failed to fetch numeric values for '{}' using SType '{}': {}",
                        cProfile.getColName(), targetSType, e.toString(), e);
              throw new RuntimeException("Failed to compute " + groupFunction + " for " + cProfile.getColName(), e);
            }
            break;
          }
          default:
            throw new RuntimeException("Group function not supported: " + groupFunction);
        }
      }
    } catch (RuntimeException re) {
      throw re;
    } catch (Exception e) {
      log.error("Error processing stacked data: ", e);
    }

    if (aggregateAsSingle && anyAccepted) {
      StackedColumn column = StackedColumn.builder()
          .key(begin)
          .tail(end)
          .build();
      if (groupFunction == GroupFunction.SUM) {
        column.setKeySum(new HashMap<>());
        column.getKeySum().put(cProfile.getColName(), totalSum);
      } else {
        double average = (totalCount > 0) ? (totalSum / totalCount) : 0.0;
        column.setKeyAvg(new HashMap<>());
        column.getKeyAvg().put(cProfile.getColName(), average);
      }
      result.add(column);
    }

    return result;
  }

  private void processStackedCount(StorageContext context,
                                   CProfile cProfile,
                                   SType sType,
                                   BitSet acceptedRows,
                                   long blockId,
                                   long[] timestamps,
                                   List<StackedColumn> result,
                                   CompositeFilter compositeFilter) {
    try {
      String[] targetValues = storageManager.readStringValues(context, cProfile, sType);
      Map<String, Integer> valueCounts = new LinkedHashMap<>();

      for (int i = acceptedRows.nextSetBit(0); i >= 0 && i < targetValues.length; i = acceptedRows.nextSetBit(i + 1)) {
        String value = targetValues[i] != null ? targetValues[i] : "";
        value = formatFloatingPoint(value, cProfile.getCsType().getCType());
        processValueByDataType(value, valueCounts, cProfile, compositeFilter);
      }

      if (!valueCounts.isEmpty()) {
        long lastTimestamp = timestamps.length > 0 ? timestamps[timestamps.length - 1] : blockId;
        StackedColumn column = StackedColumn.builder()
            .key(blockId)
            .tail(lastTimestamp)
            .keyCount(valueCounts)
            .build();
        result.add(column);
      }
    } catch (Exception e) {
      log.error("Failed to process stacked count for column '{}': {}", cProfile.getColName(), e.toString(), e);
    }
  }

  private void processStackedMapAggregate(StorageContext context,
                                          CProfile cProfile,
                                          SType sType,
                                          BitSet acceptedRows,
                                          long blockId,
                                          long[] timestamps,
                                          List<StackedColumn> result,
                                          CompositeFilter compositeFilter,
                                          GroupFunction groupFunction) {
    try {
      String[] targetValues = storageManager.readStringValues(context, cProfile, sType);
      Set<String> filterKeys = getFilterDataForProfile(cProfile, compositeFilter);

      Map<String, Double> sums = new LinkedHashMap<>();
      Map<String, Integer> counts = new LinkedHashMap<>();

      for (int i = acceptedRows.nextSetBit(0); i >= 0 && i < targetValues.length; i = acceptedRows.nextSetBit(i + 1)) {
        String value = targetValues[i] != null ? targetValues[i] : "";
        Map<String, Number> parsedMap = parseStringToTypedMap(value, String::new, MapArrayUtil::parseNumber, "=");

        for (Map.Entry<String, Number> mapEntry : parsedMap.entrySet()) {
          if (filterKeys == null || filterKeys.contains(mapEntry.getKey())) {
            sums.merge(mapEntry.getKey(), mapEntry.getValue().doubleValue(), Double::sum);
            counts.merge(mapEntry.getKey(), 1, Integer::sum);
          }
        }
      }

      if (!sums.isEmpty()) {
        long lastTimestamp = timestamps.length > 0 ? timestamps[timestamps.length - 1] : blockId;

        if (groupFunction == GroupFunction.SUM) {
          result.add(StackedColumn.builder()
                         .key(blockId)
                         .tail(lastTimestamp)
                         .keySum(sums)
                         .build());
        } else {
          Map<String, Double> averages = new LinkedHashMap<>();
          sums.forEach((key, sum) -> averages.put(key, sum / counts.getOrDefault(key, 1)));

          result.add(StackedColumn.builder()
                         .key(blockId)
                         .tail(lastTimestamp)
                         .keyAvg(averages)
                         .build());
        }
      }
    } catch (Exception e) {
      log.error("Failed to process stacked map aggregation for column '{}': {}", cProfile.getColName(), e.toString(), e);
    }
  }

  private static final int MIN_BUCKETS_FOR_PERCENTILE = PercentileUtil.MIN_BUCKETS_FOR_PERCENTILE;

  @Override
  public List<StackedColumn> getStacked(String tableName,
                                        CProfile cProfile,
                                        GroupFunction groupFunction,
                                        PercentileFunction percentileFunction,
                                        GranularityFunction granularityFunction,
                                        CompositeFilter compositeFilter,
                                        long begin,
                                        long end) throws SqlColMetadataException {

    if (percentileFunction == null || percentileFunction == PercentileFunction.NONE) {
      return getStacked(tableName, cProfile, groupFunction, compositeFilter, begin, end);
    }

    if (cProfile.getCsType().isTimeStamp()) {
      throw new SqlColMetadataException("Not supported for timestamp column..");
    }

    if (groupFunction == GroupFunction.SUM || groupFunction == GroupFunction.AVG) {
      CType cType = cProfile.getCsType().getCType();
      if (!(cType == CType.INT || cType == CType.LONG || cType == CType.FLOAT || cType == CType.DOUBLE)) {
        throw new RuntimeException("Group function " + groupFunction + " not supported for non-numeric column: " + cProfile.getColName());
      }
    }

    BType bType = metaModelApi.getBackendType(tableName);
    CProfile tsProfile = metaModelApi.getTimestampCProfile(tableName);
    if (!tsProfile.getCsType().isTimeStamp()) {
      throw new SqlColMetadataException("Timestamp column not defined..");
    }

    if (!BType.BERKLEYDB.equals(bType)) {
      return rawDAO.getStackedPercentile(tableName, tsProfile, cProfile,
                                         groupFunction, percentileFunction, granularityFunction,
                                         compositeFilter, begin, end);
    }

    byte tableId = metaModelApi.getTableId(tableName);

    if (groupFunction == GroupFunction.COUNT) {
      return computeCountPercentile(tableName, tableId, tsProfile, cProfile,
                                    percentileFunction, granularityFunction,
                                    compositeFilter, begin, end);
    }
    return computeNumericPercentile(tableId, tsProfile, cProfile,
                                    percentileFunction, compositeFilter, begin, end);
  }

  @Override
  public List<NumericBucketStat> getNumericBucketStats(String tableName,
                                                       CProfile cProfile,
                                                       CompositeFilter compositeFilter,
                                                       long begin,
                                                       long end,
                                                       long bucketMs,
                                                       double[] percentiles) throws SqlColMetadataException {
    if (cProfile.getCsType().isTimeStamp()) {
      throw new SqlColMetadataException("Not supported for timestamp column..");
    }

    DataType dType = cProfile.getCsType().getDType();
    if (DataType.MAP.equals(dType) || DataType.ARRAY.equals(dType)) {
      throw new SqlColMetadataException("Not supported for Map/Array column: " + cProfile.getColName());
    }

    CType cType = cProfile.getCsType().getCType();
    if (!(cType == CType.INT || cType == CType.LONG || cType == CType.FLOAT || cType == CType.DOUBLE)) {
      throw new SqlColMetadataException("Not supported for non-numeric column: " + cProfile.getColName());
    }

    if (!BType.BERKLEYDB.equals(metaModelApi.getBackendType(tableName))) {
      throw new UnsupportedOperationException("getNumericBucketStats is supported for BerkeleyDB only");
    }

    CProfile tsProfile = metaModelApi.getTimestampCProfile(tableName);
    if (tsProfile == null || !tsProfile.getCsType().isTimeStamp()) {
      throw new SqlColMetadataException("Timestamp column not defined..");
    }

    if (begin == end) {
      return Collections.emptyList();
    }

    NumericBucketAggregator aggregator = new NumericBucketAggregator(begin, end, bucketMs, percentiles);

    byte tableId = metaModelApi.getTableId(tableName);
    int tsColId = tsProfile.getColId();

    long previousBlockId = rawDAO.getPreviousBlockId(tableId, begin);
    Map.Entry<MetadataKey, MetadataKey> keyEntry = getMetadataKeyPair(tableId, begin, end, previousBlockId);

    try (EntityCursor<Metadata> cursor = rawDAO.getMetadataEntityCursor(keyEntry.getKey(), keyEntry.getValue())) {
      Metadata columnKey;

      while ((columnKey = cursor.next()) != null) {
        long blockId = columnKey.getMetadataKey().getBlockId();
        long[] timestamps = rawDAO.getRawLong(tableId, blockId, tsColId);

        if (timestamps.length == 0) {
          continue;
        }

        StorageContext context = StorageContext.builder()
            .tableId(tableId)
            .blockId(blockId)
            .timestamps(timestamps)
            .rawDAO(rawDAO)
            .enumDAO(enumDAO)
            .histogramDAO(histogramDAO)
            .converter(converter)
            .build();

        SType sType = getSType(cProfile.getColId(), columnKey);

        Map<FilterCondition, String[]> filterCache = buildFilterCacheWithFormats(compositeFilter, context, columnKey);
        BitSet accepted = acceptedRows(timestamps, begin, end, compositeFilter, filterCache);
        if (accepted.isEmpty()) {
          continue;
        }

        double[] values;
        try {
          values = storageManager.readDoubleValues(context, cProfile, sType);
        } catch (Exception e) {
          throw new RuntimeException("Failed to read numeric values for '" + cProfile.getColName()
                                         + "' in block " + blockId + " using SType " + sType, e);
        }

        if (values.length != timestamps.length) {
          log.warn("Length mismatch in block {}: values={}, timestamps={}", blockId, values.length, timestamps.length);
        }

        int limit = Math.min(values.length, timestamps.length);
        for (int i = accepted.nextSetBit(0); i >= 0 && i < limit; i = accepted.nextSetBit(i + 1)) {
          aggregator.accept(timestamps[i], values[i]);
        }
      }
    }

    return aggregator.finish();
  }

  private List<StackedColumn> computeNumericPercentile(byte tableId,
                                                       CProfile tsProfile,
                                                       CProfile cProfile,
                                                       PercentileFunction percentileFunction,
                                                       CompositeFilter compositeFilter,
                                                       long begin,
                                                       long end) {
    List<Double> allValues = new ArrayList<>();

    long previousBlockId = rawDAO.getPreviousBlockId(tableId, begin);
    Map.Entry<MetadataKey, MetadataKey> keyEntry = getMetadataKeyPair(tableId, begin, end, previousBlockId);

    try (EntityCursor<Metadata> cursor = rawDAO.getMetadataEntityCursor(keyEntry.getKey(), keyEntry.getValue())) {
      Metadata columnKey;
      while ((columnKey = cursor.next()) != null) {
        long blockId = columnKey.getMetadataKey().getBlockId();
        long[] timestamps = rawDAO.getRawLong(tableId, blockId, tsProfile.getColId());

        StorageContext context = StorageContext.builder()
            .tableId(tableId)
            .blockId(blockId)
            .timestamps(timestamps)
            .rawDAO(rawDAO)
            .enumDAO(enumDAO)
            .histogramDAO(histogramDAO)
            .converter(converter)
            .build();

        SType sType = getSType(cProfile.getColId(), columnKey);

        Map<FilterCondition, String[]> filterCache = buildFilterCacheWithFormats(compositeFilter, context, columnKey);
        BitSet accepted = acceptedRows(timestamps, begin, end, compositeFilter, filterCache);

        if (accepted.isEmpty()) {
          continue;
        }

        try {
          double[] values = storageManager.readDoubleValues(context, cProfile, sType);
          for (int i = accepted.nextSetBit(0); i >= 0 && i < values.length; i = accepted.nextSetBit(i + 1)) {
            allValues.add(values[i]);
          }
        } catch (Exception e) {
          log.error("Failed to read double values for column '{}': {}", cProfile.getColName(), e.toString(), e);
        }
      }
    } catch (RuntimeException re) {
      throw re;
    } catch (Exception e) {
      log.error("Error in computeNumericPercentile: ", e);
    }

    if (allValues.isEmpty()) {
      return Collections.emptyList();
    }

    double result = PercentileUtil.compute(allValues, percentileFunction.getValue());

    Map<String, Double> keyPercentile = new HashMap<>();
    keyPercentile.put(cProfile.getColName(), result);

    StackedColumn column = StackedColumn.builder()
        .key(begin)
        .tail(end)
        .keyPercentile(keyPercentile)
        .build();

    return List.of(column);
  }

  private List<StackedColumn> computeCountPercentile(String tableName,
                                                     byte tableId,
                                                     CProfile tsProfile,
                                                     CProfile cProfile,
                                                     PercentileFunction percentileFunction,
                                                     GranularityFunction granularityFunction,
                                                     CompositeFilter compositeFilter,
                                                     long begin,
                                                     long end) {
    GranularityFunction resolved = GranularityFunction.resolve(granularityFunction, begin, end);
    long bucketSize = resolved.getMillis();

    List<long[]> buckets = PercentileUtil.buildBuckets(begin, end, bucketSize);

    Map<String, List<Double>> groupValues = new LinkedHashMap<>();
    int nonEmptyBuckets = 0;

    for (int b = 0; b < buckets.size(); b++) {
      long[] bucket = buckets.get(b);
      boolean isLast = (b == buckets.size() - 1);
      long effectiveBucketEnd = isLast ? bucket[1] : bucket[1] - 1;

      Map<String, Integer> bucketCounts = countInRange(tableId, tsProfile, cProfile,
                                                       compositeFilter, bucket[0], effectiveBucketEnd);

      if (bucketCounts.isEmpty()) {
        continue;
      }

      nonEmptyBuckets++;
      for (Map.Entry<String, Integer> entry : bucketCounts.entrySet()) {
        groupValues
            .computeIfAbsent(entry.getKey(), k -> new ArrayList<>())
            .add(entry.getValue().doubleValue());
      }
    }

    if (nonEmptyBuckets < MIN_BUCKETS_FOR_PERCENTILE) {
      log.warn("Not enough data buckets ({}) for percentile calculation on column '{}', falling back to regular COUNT",
               nonEmptyBuckets, cProfile.getColName());
      try {
        return getStacked(tableName, cProfile, GroupFunction.COUNT, compositeFilter, begin, end);
      } catch (SqlColMetadataException e) {
        log.error("Fallback COUNT failed: ", e);
        return Collections.emptyList();
      }
    }

    Map<String, Double> keyPercentile = new LinkedHashMap<>();
    for (Map.Entry<String, List<Double>> entry : groupValues.entrySet()) {
      double p = PercentileUtil.compute(entry.getValue(), percentileFunction.getValue());
      keyPercentile.put(entry.getKey(), p);
    }

    StackedColumn column = StackedColumn.builder()
        .key(begin)
        .tail(end)
        .keyPercentile(keyPercentile)
        .build();

    return List.of(column);
  }

  private Map<String, Integer> countInRange(byte tableId,
                                            CProfile tsProfile,
                                            CProfile cProfile,
                                            CompositeFilter compositeFilter,
                                            long bucketBegin,
                                            long bucketEnd) {
    Map<String, Integer> counts = new LinkedHashMap<>();

    long previousBlockId = rawDAO.getPreviousBlockId(tableId, bucketBegin);
    Map.Entry<MetadataKey, MetadataKey> keyEntry = getMetadataKeyPair(tableId, bucketBegin, bucketEnd, previousBlockId);

    try (EntityCursor<Metadata> cursor = rawDAO.getMetadataEntityCursor(keyEntry.getKey(), keyEntry.getValue())) {
      Metadata columnKey;
      while ((columnKey = cursor.next()) != null) {
        long blockId = columnKey.getMetadataKey().getBlockId();
        long[] timestamps = rawDAO.getRawLong(tableId, blockId, tsProfile.getColId());

        StorageContext context = StorageContext.builder()
            .tableId(tableId)
            .blockId(blockId)
            .timestamps(timestamps)
            .rawDAO(rawDAO)
            .enumDAO(enumDAO)
            .histogramDAO(histogramDAO)
            .converter(converter)
            .build();

        SType sType = getSType(cProfile.getColId(), columnKey);

        Map<FilterCondition, String[]> filterCache = buildFilterCacheWithFormats(compositeFilter, context, columnKey);
        BitSet accepted = acceptedRows(timestamps, bucketBegin, bucketEnd, compositeFilter, filterCache);

        if (accepted.isEmpty()) {
          continue;
        }

        try {
          String[] values = storageManager.readStringValues(context, cProfile, sType);
          for (int i = accepted.nextSetBit(0); i >= 0 && i < values.length; i = accepted.nextSetBit(i + 1)) {
            String v = values[i] != null ? values[i] : "";
            processValueByDataType(v, counts, cProfile, compositeFilter);
          }
        } catch (Exception e) {
          log.error("Failed to read string values for column '{}' in bucket [{}, {}]: {}",
                    cProfile.getColName(), bucketBegin, bucketEnd, e.toString(), e);
        }
      }
    } catch (Exception e) {
      log.error("Error in countInRange [{}, {}]: ", bucketBegin, bucketEnd, e);
    }

    return counts;
  }

  @Override
  public List<GanttColumnCount> getGanttCount(String tableName,
                                              CProfile firstGrpBy,
                                              CProfile secondGrpBy,
                                              CompositeFilter compositeFilter,
                                              long begin,
                                              long end) throws SqlColMetadataException {
    BType bType = metaModelApi.getBackendType(tableName);
    TType tType = metaModelApi.getTableType(tableName);

    if (!BType.BERKLEYDB.equals(bType)) {
      if (TType.REGULAR.equals(tType)) {
        int limit = computeRegularLimit(begin, end);
        return rawDAO.getGanttCountRegular(tableName, firstGrpBy, secondGrpBy, compositeFilter, limit);
      }
      CProfile tsProfile = metaModelApi.getTimestampCProfile(tableName);
      return rawDAO.getGanttCount(tableName, tsProfile, firstGrpBy, secondGrpBy, compositeFilter, begin, end);
    }

    return getListGanttColumnIndexLocal(tableName, firstGrpBy, secondGrpBy, compositeFilter, begin, end);
  }

  private List<GanttColumnCount> getListGanttColumnIndexLocal(String tableName,
                                                              CProfile firstGrpBy,
                                                              CProfile secondGrpBy,
                                                              CompositeFilter compositeFilter,
                                                              long begin,
                                                              long end) {
    byte tableId = metaModelApi.getTableId(tableName);
    int tsColId = metaModelApi.getTimestampCProfile(tableName).getColId();

    long previousBlockId = this.rawDAO.getPreviousBlockId(tableId, begin);
    Map.Entry<MetadataKey, MetadataKey> keyEntry = getMetadataKeyPair(tableId, begin, end, previousBlockId);

    Map<String, Map<String, Integer>> mapFinal = new HashMap<>();

    try (EntityCursor<Metadata> cursor = rawDAO.getMetadataEntityCursor(keyEntry.getKey(), keyEntry.getValue())) {
      Metadata columnKey;

      while ((columnKey = cursor.next()) != null) {
        long blockId = columnKey.getMetadataKey().getBlockId();
        long[] timestamps = rawDAO.getRawLong(tableId, blockId, tsColId);

        StorageContext context = StorageContext.builder()
            .tableId(tableId)
            .blockId(blockId)
            .timestamps(timestamps)
            .rawDAO(rawDAO)
            .enumDAO(enumDAO)
            .histogramDAO(histogramDAO)
            .converter(converter)
            .build();

        SType firstSType = getSType(firstGrpBy.getColId(), columnKey);
        SType secondSType = getSType(secondGrpBy.getColId(), columnKey);

        Map<FilterCondition, String[]> cache = buildFilterCacheWithFormats(compositeFilter, context, columnKey);
        BitSet acceptedRows = acceptedRows(timestamps, begin, end, compositeFilter, cache);

        if (acceptedRows.isEmpty()) {
          continue;
        }

        processDualColumnsWithFilter(context,
                                     firstGrpBy, secondGrpBy,
                                     firstSType, secondSType,
                                     acceptedRows, mapFinal);
      }

    } catch (Exception e) {
      log.error(e.getMessage());
    }

    if (DataType.ARRAY.equals(firstGrpBy.getCsType().getDType()) || DataType.ARRAY.equals(secondGrpBy.getCsType().getDType())) {
      Map<String, Map<String, Integer>> map = handleArray(firstGrpBy, secondGrpBy, mapFinal, compositeFilter);
      mapFinal.clear();
      mapFinal.putAll(map);
    }

    if (DataType.MAP.equals(firstGrpBy.getCsType().getDType()) || DataType.MAP.equals(secondGrpBy.getCsType().getDType())) {
      return handleMap(firstGrpBy, secondGrpBy, mapFinal, compositeFilter);
    }

    List<GanttColumnCount> list = new ArrayList<>();
    mapFinal.forEach((key, val) -> list.add(GanttColumnCount.builder().key(key).gantt(val).build()));
    return list;
  }

  private void processDualColumnsWithFilter(StorageContext context,
                                            CProfile firstGrpBy,
                                            CProfile secondGrpBy,
                                            SType firstSType,
                                            SType secondSType,
                                            BitSet acceptedRows,
                                            Map<String, Map<String, Integer>> resultMap) {
    boolean firstCoded = (firstSType == SType.ENUM || firstSType == SType.HISTOGRAM);
    boolean secondCoded = (secondSType == SType.ENUM || secondSType == SType.HISTOGRAM);

    String[] firstStr = null;
    String[] secondStr = null;
    int[] firstInt = null;
    int[] secondInt = null;

    try {
      if (firstCoded) {
        firstInt = storageManager.readIntValues(context, firstGrpBy, firstSType);
      } else {
        firstStr = storageManager.readStringValues(context, firstGrpBy, firstSType);
      }
    } catch (Exception e) {
      log.error("Failed to fetch first column '{}' using SType '{}': {}",
                firstGrpBy.getColName(), firstSType, e.toString(), e);
      return;
    }

    try {
      if (secondCoded) {
        secondInt = storageManager.readIntValues(context, secondGrpBy, secondSType);
      } else {
        secondStr = storageManager.readStringValues(context, secondGrpBy, secondSType);
      }
    } catch (Exception e) {
      log.error("Failed to fetch second column '{}' using SType '{}': {}",
                secondGrpBy.getColName(), secondSType, e.toString(), e);
      return;
    }

    int n = context.getTimestamps().length;
    int l1 = firstCoded ? (firstInt != null ? firstInt.length : 0) : (firstStr != null ? firstStr.length : 0);
    int l2 = secondCoded ? (secondInt != null ? secondInt.length : 0) : (secondStr != null ? secondStr.length : 0);
    int limit = Math.min(n, Math.min(l1, l2));
    if (limit == 0) return;

    Map<Integer, String> firstCodeToString = firstCoded ? new HashMap<>() : null;
    Map<Integer, String> secondCodeToString = secondCoded ? new HashMap<>() : null;

    for (int i = acceptedRows.nextSetBit(0); i >= 0 && i < limit; i = acceptedRows.nextSetBit(i + 1)) {
      String v1 = firstCoded
          ? firstCodeToString.computeIfAbsent(firstInt[i], k -> context.getConverter().convertIntToRaw(k, firstGrpBy))
          : safe(firstStr[i]);
      v1 = formatFloatingPoint(v1, firstGrpBy.getCsType().getCType());

      String v2 = secondCoded
          ? secondCodeToString.computeIfAbsent(secondInt[i], k -> context.getConverter().convertIntToRaw(k, secondGrpBy))
          : safe(secondStr[i]);
      v2 = formatFloatingPoint(v2, secondGrpBy.getCsType().getCType());

      setMapValue(resultMap, v1, v2, 1);
    }
  }

  private static String safe(String s) { return s == null ? "" : s; }

  @Override
  public List<GanttColumnCount> getGanttCount(String tableName,
                                              CProfile firstGrpBy,
                                              CProfile secondGrpBy,
                                              CompositeFilter compositeFilter,
                                              int batchSize,
                                              long begin,
                                              long end) throws SqlColMetadataException, BeginEndWrongOrderException {
    if (firstGrpBy.getCsType().isTimeStamp() || secondGrpBy.getCsType().isTimeStamp()) {
      throw new SqlColMetadataException("Group by not supported for timestamp column..");
    }
    if (begin > end) {
      throw new BeginEndWrongOrderException("Begin value must be less the end one..");
    }
    log.info("First column profile: {}", firstGrpBy);
    log.info("Second column profile: {}", secondGrpBy);

    List<Map.Entry<Long, Long>> ranges = new ArrayList<>();
    long totalRange = end - begin + 1;
    long batchTimestampSize = totalRange / batchSize;
    for (int i = 0; i < batchSize; i++) {
      long batchStart = begin + i * batchTimestampSize;
      long batchEnd = (i == batchSize - 1) ? end : batchStart + batchTimestampSize - 1;
      log.info("Processing batch {} --- {}", toLocalDateTime(batchStart), toLocalDateTime(batchEnd));
      ranges.add(Map.entry(batchStart, batchEnd));
    }

    List<GanttTask> tasks = new ArrayList<>();
    for (Map.Entry<Long, Long> entry : ranges) {
      tasks.add(new GanttTask(tableName, firstGrpBy, secondGrpBy, compositeFilter, entry.getKey(), entry.getValue()));
    }

    try (ForkJoinPool pool = new ForkJoinPool()) {
      for (GanttTask task : tasks) {
        pool.execute(task);
      }

      pool.shutdown();
      try {
        if (!pool.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS)) {
          log.error("Pool did not terminate");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        log.error("Interrupted while waiting for task completion", e);
        pool.shutdownNow();
      }
    }

    return mergeGanttColumnsByKey(tasks);
  }


  @Override
  public List<GanttColumnSum> getGanttSum(String tableName,
                                          CProfile firstGrpBy,
                                          CProfile secondGrpBy,
                                          CompositeFilter compositeFilter,
                                          long begin,
                                          long end) throws SqlColMetadataException {

    if (CType.STRING.equals(secondGrpBy.getCsType().getCType())) {
      log.warn("Not supported for String data type for second group by column");
      return Collections.emptyList();
    }

    BType bType = metaModelApi.getBackendType(tableName);
    TType tType = metaModelApi.getTableType(tableName);

    if (!BType.BERKLEYDB.equals(bType)) {
      if (TType.REGULAR.equals(tType)) {
        int limit = computeRegularLimit(begin, end);
        return rawDAO.getGanttSumRegular(tableName, firstGrpBy, secondGrpBy, compositeFilter, limit);
      }
      CProfile tsProfile = metaModelApi.getTimestampCProfile(tableName);
      return rawDAO.getGanttSum(tableName, tsProfile, firstGrpBy, secondGrpBy, compositeFilter, begin, end);
    }

    return getListGanttSumLocal(tableName, firstGrpBy, secondGrpBy, compositeFilter, begin, end);
  }

  private List<GanttColumnSum> getListGanttSumLocal(String tableName,
                                                    CProfile firstGrpBy,
                                                    CProfile secondGrpBy,
                                                    CompositeFilter compositeFilter,
                                                    long begin,
                                                    long end) {
    byte tableId = metaModelApi.getTableId(tableName);
    int tsColId = metaModelApi.getTimestampCProfile(tableName).getColId();

    long previousBlockId = this.rawDAO.getPreviousBlockId(tableId, begin);
    Map.Entry<MetadataKey, MetadataKey> keyEntry = getMetadataKeyPair(tableId, begin, end, previousBlockId);

    Map<String, Double> resultMap = new HashMap<>();

    try (EntityCursor<Metadata> cursor = rawDAO.getMetadataEntityCursor(keyEntry.getKey(), keyEntry.getValue())) {
      Metadata columnKey;

      while ((columnKey = cursor.next()) != null) {
        long blockId = columnKey.getMetadataKey().getBlockId();
        long[] timestamps = rawDAO.getRawLong(tableId, blockId, tsColId);

        StorageContext context = StorageContext.builder()
            .tableId(tableId)
            .blockId(blockId)
            .timestamps(timestamps)
            .rawDAO(rawDAO)
            .enumDAO(enumDAO)
            .histogramDAO(histogramDAO)
            .converter(converter)
            .build();

        SType firstSType = getSType(firstGrpBy.getColId(), columnKey);
        SType secondSType = getSType(secondGrpBy.getColId(), columnKey);

        Map<FilterCondition, String[]> filterCache = buildFilterCacheWithFormats(compositeFilter, context, columnKey);
        BitSet accepted = acceptedRows(timestamps, begin, end, compositeFilter, filterCache);
        if (accepted.isEmpty()) continue;

        boolean firstCoded = (firstSType == SType.ENUM || firstSType == SType.HISTOGRAM);

        String[] firstStr = null;
        int[] firstInt = null;
        try {
          if (firstCoded) {
            firstInt = storageManager.readIntValues(context, firstGrpBy, firstSType);
          } else {
            firstStr = storageManager.readStringValues(context, firstGrpBy, firstSType);
          }
        } catch (Exception e) {
          log.error("Failed to fetch first column '{}' using SType '{}': {}",
                    firstGrpBy.getColName(), firstSType, e.toString(), e);
          continue;
        }

        double[] secondValues;
        try {
          secondValues = storageManager.readDoubleValues(context, secondGrpBy, secondSType);
        } catch (Exception e) {
          log.error("Failed to fetch second column '{}' as doubles using SType '{}': {}",
                    secondGrpBy.getColName(), secondSType, e.toString(), e);
          continue;
        }

        int n = timestamps.length;
        int l1 = firstCoded ? (firstInt != null ? firstInt.length : 0) : (firstStr != null ? firstStr.length : 0);
        int l2 = (secondValues != null ? secondValues.length : 0);
        int limit = Math.min(n, Math.min(l1, l2));
        if (limit == 0) continue;

        Map<Integer, String> firstCodeToString = firstCoded ? new HashMap<>() : null;

        for (int i = accepted.nextSetBit(0); i >= 0 && i < limit; i = accepted.nextSetBit(i + 1)) {
          String groupKey = firstCoded
              ? firstCodeToString.computeIfAbsent(firstInt[i], k -> converter.convertIntToRaw(k, firstGrpBy))
              : safe(firstStr[i]);
          groupKey = formatFloatingPoint(groupKey, firstGrpBy.getCsType().getCType());

          resultMap.merge(groupKey, secondValues[i], Double::sum);
        }
      }
    } catch (Exception e) {
      log.error("Error processing gantt sum data (refactored): ", e);
    }

    Map<String, Double> processedMap = new HashMap<>();
    if (DataType.MAP.equals(firstGrpBy.getCsType().getDType())) {
      handleMapGanttSum(resultMap, processedMap, firstGrpBy, compositeFilter);
      resultMap = processedMap;
    }
    if (DataType.ARRAY.equals(firstGrpBy.getCsType().getDType())) {
      handleArrayGanttSum(resultMap, processedMap, firstGrpBy, compositeFilter);
      resultMap = processedMap;
    }

    List<GanttColumnSum> list = new ArrayList<>();
    resultMap.forEach((k, v) -> list.add(new GanttColumnSum(k, v)));
    return list;
  }

  private void handleMapGanttSum(Map<String, Double> inputMap,
                                 Map<String, Double> outputMap,
                                 CProfile cProfile,
                                 CompositeFilter compositeFilter) {
    Set<String> filterKeys = getFilterDataForProfile(cProfile, compositeFilter);

    for (Map.Entry<String, Double> entry : inputMap.entrySet()) {
      try {
        Map<String, Number> parsedMap = parseStringToTypedMap(entry.getKey(), String::new, MapArrayUtil::parseNumber, "=");
        if (parsedMap.isEmpty()) {
          outputMap.merge(Mapper.STRING_NULL, entry.getValue(), Double::sum);
        } else {
          for (Map.Entry<String, Number> mapEntry : parsedMap.entrySet()) {
            String mapKey = mapEntry.getKey();
            if (filterKeys == null || filterKeys.contains(mapKey)) {
              double multiplier = mapEntry.getValue() != null ? mapEntry.getValue().doubleValue() : 1.0;
              double weightedSum = entry.getValue() * multiplier;
              outputMap.merge(mapKey, weightedSum, Double::sum);
            }
          }
        }
      } catch (Exception e) {
        log.warn("Failed to parse map for gantt sum: '{}' for column {}", entry.getKey(), cProfile.getColName(), e);
        if (filterKeys == null) {
          outputMap.merge(entry.getKey(), entry.getValue(), Double::sum);
        }
      }
    }
  }

  private void handleArrayGanttSum(Map<String, Double> inputMap,
                                   Map<String, Double> outputMap,
                                   CProfile cProfile,
                                   CompositeFilter compositeFilter) {
    Set<String> filterElements = getFilterDataForProfile(cProfile, compositeFilter);

    for (Map.Entry<String, Double> entry : inputMap.entrySet()) {
      try {
        String[] array = parseStringToTypedArray(entry.getKey(), ",");
        if (array.length == 0) {
          outputMap.merge(Mapper.STRING_NULL, entry.getValue(), Double::sum);
        } else {
          double distributedValue = entry.getValue() / array.length;
          for (String element : array) {
            String trimmedElement = element.trim();
            if (!trimmedElement.isEmpty()) {
              if (filterElements == null || filterElements.contains(trimmedElement)) {
                outputMap.merge(trimmedElement, distributedValue, Double::sum);
              }
            }
          }
        }
      } catch (Exception e) {
        log.warn("Failed to parse array for gantt sum: '{}' for column {}", entry.getKey(), cProfile.getColName(), e);
        if (filterElements == null) {
          outputMap.merge(entry.getKey(), entry.getValue(), Double::sum);
        }
      }
    }
  }

  private Map<FilterCondition, String[]> buildFilterCache(CompositeFilter filter,
                                                          byte tableId,
                                                          long blockId,
                                                          long[] timestamps) {
    Map<FilterCondition, String[]> cache = new HashMap<>();
    if (filter == null) return cache;
    for (FilterCondition c : filter.getConditions()) {
      String[] arr = getStringArrayValues(rawDAO, enumDAO, histogramDAO, converter,
                                          tableId, c.getCProfile(), blockId, timestamps);
      cache.put(c, arr);
    }
    return cache;
  }

  @Override
  public List<String> getDistinct(String tableName,
                                  CProfile cProfile,
                                  OrderBy orderBy,
                                  CompositeFilter compositeFilter,
                                  int limit,
                                  long begin,
                                  long end) {
    BType bType = metaModelApi.getBackendType(tableName);
    TType tType = metaModelApi.getTableType(tableName);

    if (!BType.BERKLEYDB.equals(bType)) {
      if (TType.REGULAR.equals(tType)) {
        return rawDAO.getDistinctRegular(tableName, cProfile, orderBy, compositeFilter, limit);
      }
      CProfile tsProfile = metaModelApi.getTimestampCProfile(tableName);
      if (tsProfile.getColId() == cProfile.getColId()) {
        throw new RuntimeException("Not supported for timestamp column");
      }
      return rawDAO.getDistinct(tableName, tsProfile, cProfile, orderBy, compositeFilter, limit, begin, end);
    }

    CProfile tsProfile = metaModelApi.getTimestampCProfile(tableName);
    if (tsProfile.getColId() == cProfile.getColId()) {
      throw new RuntimeException("Not supported for timestamp column");
    }

    Set<String> distinctSet = new LinkedHashSet<>();
    byte tableId = metaModelApi.getTableId(tableName);
    int tsColId = tsProfile.getColId();

    long previousBlockId = this.rawDAO.getPreviousBlockId(tableId, begin);
    Map.Entry<MetadataKey, MetadataKey> keyEntry = getMetadataKeyPair(tableId, begin, end, previousBlockId);

    try (EntityCursor<Metadata> cursor = rawDAO.getMetadataEntityCursor(keyEntry.getKey(), keyEntry.getValue())) {
      Metadata columnKey;
      while ((columnKey = cursor.next()) != null) {
        long blockId = columnKey.getMetadataKey().getBlockId();
        long[] timestamps = rawDAO.getRawLong(tableId, blockId, tsColId);

        StorageContext context = StorageContext.builder()
            .tableId(tableId)
            .blockId(blockId)
            .timestamps(timestamps)
            .rawDAO(rawDAO)
            .enumDAO(enumDAO)
            .histogramDAO(histogramDAO)
            .converter(converter)
            .build();

        Map<FilterCondition, String[]> filterCache = buildFilterCacheWithFormats(compositeFilter, context, columnKey);
        BitSet accepted = acceptedRows(timestamps, begin, end, compositeFilter, filterCache);
        if (accepted.isEmpty()) continue;

        SType sType = getSType(cProfile.getColId(), columnKey);
        String[] values;
        try {
          values = storageManager.readStringValues(context, cProfile, sType);
        } catch (Exception e) {
          log.error("Failed to fetch distinct values for '{}' using SType '{}': {}",
                    cProfile.getColName(), sType, e.toString(), e);
          continue;
        }

        DataType dataType = cProfile.getCsType().getDType();
        for (int i = accepted.nextSetBit(0); i >= 0; i = accepted.nextSetBit(i + 1)) {
          if (i >= values.length) break;
          String v = values[i];
          v = formatFloatingPoint(v, cProfile.getCsType().getCType());

          if (DataType.MAP.equals(dataType)) {
            processMapValueForDistinct(v, distinctSet, cProfile, compositeFilter);
          } else if (DataType.ARRAY.equals(dataType)) {
            processArrayValueForDistinct(v, distinctSet, cProfile, compositeFilter);
          } else {
            distinctSet.add(v);
          }
        }
      }
    } catch (Exception e) {
      log.error("Error processing distinct data with composite filter (refactored)", e);
    }

    List<String> resultList = new ArrayList<>(distinctSet);

    if (cProfile.getCsType().getCType() == CType.FLOAT ||
        cProfile.getCsType().getCType() == CType.DOUBLE) {
      resultList.sort(Comparator.comparingDouble(Double::parseDouble));
    } else if (cProfile.getCsType().getCType() == CType.STRING) {
      resultList.sort(Collator.getInstance());
    } else {
      Collections.sort(resultList);
    }
    if (OrderBy.DESC.equals(orderBy)) {
      Collections.reverse(resultList);
    }

    return resultList.subList(0, Math.min(limit, resultList.size()));
  }

  private Map<FilterCondition, String[]> buildFilterCacheWithFormats(CompositeFilter compositeFilter,
                                                                     StorageContext context,
                                                                     Metadata columnKey) {
    Map<FilterCondition, String[]> cache = new HashMap<>();
    if (compositeFilter == null) return cache;

    for (FilterCondition c : compositeFilter.getConditions()) {
      try {
        SType sType = getSType(c.getCProfile().getColId(), columnKey);
        String[] vals = storageManager.readStringValues(context, c.getCProfile(), sType);
        cache.put(c, vals);
      } catch (Exception e) {
        log.error("Failed to build filter cache for column '{}' using unified StorageManager: {}",
                  c.getCProfile().getColName(), e.toString(), e);
      }
    }
    return cache;
  }

  private void processMapValueForDistinct(String value, Set<String> distinctSet, CProfile cProfile, CompositeFilter compositeFilter) {
    try {
      Map<String, Number> parsedMap = parseStringToTypedMap(value, String::new, MapArrayUtil::parseNumber, "=");
      Set<String> filterKeys = getFilterDataForProfile(cProfile, compositeFilter);

      for (String mapKey : parsedMap.keySet()) {
        if (filterKeys == null || filterKeys.contains(mapKey)) {
          distinctSet.add(mapKey);
        }
      }
    } catch (Exception e) {
      log.warn("Failed to parse map value for distinct: '{}'", value, e);
      if (getFilterDataForProfile(cProfile, compositeFilter) == null) {
        distinctSet.add(value);
      }
    }
  }

  private void processArrayValueForDistinct(String value, Set<String> distinctSet, CProfile cProfile, CompositeFilter compositeFilter) {
    try {
      String[] array = parseStringToTypedArray(value, ",");
      Set<String> filterElements = getFilterDataForProfile(cProfile, compositeFilter);

      for (String element : array) {
        String trimmedElement = element.trim();
        if (!trimmedElement.isEmpty() && (filterElements == null || filterElements.contains(trimmedElement))) {
          distinctSet.add(trimmedElement);
        }
      }
    } catch (Exception e) {
      log.warn("Failed to parse array value for distinct: '{}'", value, e);
      if (getFilterDataForProfile(cProfile, compositeFilter) == null) {
        distinctSet.add(value);
      }
    }
  }

  private String formatFloatingPoint(String value, CType cType) {
    if (cType != CType.FLOAT && cType != CType.DOUBLE) {
      return value;
    }
    try {
      double num = Double.parseDouble(value);
      return String.format("%.1f", num).replace(",", ".");
    } catch (NumberFormatException e) {
      return value;
    }
  }

  private int computeRegularLimit(long begin, long end) {
    if (end == Long.MAX_VALUE || end - begin > DEFAULT_REGULAR_LIMIT) {
      return DEFAULT_REGULAR_LIMIT;
    }
    return (int) (end - begin);
  }

  public static List<GanttColumnCount> mergeGanttColumnsByKey(List<GanttTask> tasks) {
    Map<String, GanttColumnCount> resultMap = new HashMap<>();
    for (GanttTask task : tasks) {
      List<GanttColumnCount> list = task.getGanttColumnCountList();
      if (list != null) {
        for (GanttColumnCount col : list) {
          GanttColumnCount existing =
              resultMap.computeIfAbsent(col.getKey(), k -> new GanttColumnCount(k, new HashMap<>()));
          col.getGantt().forEach((subKey, cnt) ->
                                     existing.getGantt().merge(subKey, cnt, Integer::sum));
        }
      }
    }
    return new ArrayList<>(resultMap.values());
  }

  class GanttTask extends RecursiveAction {
    private final String tableName;
    private final CProfile firstGrpBy;
    private final CProfile secondGrpBy;
    private final CompositeFilter compositeFilter;
    private final long begin;
    private final long end;
    @Getter
    private List<GanttColumnCount> ganttColumnCountList;

    GanttTask(String tableName,
              CProfile firstGrpBy,
              CProfile secondGrpBy,
              CompositeFilter compositeFilter,
              long begin,
              long end) {
      this.tableName = tableName;
      this.firstGrpBy = firstGrpBy;
      this.secondGrpBy = secondGrpBy;
      this.compositeFilter = compositeFilter;
      this.begin = begin;
      this.end = end;
    }
    @Override
    protected void compute() {
      log.info("Start task at: {}", LocalDateTime.now());
      try {
        ganttColumnCountList = getGanttCount(tableName, firstGrpBy, secondGrpBy, compositeFilter, begin, end);
      } catch (SqlColMetadataException e) {
        throw new RuntimeException(e);
      }
      log.info("End task at: {}", LocalDateTime.now());
    }
  }
}