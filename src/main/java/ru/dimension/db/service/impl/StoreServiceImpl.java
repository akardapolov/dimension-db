package ru.dimension.db.service.impl;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import lombok.extern.log4j.Log4j2;
import ru.dimension.db.core.metamodel.MetaModelApi;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.SType;
import ru.dimension.db.model.profile.table.AType;
import ru.dimension.db.model.profile.table.IType;
import ru.dimension.db.service.CommonServiceApi;
import ru.dimension.db.service.StatisticsService;
import ru.dimension.db.service.StoreService;
import ru.dimension.db.service.store.TStore;
import ru.dimension.db.service.store.UStore;
import ru.dimension.db.service.store.UStore.LFUCache;
import ru.dimension.db.storage.Converter;
import ru.dimension.db.storage.EnumDAO;
import ru.dimension.db.storage.HistogramDAO;
import ru.dimension.db.storage.RawDAO;
import ru.dimension.db.storage.bdb.entity.Metadata;
import ru.dimension.db.storage.bdb.entity.MetadataKey;
import ru.dimension.db.storage.format.StorageContext;
import ru.dimension.db.storage.format.StorageManager;

/**
 * Block writer. Blocks are keyed by the first (minimum) timestamp of the batch; two batches
 * may therefore share a blockId. In that case the second batch is appended to the existing
 * block (see the merge policy of the BDB DAOs) and every column keeps the storage type the
 * block was written with.
 *
 * <p>Concurrency: there is one writer per table. Writes to the same table are serialized with
 * a per-table lock because the merge of a shared block is a read-modify-write; statistics are
 * updated by the same thread that holds the lock.
 */
@Log4j2
public class StoreServiceImpl extends CommonServiceApi implements StoreService {

  private final MetaModelApi metaModelApi;

  private final Converter converter;

  private final EnumDAO enumDAO;

  private final RawDAO rawDAO;

  private final HistogramDAO histogramDAO;

  private final StatisticsService statisticsService;

  /** Conversion cache per table (LFU cache per column). */
  private final ConcurrentHashMap<Byte, ConcurrentHashMap<Integer, LFUCache>> globalConversionCache = new ConcurrentHashMap<>();

  /** One writer per table: guards the non-transactional read-modify-write of a block merge. */
  private final ConcurrentHashMap<Byte, ReentrantLock> tableLocks = new ConcurrentHashMap<>();

  /** Fallback batch size for putDataJdbcBatch when fBaseBatchSize is null or invalid. */
  private static final int DEFAULT_BATCH_SIZE = 2000;

  private final StorageManager storageManager;

  public StoreServiceImpl(MetaModelApi metaModelApi,
                          StatisticsService statisticsService,
                          Converter converter,
                          RawDAO rawDAO,
                          EnumDAO enumDAO,
                          HistogramDAO histogramDAO) {
    this.metaModelApi = metaModelApi;
    this.statisticsService = statisticsService;
    this.converter = converter;
    this.rawDAO = rawDAO;
    this.enumDAO = enumDAO;
    this.histogramDAO = histogramDAO;

    this.storageManager = new StorageManager();
  }

  private ReentrantLock lockFor(byte tableId) {
    return tableLocks.computeIfAbsent(tableId, k -> new ReentrantLock());
  }

  @Override
  public void withTableLock(String tableName, Runnable action) {
    byte tableId = metaModelApi.getTableId(tableName);
    ReentrantLock lock = lockFor(tableId);
    lock.lock();
    try {
      action.run();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void clearTableCache(byte tableId) {
    globalConversionCache.remove(tableId);
  }

  // ---------------------------------------------------------------------------------------------
  // putDataDirect
  // ---------------------------------------------------------------------------------------------

  @Override
  public void putDataDirect(String tableName,
                            List<List<Object>> data) {
    byte tableId = metaModelApi.getTableId(tableName);
    ReentrantLock lock = lockFor(tableId);
    lock.lock();
    try {
      if (IType.LOCAL.equals(metaModelApi.getIndexType(tableName))) {
        putDataDirectLocal(tableId, tableName, data);
      } else {
        putDataDirectGlobal(tableId, tableName, data);
      }
    } finally {
      lock.unlock();
    }
  }

  private void putDataDirectLocal(byte tableId,
                                  String tableName,
                                  List<List<Object>> data) {
    boolean compression = metaModelApi.getTableCompression(tableName);
    List<CProfile> cProfiles = metaModelApi.getCProfiles(tableName);
    if (data == null || data.isEmpty()) {
      return;
    }
    validateDirectData(cProfiles, data);
    int rowCount = data.getFirst().size();

    Map<Integer, SType> colIdSTypeMap = initialSTypeMap(tableId, cProfiles, true);
    TStore tStore = new TStore(1, cProfiles);
    UStore uStore = newUStore(cProfiles, colIdSTypeMap, tableCache(tableId));
    Map<Integer, CProfile> colIdToProfile = colIdToProfile(cProfiles);

    fillStores(cProfiles, data, tStore, uStore);

    if (rowCount == 0 || tStore.size() == 0) {
      return;
    }

    // Update SType statistic if table stats do not exist yet
    if (!statisticsService.isStatByTableExist(tableId)) {
      uStore.analyzeAndConvertColumns(rowCount, colIdToProfile);
      colIdSTypeMap.clear();
      colIdSTypeMap.putAll(uStore.getStorageTypeMap());
      persistStorageTypes(tableId, colIdSTypeMap);
    }

    long blockId = tStore.getBlockId();
    storeBlock(tableId, compression, cProfiles, tStore, uStore, colIdSTypeMap);

    // Full mode analysis after storing data. The block is already stored (header last);
    // a failure here must not fail the put AND must not make a retry put throw
    // on the same blockId.
    runFullModeAnalysisQuietly(tableId, cProfiles, uStore, rowCount);
  }

  private void putDataDirectGlobal(byte tableId,
                                   String tableName,
                                   List<List<Object>> data) {
    boolean compression = metaModelApi.getTableCompression(tableName);
    List<CProfile> cProfiles = metaModelApi.getCProfiles(tableName);
    if (data == null || data.isEmpty()) {
      return;
    }
    validateDirectData(cProfiles, data);

    Map<Integer, SType> colIdSTypeMap = initialSTypeMap(tableId, cProfiles, false);
    TStore tStore = new TStore(1, cProfiles);
    UStore uStore = newUStore(cProfiles, colIdSTypeMap, tableCache(tableId));

    fillStores(cProfiles, data, tStore, uStore);

    if (tStore.size() == 0) return;
    long blockId = tStore.getBlockId();

    storeBlock(tableId, compression, cProfiles, tStore, uStore, colIdSTypeMap);
  }

  /**
   * Direct input: one list per column (extra trailing lists are ignored, as before), every
   * column with the same number of rows.
   */
  private static void validateDirectData(List<CProfile> cProfiles, List<List<Object>> data) {
    if (data == null || data.isEmpty() || cProfiles.isEmpty()) {
      throw new IllegalArgumentException("No data to store");
    }
    if (data.size() < cProfiles.size()) {
      throw new IllegalArgumentException(
          "Data has " + data.size() + " columns, table has " + cProfiles.size());
    }
    for (int iC = 0; iC < cProfiles.size(); iC++) {
      if (data.get(iC) == null || data.get(iC).size() != data.get(0).size()) {
        throw new IllegalArgumentException(
            "Column " + cProfiles.get(iC).getColName() + " has a different number of rows");
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // putDataJdbc
  // ---------------------------------------------------------------------------------------------

  @Override
  public long putDataJdbc(String tableName,
                          ResultSet resultSet) {
    byte tableId = metaModelApi.getTableId(tableName);
    ReentrantLock lock = lockFor(tableId);
    lock.lock();
    try {
      if (IType.LOCAL.equals(metaModelApi.getIndexType(tableName))) {
        return putDataJdbcLocal(tableId, tableName, resultSet);
      }
      return putDataJdbcGlobal(tableId, tableName, resultSet);
    } finally {
      lock.unlock();
    }
  }

  private long putDataJdbcLocal(byte tableId,
                                String tableName,
                                ResultSet resultSet) {
    boolean compression = metaModelApi.getTableCompression(tableName);
    List<CProfile> cProfiles = metaModelApi.getCProfiles(tableName);

    Map<Integer, SType> colIdSTypeMap = initialSTypeMap(tableId, cProfiles, true);
    TStore tStore = new TStore(1, cProfiles);
    UStore uStore = newUStore(cProfiles, colIdSTypeMap, tableCache(tableId));
    Map<Integer, CProfile> colIdToProfile = colIdToProfile(cProfiles);

    try {
      int rowCount = fillStoresFromResultSet(cProfiles, resultSet, tStore, uStore);

      // An empty result set must not persist storage types derived from zero rows
      if (rowCount == 0 || tStore.size() == 0) return -1;

      // Update SType statistic
      if (!statisticsService.isStatByTableExist(tableId)) {
        uStore.analyzeAndConvertColumns(rowCount, colIdToProfile);
        colIdSTypeMap.clear();
        colIdSTypeMap.putAll(uStore.getStorageTypeMap());
        persistStorageTypes(tableId, colIdSTypeMap);
      }

      long blockId = tStore.getBlockId();
      storeBlock(tableId, compression, cProfiles, tStore, uStore, colIdSTypeMap);

      runFullModeAnalysisQuietly(tableId, cProfiles, uStore, rowCount);

      return tStore.getTail();
    } catch (SQLException e) {
      throw new RuntimeException("Failed to read result set for table " + tableName, e);
    }
  }

  private long putDataJdbcGlobal(byte tableId,
                                 String tableName,
                                 ResultSet resultSet) {
    boolean compression = metaModelApi.getTableCompression(tableName);
    List<CProfile> cProfiles = metaModelApi.getCProfiles(tableName);

    Map<Integer, SType> colIdSTypeMap = initialSTypeMap(tableId, cProfiles, false);
    TStore tStore = new TStore(1, cProfiles);
    UStore uStore = newUStore(cProfiles, colIdSTypeMap, tableCache(tableId));

    try {
      int rowCount = fillStoresFromResultSet(cProfiles, resultSet, tStore, uStore);
      if (rowCount == 0 || tStore.size() == 0) return -1;
      long blockId = tStore.getBlockId();

      storeBlock(tableId, compression, cProfiles, tStore, uStore, colIdSTypeMap);
      return tStore.getTail();
    } catch (SQLException e) {
      throw new RuntimeException("Failed to read result set for table " + tableName, e);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // putDataJdbcBatch
  // ---------------------------------------------------------------------------------------------

  @Override
  public void putDataJdbcBatch(String tableName,
                               ResultSet resultSet,
                               Integer fBaseBatchSize) {
    byte tableId = metaModelApi.getTableId(tableName);
    ReentrantLock lock = lockFor(tableId);
    lock.lock();
    try {
      if (IType.LOCAL.equals(metaModelApi.getIndexType(tableName))) {
        putDataJdbcBatchLocal(tableId, tableName, resultSet, fBaseBatchSize);
      } else {
        putDataJdbcBatchGlobal(tableId, tableName, resultSet, fBaseBatchSize);
      }
    } finally {
      lock.unlock();
    }
  }

  private void putDataJdbcBatchLocal(byte tableId,
                                     String tableName,
                                     ResultSet resultSet,
                                     Integer fBaseBatchSize) {
    boolean compression = metaModelApi.getTableCompression(tableName);
    List<CProfile> cProfiles = metaModelApi.getCProfiles(tableName);
    int base = fBaseBatchSize != null && fBaseBatchSize > 0 ? fBaseBatchSize : DEFAULT_BATCH_SIZE;

    Map<Integer, SType> colIdSTypeMap = initialSTypeMap(tableId, cProfiles, true);
    ConcurrentHashMap<Integer, LFUCache> tableCache = tableCache(tableId);
    Map<Integer, CProfile> colIdToProfile = colIdToProfile(cProfiles);

    boolean isStatByTableExist = statisticsService.isStatByTableExist(tableId);
    int totalRows = 0;

    try {
      TStore tStore = new TStore(base, cProfiles);
      UStore uStore = newUStore(cProfiles, colIdSTypeMap, tableCache);
      int batchRow = 0;

      while (resultSet.next()) {
        addRow(cProfiles, tStore, uStore, batchRow, resultSet);
        batchRow++;
        totalRows++;

        if (batchRow >= base) {
          processBatchLocal(tableId, compression, cProfiles, tStore, uStore, colIdSTypeMap,
                            colIdToProfile, batchRow, isStatByTableExist, tableCache);
          isStatByTableExist = true;
          batchRow = 0;
          tStore = new TStore(base, cProfiles);
          uStore = newUStore(cProfiles, colIdSTypeMap, tableCache);
          log.debug("Processed batch, total rows: {}", String.format("%,d", totalRows));
        }
      }

      if (batchRow > 0) {
        processBatchLocal(tableId, compression, cProfiles, tStore, uStore, colIdSTypeMap,
                          colIdToProfile, batchRow, isStatByTableExist, tableCache);
      }

      log.info("Total rows processed: {}", String.format("%,d", totalRows));
    } catch (SQLException e) {
      throw new RuntimeException("Failed to read result set for table " + tableName, e);
    }
  }

  private void putDataJdbcBatchGlobal(byte tableId,
                                      String tableName,
                                      ResultSet resultSet,
                                      Integer fBaseBatchSize) {
    boolean compression = metaModelApi.getTableCompression(tableName);
    List<CProfile> cProfiles = metaModelApi.getCProfiles(tableName);
    int base = fBaseBatchSize != null && fBaseBatchSize > 0 ? fBaseBatchSize : DEFAULT_BATCH_SIZE;

    Map<Integer, SType> colIdSTypeMap = initialSTypeMap(tableId, cProfiles, false);
    ConcurrentHashMap<Integer, LFUCache> tableCache = tableCache(tableId);

    try {
      TStore tStore = new TStore(base, cProfiles);
      UStore uStore = newUStore(cProfiles, colIdSTypeMap, tableCache);
      int batchRow = 0;
      int totalRows = 0;

      while (resultSet.next()) {
        addRow(cProfiles, tStore, uStore, batchRow, resultSet);
        batchRow++;
        totalRows++;

        if (batchRow >= base) {
          processBatchGlobal(tableId, compression, cProfiles, tStore, uStore, colIdSTypeMap, batchRow);
          batchRow = 0;
          tStore = new TStore(base, cProfiles);
          uStore = newUStore(cProfiles, colIdSTypeMap, tableCache);
          log.debug("Processed batch, total rows: {}", String.format("%,d", totalRows));
        }
      }

      if (batchRow > 0) {
        processBatchGlobal(tableId, compression, cProfiles, tStore, uStore, colIdSTypeMap, batchRow);
      }

      log.info("Total rows processed: {}", String.format("%,d", totalRows));
    } catch (SQLException e) {
      throw new RuntimeException("Failed to read result set for table " + tableName, e);
    }
  }

  private void processBatchLocal(byte tableId, boolean compression, List<CProfile> cProfiles,
                                 TStore tStore, UStore uStore, Map<Integer, SType> colIdSTypeMap,
                                 Map<Integer, CProfile> colIdToProfile, int rowCount, boolean isStatByTableExist,
                                 ConcurrentHashMap<Integer, LFUCache> tableCache) {
    if (tStore.size() == 0) return;

    if (!isStatByTableExist) {
      uStore.analyzeAndConvertColumns(rowCount, colIdToProfile);
      colIdSTypeMap.clear();
      colIdSTypeMap.putAll(uStore.getStorageTypeMap());
      persistStorageTypes(tableId, colIdSTypeMap);
    }

    long blockId = tStore.getBlockId();
    storeBlock(tableId, compression, cProfiles, tStore, uStore, colIdSTypeMap);

    runFullModeAnalysisQuietly(tableId, cProfiles, uStore, rowCount);
    log.debug("Processed batch with {} rows, blockId: {}", rowCount, blockId);
  }

  /** Persist actual storage types for all columns of the table. */
  private void persistStorageTypes(byte tableId, Map<Integer, SType> colIdSTypeMap) {
    colIdSTypeMap.forEach((colId, sType) -> statisticsService.updateSType(tableId, colId, sType));
  }

  private void processBatchGlobal(byte tableId, boolean compression, List<CProfile> cProfiles,
                                  TStore tStore, UStore uStore, Map<Integer, SType> colIdSTypeMap,
                                  int rowCount) {
    if (tStore.size() == 0) return;

    long blockId = tStore.getBlockId();
    storeBlock(tableId, compression, cProfiles, tStore, uStore, colIdSTypeMap);
    log.debug("Processed batch with {} rows, blockId: {}", rowCount, blockId);
  }

  // ---------------------------------------------------------------------------------------------
  // Shared helpers
  // ---------------------------------------------------------------------------------------------

  private ConcurrentHashMap<Integer, LFUCache> tableCache(byte tableId) {
    return globalConversionCache.computeIfAbsent(tableId, k -> new ConcurrentHashMap<>());
  }

  private static Map<Integer, CProfile> colIdToProfile(List<CProfile> cProfiles) {
    Map<Integer, CProfile> colIdToProfile = new HashMap<>();
    cProfiles.forEach(p -> colIdToProfile.put(p.getColId(), p));
    return colIdToProfile;
  }

  /**
   * Storage type of every non-timestamp column before the batch: the last decision of the
   * statistics (LOCAL, analyzed on load) or the type declared in the metadata (GLOBAL).
   */
  private Map<Integer, SType> initialSTypeMap(byte tableId, List<CProfile> cProfiles, boolean fromStatistics) {
    Map<Integer, SType> colIdSTypeMap = new HashMap<>();
    cProfiles.stream()
        .filter(isNotTimestamp)
        .forEach(cProfile -> colIdSTypeMap.put(
            cProfile.getColId(),
            fromStatistics
                ? statisticsService.getLastSType(tableId, cProfile.getColId(), false)
                : cProfile.getCsType().getSType()));
    return colIdSTypeMap;
  }

  private UStore newUStore(List<CProfile> cProfiles, Map<Integer, SType> colIdSTypeMap,
                           Map<Integer, LFUCache> tableCache) {
    UStore uStore = new UStore(converter, tableCache);
    cProfiles.stream()
        .filter(isNotTimestamp)
        .forEach(cProfile -> uStore.addColumn(cProfile, colIdSTypeMap.get(cProfile.getColId())));
    return uStore;
  }

  /** Timestamps go to {@code tStore}, everything else is converted and appended to {@code uStore}. */
  private void fillStores(List<CProfile> cProfiles, List<List<Object>> data, TStore tStore, UStore uStore) {
    int rowCount = data.getFirst().size();
    for (int iR = 0; iR < rowCount; iR++) {
      for (int iC = 0; iC < cProfiles.size(); iC++) {
        CProfile cProfile = cProfiles.get(iC);
        if (cProfile.getCsType().isTimeStamp()) {
          tStore.add(cProfile.getColId(), iR, converter.getKeyValue(data.get(iC).get(iR), cProfile));
        } else {
          uStore.add(cProfile, iR, data.get(iC).get(iR));
        }
      }
    }
  }

  /** @return number of rows read */
  private int fillStoresFromResultSet(List<CProfile> cProfiles, ResultSet resultSet, TStore tStore, UStore uStore)
      throws SQLException {
    int iR = 0;
    while (resultSet.next()) {
      addRow(cProfiles, tStore, uStore, iR, resultSet);
      iR++;
    }
    return iR;
  }

  private void addRow(List<CProfile> cProfiles, TStore tStore, UStore uStore, int iR, ResultSet resultSet)
      throws SQLException {
    for (CProfile cProfile : cProfiles) {
      Object currObject = resultSet.getObject(cProfile.getColIdSql());
      if (cProfile.getCsType().isTimeStamp()) {
        tStore.add(cProfile.getColId(), iR, converter.getKeyValue(currObject, cProfile));
      } else {
        uStore.add(cProfile, iR, currObject);
      }
    }
  }

  /**
   * When the block already exists (same first timestamp as an earlier batch), every column
   * is re-stored in the storage type of that block so that both batches share one format.
   *
   * @return rows already stored in the block, {@code 0} for a new block
   */
  private int applyExistingBlockSTypes(byte tableId, long blockId, List<CProfile> cProfiles,
                                       UStore uStore, Map<Integer, SType> colIdSTypeMap) {
    Metadata existing;
    try {
      existing = rawDAO.getMetadata(MetadataKey.builder().tableId(tableId).blockId(blockId).build());
    } catch (RuntimeException e) {
      // No block with this id (or a backend without block metadata): nothing to align with
      return 0;
    }
    if (existing == null) {
      return 0;
    }
    int existingRows = 0;
    CProfile tsProfile = cProfiles.stream().filter(p -> p.getCsType().isTimeStamp()).findFirst().orElse(null);
    if (tsProfile != null) {
      long[] stored = rawDAO.getRawLong(tableId, blockId, tsProfile.getColId());
      existingRows = stored == null ? 0 : stored.length;
    }
    if (existingRows == 0) {
      return 0;
    }

    for (CProfile cProfile : cProfiles) {
      if (cProfile.getCsType().isTimeStamp()) continue;
      SType blockType = storageTypeOf(cProfile.getColId(), existing);
      if (blockType == null) continue; // column was not part of the block
      uStore.forceStorageType(cProfile, blockType);
      colIdSTypeMap.put(cProfile.getColId(), blockType);
    }
    return existingRows;
  }

  private static SType storageTypeOf(int colId, Metadata metadata) {
    if (metadata.getRawColIds() != null) {
      for (int id : metadata.getRawColIds()) if (id == colId) return SType.RAW;
    }
    if (metadata.getEnumColIds() != null) {
      for (int id : metadata.getEnumColIds()) if (id == colId) return SType.ENUM;
    }
    if (metadata.getHistogramColIds() != null) {
      for (int id : metadata.getHistogramColIds()) if (id == colId) return SType.HISTOGRAM;
    }
    return null;
  }

  /** Stores timestamps, column data and the header (last) of one block. */
  private void storeBlock(byte tableId, boolean compression, List<CProfile> cProfiles,
                          TStore tStore, UStore uStore, Map<Integer, SType> colIdSTypeMap) {
    long blockId = tStore.getBlockId();
    int existingRows = applyExistingBlockSTypes(tableId, blockId, cProfiles, uStore, colIdSTypeMap);

    StorageContext context = StorageContext.builder()
        .tableId(tableId)
        .blockId(blockId)
        .timestamps(new long[0]) // Not needed for write operations
        .rawDAO(rawDAO)
        .enumDAO(enumDAO)
        .histogramDAO(histogramDAO)
        .converter(converter)
        .compressionEnabled(compression)
        .existingBlockRowCount(existingRows)
        .readRegistry(storageManager.getReadRegistry())
        .writeRegistry(storageManager.getWriteRegistry())
        .build();

    // Timestamps first, then column data, the header last: a retry after a failure before the
    // header is written rewrites identical content (idempotent no-op in the DAOs).
    storeTStore(tableId, blockId, compression, tStore);

    Map<Integer, SType> actualSTypeMap = uStore.getStorageTypeMap();
    Map<CProfile, SType> profileStorageMap = new HashMap<>();
    for (CProfile profile : cProfiles) {
      if (!profile.getCsType().isTimeStamp()) {
        SType sType = actualSTypeMap.get(profile.getColId());
        if (sType == null) {
          throw new IllegalStateException(
              "Storage type is not set for column " + profile.getColName() + " (colId=" + profile.getColId() + ")");
        }
        profileStorageMap.put(profile, sType);
      }
    }

    storageManager.writeAllData(context, uStore, profileStorageMap);

    storeMetadataLocal(tableId, blockId, cProfiles, actualSTypeMap);
  }

  private void storeMetadataLocal(byte tableId,
                                  long blockId,
                                  List<CProfile> cProfiles,
                                  Map<Integer, SType> colIdSTypeMap) {
    List<Byte> rawCTypeKeys = new ArrayList<>();
    List<Integer> rawColIds = new ArrayList<>();
    List<Integer> enumColIds = new ArrayList<>();
    List<Integer> histogramColIds = new ArrayList<>();

    cProfiles.forEach(cProfile -> {
      if (cProfile.getCsType().isTimeStamp()) {
        return;
      }
      SType sType = colIdSTypeMap.get(cProfile.getColId());
      if (SType.RAW.equals(sType)) {
        rawCTypeKeys.add(cProfile.getCsType().getCType().getKey());
        rawColIds.add(cProfile.getColId());
      } else if (SType.ENUM.equals(sType)) {
        enumColIds.add(cProfile.getColId());
      } else if (SType.HISTOGRAM.equals(sType)) {
        histogramColIds.add(cProfile.getColId());
      } else {
        throw new IllegalStateException(
            "Storage type is not set for column " + cProfile.getColName() + " (colId=" + cProfile.getColId() + ")");
      }
    });

    this.rawDAO.putMetadata(tableId, blockId, getByteFromList(rawCTypeKeys),
                            rawColIds.stream().mapToInt(j -> j).toArray(),
                            enumColIds.stream().mapToInt(j -> j).toArray(),
                            histogramColIds.stream().mapToInt(j -> j).toArray());
  }

  private void storeTStore(byte tableId,
                           long blockId,
                           boolean compression,
                           TStore tStore) {
    if (compression) {
      rawDAO.putCompressed(tableId, blockId, tStore.getMapping(), tStore.getRawData());
    } else {
      rawDAO.putLong(tableId, blockId, tStore.mappingToArray(), tStore.dataToArray());
    }
  }

  private void runFullModeAnalysisQuietly(byte tableId, List<CProfile> cProfiles, UStore uStore, int rowCount) {
    try {
      fullModeColumnAnalyze(tableId, cProfiles, uStore, rowCount);
    } catch (RuntimeException e) {
      log.warn("Column analysis failed, block is already stored: tableId={}", tableId, e);
    }
  }

  private void fullModeColumnAnalyze(byte tableId,
                                     List<CProfile> cProfiles,
                                     UStore uStore,
                                     int rowCount) {
    String tableName = metaModelApi.getTableName(tableId);
    AType aType = metaModelApi.getAnalyzeType(tableName);

    if (aType == AType.ON_LOAD) {
      return;
    }

    List<CProfile> nonTimestampColumns = cProfiles.stream()
        .filter(isNotTimestamp)
        .toList();

    if (nonTimestampColumns.isEmpty()) {
      return;
    }

    switch (aType) {
      case FULL_PASS_ONCE -> {
        if (statisticsService.isFullPassDone(tableId)) {
          log.debug("Full pass already done for table {}", tableName);
          return;
        }
        log.info("Performing full pass analysis for table {}", tableName);
        for (CProfile cProfile : nonTimestampColumns) {
          int colId = cProfile.getColId();
          SType newSType = uStore.analyzeColumn(colId, rowCount, cProfile);
          statisticsService.updateSType(tableId, colId, newSType);
        }
        statisticsService.setFullPassDone(tableId);
      }
      case FULL_PASS_EACH -> {
        CProfile cProfile = nextColumnToAnalyze(tableId, nonTimestampColumns);
        if (cProfile != null) {
          log.info("Analyzing column {} in table {}", cProfile.getColName(), tableName);
          SType newSType = uStore.analyzeColumn(cProfile.getColId(), rowCount, cProfile);
          statisticsService.updateSType(tableId, cProfile.getColId(), newSType);
          // Advance the pointer only after a successful analysis, so a failed one is retried
          statisticsService.setLastAnalyzedColId(tableId, cProfile.getColId());
        }
      }
      default -> {
      }
    }
  }

  private CProfile nextColumnToAnalyze(byte tableId, List<CProfile> nonTimestampColumns) {
    Integer lastColId = statisticsService.getLastAnalyzedColId(tableId);
    int index = 0;

    if (lastColId != null) {
      for (int i = 0; i < nonTimestampColumns.size(); i++) {
        if (nonTimestampColumns.get(i).getColId() == lastColId) {
          index = (i + 1) % nonTimestampColumns.size();
          break;
        }
      }
    }
    return nonTimestampColumns.get(index);
  }
}
