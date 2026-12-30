package ru.dimension.db.service;

import java.sql.ResultSet;
import java.util.List;

public interface StoreService {

  void withTableLock(String tableName, Runnable action);

  void clearTableCache(byte tableId);

  void putDataDirect(String tableName,
                     List<List<Object>> data);

  long putDataJdbc(String tableName,
                   ResultSet resultSet);

  void putDataJdbcBatch(String tableName,
                        ResultSet resultSet,
                        Integer fBaseBatchSize);
}
