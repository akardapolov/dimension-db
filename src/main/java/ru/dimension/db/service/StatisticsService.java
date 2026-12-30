package ru.dimension.db.service;

import ru.dimension.db.model.profile.cstype.SType;

public interface StatisticsService {

  boolean isStatByTableExist(byte tableId);

  void removeStat(byte tableId);

  SType getLastSType(byte tableId, int colId, boolean isTimestamp);

  /** Records a new storage type decision for the column (history-based lookup, see getLastSType). */
  void updateSType(byte tableId, int colId, SType sType);

  boolean isFullPassDone(byte tableId);

  void setFullPassDone(byte tableId);

  Integer getLastAnalyzedColId(byte tableId);

  void setLastAnalyzedColId(byte tableId, int colId);
}
