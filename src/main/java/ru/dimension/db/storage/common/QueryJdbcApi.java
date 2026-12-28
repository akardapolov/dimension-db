package ru.dimension.db.storage.common;

import static ru.dimension.db.service.mapping.Mapper.LONG_NULL;
import static ru.dimension.db.service.mapping.Mapper.convertRawToLong;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;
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
import ru.dimension.db.model.profile.table.TType;
import ru.dimension.db.sql.BatchResultSet;
import ru.dimension.db.sql.BatchResultSetSqlImpl;
import ru.dimension.db.storage.dialect.DatabaseDialect;
import ru.dimension.db.util.PercentileUtil;

/**
 * SQL composer shared by the JDBC-backed storages. Filter values of a {@link CompositeFilter}
 * are inlined by the dialects with literal escaping (single quotes doubled); the only bound
 * parameters are the two timestamps of the range.
 */
@Log4j2
public abstract class QueryJdbcApi {

  protected final BasicDataSource basicDataSource;

  protected QueryJdbcApi(BasicDataSource basicDataSource) {
    this.basicDataSource = basicDataSource;
  }

  private static UnsupportedOperationException unsupported(GroupFunction groupFunction) {
    return new UnsupportedOperationException("Not supported group function: " + groupFunction);
  }

  protected List<StackedColumn> getStackedCommon(String tableName,
                                                 CProfile tsCProfile,
                                                 CProfile cProfile,
                                                 GroupFunction groupFunction,
                                                 CompositeFilter compositeFilter,
                                                 long begin,
                                                 long end,
                                                 DatabaseDialect databaseDialect) {
    String colName = cProfile.getColName().toLowerCase();
    String whereClass = databaseDialect.getWhereClassWithCompositeFilter(tsCProfile, compositeFilter);

    try (Connection conn = basicDataSource.getConnection()) {

      if (GroupFunction.COUNT.equals(groupFunction)) {
        String selectClass = databaseDialect.getSelectClassStacked(groupFunction, cProfile);
        String query = getQueryStackedCommon(tableName, colName, groupFunction, selectClass, whereClass);

        log.debug("Query: {}", query);

        try (PreparedStatement ps = conn.prepareStatement(query)) {
          int paramIndex = 1;
          databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, begin);
          databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, end);

          try (ResultSet rs = ps.executeQuery()) {
            StackedColumn column = new StackedColumn();
            column.setKey(begin);
            column.setTail(end);

            while (rs.next()) {
              fillKeyData(rs, groupFunction, column);
            }

            return List.of(column);
          }
        }
      }

      if (!GroupFunction.SUM.equals(groupFunction) && !GroupFunction.AVG.equals(groupFunction)) {
        throw unsupported(groupFunction);
      }
      String aggregateExpr = GroupFunction.AVG.equals(groupFunction)
          ? "AVG(" + colName + ")"
          : "SUM(" + colName + ")";

      String query = "SELECT " + aggregateExpr + " AS value FROM " + tableName + " " + whereClass;

      log.debug("Query: {}", query);

      try (PreparedStatement ps = conn.prepareStatement(query)) {
        int paramIndex = 1;
        databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, begin);
        databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, end);

        try (ResultSet rs = ps.executeQuery()) {
          StackedColumn column = new StackedColumn();
          column.setKey(begin);
          column.setTail(end);

          if (rs.next()) {
            double value = rs.getDouble(1);
            if (!rs.wasNull()) {
              if (GroupFunction.AVG.equals(groupFunction)) {
                column.getKeyAvg().put(cProfile.getColName(), value);
              } else {
                column.getKeySum().put(cProfile.getColName(), value);
              }
            }
          }

          return List.of(column);
        }
      }
    } catch (SQLException e) {
      log.error("Stacked query failed for table {}: {}", tableName, e.getMessage());
      throw new RuntimeException("Error executing stacked query with composite filter: " + e.getMessage(), e);
    }
  }

  protected List<StackedColumn> getStackedCommonRegular(String tableName,
                                                        CProfile cProfile,
                                                        GroupFunction groupFunction,
                                                        CompositeFilter compositeFilter,
                                                        int limit,
                                                        DatabaseDialect databaseDialect) {
    if (!GroupFunction.COUNT.equals(groupFunction)
        && !GroupFunction.SUM.equals(groupFunction)
        && !GroupFunction.AVG.equals(groupFunction)) {
      throw unsupported(groupFunction);
    }

    String colName = cProfile.getColName().toLowerCase();
    String selectClass = databaseDialect.getSelectClassStacked(groupFunction, cProfile);
    String query = selectClass + "FROM " + regularSubQuery(tableName, compositeFilter, limit, databaseDialect)
        + " GROUP BY " + colName;

    log.debug("Query: {}", query);

    StackedColumn column = new StackedColumn();
    column.setKey(0);
    column.setTail(0);

    try (Connection conn = basicDataSource.getConnection();
         PreparedStatement ps = conn.prepareStatement(query);
         ResultSet rs = ps.executeQuery()) {

      while (rs.next()) {
        fillKeyData(rs, groupFunction, column);
      }
    } catch (SQLException e) {
      log.error("Query failed: {}", query);
      throw new RuntimeException("Error executing stacked query for regular table: " + e.getMessage(), e);
    }

    return List.of(column);
  }

  private String getQueryStackedCommon(String tableName,
                                       String colName,
                                       GroupFunction groupFunction,
                                       String selectClass,
                                       String whereClass) {
    if (!GroupFunction.COUNT.equals(groupFunction)
        && !GroupFunction.SUM.equals(groupFunction)
        && !GroupFunction.AVG.equals(groupFunction)) {
      throw unsupported(groupFunction);
    }
    return selectClass + "FROM " + tableName + " " + whereClass + " GROUP BY " + colName;
  }

  /**
   * Limited sub-select over a regular table: {@code (SELECT * FROM t WHERE ... <limit>) sub_t}.
   * Dialects whose limit clause is OFFSET/FETCH based get a deterministic no-op ordering.
   */
  private static String regularSubQuery(String tableName,
                                        CompositeFilter compositeFilter,
                                        Integer limit,
                                        DatabaseDialect databaseDialect) {
    String whereClause = (compositeFilter != null && compositeFilter.getConditions() != null
        && !compositeFilter.getConditions().isEmpty())
        ? databaseDialect.getWhereClassWithCompositeFilterNoTimestamp(compositeFilter)
        : "";
    String limitClause = databaseDialect.getLimitClass(limit);
    String orderBy = (!limitClause.isBlank() && databaseDialect.limitClauseRequiresOrderBy())
        ? databaseDialect.getOrderByForOffset()
        : "";

    StringJoiner sub = new StringJoiner(" ", "(SELECT * FROM ", ") sub_t");
    sub.add(tableName);
    if (!whereClause.isBlank()) sub.add(whereClause);
    if (!orderBy.isBlank()) sub.add(orderBy);
    if (!limitClause.isBlank()) sub.add(limitClause);
    return sub.toString();
  }

  protected List<StackedColumn> getStackedPercentileNumericCommon(String tableName,
                                                                  CProfile tsCProfile,
                                                                  CProfile cProfile,
                                                                  PercentileFunction percentileFunction,
                                                                  CompositeFilter compositeFilter,
                                                                  long begin,
                                                                  long end,
                                                                  DatabaseDialect databaseDialect) {
    String whereClass = databaseDialect.getWhereClassWithCompositeFilter(tsCProfile, compositeFilter);
    String colNameOriginal = cProfile.getColName();
    double percentileValue;

    if (databaseDialect.supportsNativeNumericPercentile()) {
      String selectClass = databaseDialect.getSelectClassStackedPercentile(percentileFunction, cProfile);
      String query = selectClass + "FROM " + tableName + " " + whereClass;
      log.debug("Query: {}", query);

      try (Connection conn = basicDataSource.getConnection();
           PreparedStatement ps = conn.prepareStatement(query)) {
        int paramIndex = 1;
        databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, begin);
        databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, end);

        try (ResultSet rs = ps.executeQuery()) {
          if (!rs.next()) {
            return List.of();
          }
          percentileValue = rs.getDouble(1);
          if (rs.wasNull()) {
            return List.of();
          }
        }
      } catch (SQLException e) {
        throw new RuntimeException("Error executing native percentile query: " + e.getMessage(), e);
      }
    } else {
      List<Double> values = new ArrayList<>();
      String colName = cProfile.getColName().toLowerCase();
      String query = "SELECT " + colName + " FROM " + tableName + " " + whereClass;
      log.debug("Query: {}", query);

      try (Connection conn = basicDataSource.getConnection();
           PreparedStatement ps = conn.prepareStatement(query)) {
        int paramIndex = 1;
        databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, begin);
        databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, end);

        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            double v = rs.getDouble(1);
            if (!rs.wasNull()) {
              values.add(v);
            }
          }
        }
      } catch (SQLException e) {
        throw new RuntimeException("Error executing in-memory percentile fetch: " + e.getMessage(), e);
      }

      if (values.isEmpty()) {
        return List.of();
      }
      percentileValue = PercentileUtil.compute(values, percentileFunction.getValue());
    }

    Map<String, Double> keyPercentile = new LinkedHashMap<>();
    keyPercentile.put(colNameOriginal, percentileValue);

    StackedColumn column = StackedColumn.builder()
        .key(begin)
        .tail(end)
        .keyPercentile(keyPercentile)
        .build();
    return List.of(column);
  }

  protected List<StackedColumn> getStackedPercentileCountCommon(String tableName,
                                                                CProfile tsCProfile,
                                                                CProfile cProfile,
                                                                PercentileFunction percentileFunction,
                                                                GranularityFunction granularityFunction,
                                                                CompositeFilter compositeFilter,
                                                                long begin,
                                                                long end,
                                                                DatabaseDialect databaseDialect) {
    GranularityFunction resolved = GranularityFunction.resolve(granularityFunction, begin, end);
    long bucketSize = resolved.getMillis();
    List<long[]> buckets = PercentileUtil.buildBuckets(begin, end, bucketSize);

    String keyCol = cProfile.getColName().toLowerCase();
    String tsCol = tsCProfile.getColName().toLowerCase();
    String query = "SELECT " + tsCol + ", " + keyCol + " FROM " + tableName + " "
        + databaseDialect.getWhereClassWithCompositeFilter(tsCProfile, compositeFilter);
    log.debug("Query: {}", query);

    List<Map<String, Integer>> perBucket = new ArrayList<>(buckets.size());
    for (int i = 0; i < buckets.size(); i++) {
      perBucket.add(new LinkedHashMap<>());
    }

    try (Connection conn = basicDataSource.getConnection();
         PreparedStatement ps = conn.prepareStatement(query)) {
      int paramIndex = 1;
      databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, begin);
      databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, end);

      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          long ts = convertRawToLong(rs.getObject(1), tsCProfile);
          if (ts == LONG_NULL) {
            continue; // a NULL timestamp belongs to no bucket
          }
          int b = PercentileUtil.bucketIndex(buckets, begin, bucketSize, ts);
          if (b < 0) {
            continue; // outside the grid (e.g. the dialect truncated begin to seconds)
          }
          String key = Objects.requireNonNullElse(rs.getString(2), "");
          perBucket.get(b).merge(key, 1, Integer::sum);
        }
      }
    } catch (SQLException e) {
      throw new RuntimeException("Error executing COUNT percentile fetch: " + e.getMessage(), e);
    }

    return PercentileUtil.buildCountResult(perBucket, percentileFunction.getValue(), begin, end);
  }

  protected List<GanttColumnCount> getGanttCountCommon(String tableName,
                                                       CProfile tsCProfile,
                                                       CProfile firstGrpBy,
                                                       CProfile secondGrpBy,
                                                       CompositeFilter compositeFilter,
                                                       long begin,
                                                       long end,
                                                       DatabaseDialect databaseDialect) {
    String query =
        databaseDialect.getSelectClassGantt(firstGrpBy, secondGrpBy) +
            " FROM " + tableName + " " +
            databaseDialect.getWhereClassWithCompositeFilter(tsCProfile, compositeFilter) +
            " GROUP BY " + firstGrpBy.getColName().toLowerCase() + ", " + secondGrpBy.getColName().toLowerCase();
    log.debug("Query: {}", query);

    Map<String, Map<String, Integer>> map = new LinkedHashMap<>();

    try (Connection conn = basicDataSource.getConnection();
         PreparedStatement ps = conn.prepareStatement(query)) {

      int paramIndex = 1;
      databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, begin);
      databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, end);

      try (ResultSet rs = ps.executeQuery()) {
        collectGanttCount(rs, map);
      }
    } catch (SQLException e) {
      throw new RuntimeException("Error executing Gantt query with composite filter: " + e.getMessage(), e);
    }

    return toGanttCount(map);
  }

  protected List<GanttColumnCount> getGanttCountCommonRegular(String tableName,
                                                              CProfile firstGrpBy,
                                                              CProfile secondGrpBy,
                                                              CompositeFilter compositeFilter,
                                                              int limit,
                                                              DatabaseDialect databaseDialect) {
    String query =
        "SELECT " + firstGrpBy.getColName().toLowerCase() + ", " + secondGrpBy.getColName().toLowerCase()
            + ", COUNT(*) FROM " + regularSubQuery(tableName, compositeFilter, limit, databaseDialect)
            + " GROUP BY " + firstGrpBy.getColName().toLowerCase() + ", " + secondGrpBy.getColName().toLowerCase();
    log.debug("Query: {}", query);

    Map<String, Map<String, Integer>> map = new LinkedHashMap<>();

    try (Connection conn = basicDataSource.getConnection();
         PreparedStatement ps = conn.prepareStatement(query);
         ResultSet rs = ps.executeQuery()) {
      collectGanttCount(rs, map);
    } catch (SQLException e) {
      throw new RuntimeException("Error executing Gantt query for regular table: " + e.getMessage(), e);
    }

    return toGanttCount(map);
  }

  /**
   * {@code NULL} and an empty string collapse into one key, so counts are summed
   * instead of overwriting each other; a {@code COUNT(*)} wider than int fails loudly.
   */
  private static void collectGanttCount(ResultSet rs, Map<String, Map<String, Integer>> map) throws SQLException {
    while (rs.next()) {
      String key = Objects.requireNonNullElse(rs.getString(1), "");
      String keyGantt = Objects.requireNonNullElse(rs.getString(2), "");
      int countGantt = Math.toIntExact(rs.getLong(3));

      map.computeIfAbsent(key, k -> new LinkedHashMap<>()).merge(keyGantt, countGantt, Integer::sum);
    }
  }

  private static List<GanttColumnCount> toGanttCount(Map<String, Map<String, Integer>> map) {
    List<GanttColumnCount> ganttColumnCounts = new ArrayList<>(map.size());
    for (Map.Entry<String, Map<String, Integer>> entry : map.entrySet()) {
      ganttColumnCounts.add(new GanttColumnCount(entry.getKey(), entry.getValue()));
    }
    return ganttColumnCounts;
  }

  private void fillKeyData(ResultSet rs,
                           GroupFunction groupFunction,
                           StackedColumn column) throws SQLException {
    String key = Objects.requireNonNullElse(rs.getString(1), "");

    if (GroupFunction.COUNT.equals(groupFunction)) {
      int count = Math.toIntExact(rs.getLong(2));
      column.getKeyCount().merge(key, count, Integer::sum);
    } else if (GroupFunction.SUM.equals(groupFunction)) {
      column.getKeySum().merge(key, rs.getDouble(2), Double::sum);
    } else if (GroupFunction.AVG.equals(groupFunction)) {
      // GROUP BY already yields one average per key; NULL and "" are the only collision possible
      column.getKeyAvg().put(key, rs.getDouble(2));
    } else {
      throw unsupported(groupFunction);
    }
  }

  protected List<GanttColumnSum> getGanttSumCommon(String tableName,
                                                   CProfile tsCProfile,
                                                   CProfile firstGrpBy,
                                                   CProfile secondGrpBy,
                                                   CompositeFilter compositeFilter,
                                                   long begin,
                                                   long end,
                                                   DatabaseDialect databaseDialect) {
    String query =
        "SELECT " + firstGrpBy.getColName().toLowerCase() + ", SUM(" + secondGrpBy.getColName().toLowerCase() + ") " +
            "FROM " + tableName + " " +
            databaseDialect.getWhereClassWithCompositeFilter(tsCProfile, compositeFilter) +
            " GROUP BY " + firstGrpBy.getColName().toLowerCase();
    log.debug("Query: {}", query);

    Map<String, Double> sums = new LinkedHashMap<>();

    try (Connection conn = basicDataSource.getConnection();
         PreparedStatement ps = conn.prepareStatement(query)) {

      int paramIndex = 1;
      databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, begin);
      databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, end);

      try (ResultSet rs = ps.executeQuery()) {
        collectGanttSum(rs, sums);
      }
    } catch (SQLException e) {
      throw new RuntimeException("Error executing gantt sum with composite filter query: " + e.getMessage(), e);
    }

    return toGanttSum(sums);
  }

  protected List<GanttColumnSum> getGanttSumCommonRegular(String tableName,
                                                          CProfile firstGrpBy,
                                                          CProfile secondGrpBy,
                                                          CompositeFilter compositeFilter,
                                                          int limit,
                                                          DatabaseDialect databaseDialect) {
    String query =
        "SELECT " + firstGrpBy.getColName().toLowerCase() + ", SUM(" + secondGrpBy.getColName().toLowerCase() + ") " +
            "FROM " + regularSubQuery(tableName, compositeFilter, limit, databaseDialect) +
            " GROUP BY " + firstGrpBy.getColName().toLowerCase();
    log.debug("Query: {}", query);

    Map<String, Double> sums = new LinkedHashMap<>();

    try (Connection conn = basicDataSource.getConnection();
         PreparedStatement ps = conn.prepareStatement(query);
         ResultSet rs = ps.executeQuery()) {
      collectGanttSum(rs, sums);
    } catch (SQLException e) {
      throw new RuntimeException("Error executing gantt sum for regular table: " + e.getMessage(), e);
    }

    return toGanttSum(sums);
  }

  /** {@code NULL} and "" collapse into one key: sums of the two groups are added. */
  private static void collectGanttSum(ResultSet rs, Map<String, Double> sums) throws SQLException {
    while (rs.next()) {
      String key = Objects.requireNonNullElse(rs.getString(1), "");
      sums.merge(key, rs.getDouble(2), Double::sum);
    }
  }

  private static List<GanttColumnSum> toGanttSum(Map<String, Double> sums) {
    List<GanttColumnSum> results = new ArrayList<>(sums.size());
    sums.forEach((key, sum) -> results.add(new GanttColumnSum(key, sum)));
    return results;
  }

  protected List<String> getDistinctCommon(String tableName,
                                           CProfile tsCProfile,
                                           CProfile cProfile,
                                           OrderBy orderBy,
                                           CompositeFilter compositeFilter,
                                           int limit,
                                           long begin,
                                           long end,
                                           DatabaseDialect databaseDialect) {
    String colName = cProfile.getColName().toLowerCase();

    String query =
        "SELECT DISTINCT " + colName +
            " FROM " + tableName + " " +
            databaseDialect.getWhereClassWithCompositeFilter(tsCProfile, compositeFilter) +
            databaseDialect.getOrderByClass(cProfile, orderBy) +
            databaseDialect.getLimitClass(limit);
    log.debug("Query: {}", query);

    List<String> distinctValues = new ArrayList<>();

    try (Connection conn = basicDataSource.getConnection();
         PreparedStatement ps = conn.prepareStatement(query)) {

      int paramIndex = 1;
      databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, begin);
      databaseDialect.setDateTime(tsCProfile, ps, paramIndex++, end);

      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          distinctValues.add(Objects.requireNonNullElse(rs.getString(1), ""));
        }
      }
    } catch (SQLException e) {
      throw new RuntimeException("Error getting distinct values with composite filter: " + e.getMessage(), e);
    }

    return distinctValues;
  }

  protected List<String> getDistinctCommonRegular(String tableName,
                                                  CProfile cProfile,
                                                  OrderBy orderBy,
                                                  CompositeFilter compositeFilter,
                                                  int limit,
                                                  DatabaseDialect databaseDialect) {
    String colName = cProfile.getColName().toLowerCase();

    String query =
        "SELECT DISTINCT " + colName +
            " FROM " + tableName + " " +
            regularWhere(compositeFilter, databaseDialect) +
            databaseDialect.getOrderByClass(cProfile, orderBy) +
            databaseDialect.getLimitClass(limit);
    log.debug("Query: {}", query);

    List<String> distinctValues = new ArrayList<>();

    try (Connection conn = basicDataSource.getConnection();
         PreparedStatement ps = conn.prepareStatement(query);
         ResultSet rs = ps.executeQuery()) {

      while (rs.next()) {
        distinctValues.add(Objects.requireNonNullElse(rs.getString(1), ""));
      }
    } catch (SQLException e) {
      throw new RuntimeException("Error getting distinct values for regular table: " + e.getMessage(), e);
    }

    return distinctValues;
  }

  private static String regularWhere(CompositeFilter compositeFilter, DatabaseDialect databaseDialect) {
    return (compositeFilter != null && compositeFilter.getConditions() != null
        && !compositeFilter.getConditions().isEmpty())
        ? databaseDialect.getWhereClassWithCompositeFilterNoTimestamp(compositeFilter) + " "
        : "";
  }

  /**
   * Batch reader over a table. The timestamp column and the table type are taken from the
   * table metadata, not from the requested column subset: without the timestamp column in
   * the subset a time-series range would otherwise be ignored and the whole table read.
   */
  protected BatchResultSet getBatchResultSetCommon(String tableName,
                                                   long begin,
                                                   long end,
                                                   int fetchSize,
                                                   List<CProfile> cProfiles,
                                                   DatabaseDialect databaseDialect,
                                                   MetaModelApi metaModelApi) {
    TType tableType = metaModelApi.getTableType(tableName);
    if (TType.TIME_SERIES.equals(tableType)) {
      CProfile tsCProfile = metaModelApi.getTimestampCProfile(tableName);
      long maxBlockId = getLastBlockIdLocal(tableName, tsCProfile, begin, end, databaseDialect);
      return new BatchResultSetSqlImpl(tableName, fetchSize, begin, end, maxBlockId,
                                       cProfiles, basicDataSource, databaseDialect, TType.TIME_SERIES);
    }

    long totalRows = getRowCount(tableName);
    return new BatchResultSetSqlImpl(tableName, fetchSize, 0, totalRows, totalRows,
                                     cProfiles, basicDataSource, databaseDialect, TType.REGULAR);
  }

  protected long getRowCount(String tableName) {
    String query = "SELECT COUNT(*) FROM " + tableName;

    try (Connection conn = basicDataSource.getConnection();
         PreparedStatement ps = conn.prepareStatement(query);
         ResultSet rs = ps.executeQuery()) {
      if (rs.next()) {
        return rs.getLong(1);
      }
      return 0L;
    } catch (SQLException e) {
      throw new RuntimeException("Error getting row count of table " + tableName + ": " + e.getMessage(), e);
    }
  }

  /**
   * @return smallest timestamp in [{@code begin}, {@code end}], {@code Long.MAX_VALUE} when
   *     the range is empty (same contract as the Berkeley DB storage).
   */
  protected long getFirstBlockIdLocal(String tableName,
                                      CProfile tsCProfile,
                                      long begin,
                                      long end,
                                      DatabaseDialect databaseDialect) {
    String colName = tsCProfile.getColName().toLowerCase();
    boolean unbounded = Long.MIN_VALUE == begin;
    String query = "SELECT MIN(" + colName + ") FROM " + tableName
        + (unbounded ? "" : " " + databaseDialect.getWhereClass(tsCProfile, null, null, null));

    try (Connection conn = basicDataSource.getConnection(); PreparedStatement ps = conn.prepareStatement(query)) {
      if (!unbounded) {
        databaseDialect.setDateTime(tsCProfile, ps, 1, begin);
        databaseDialect.setDateTime(tsCProfile, ps, 2, end);
      }
      try (ResultSet rs = ps.executeQuery()) {
        Object min = rs.next() ? rs.getObject(1) : null;
        return min != null ? convertRawToLong(min, tsCProfile) : Long.MAX_VALUE;
      }
    } catch (SQLException e) {
      throw new RuntimeException("Error finding first timestamp of table " + tableName
                                     + " [" + begin + ", " + end + "]: " + e.getMessage(), e);
    }
  }

  /**
   * @return greatest timestamp in [{@code begin}, {@code end}], {@code 0} when the range is
   *     empty (same contract as the Berkeley DB storage).
   */
  protected long getLastBlockIdLocal(String tableName,
                                     CProfile tsCProfile,
                                     long begin,
                                     long end,
                                     DatabaseDialect databaseDialect) {
    String colName = tsCProfile.getColName().toLowerCase();
    boolean unbounded = Long.MAX_VALUE == end;
    String query = "SELECT MAX(" + colName + ") FROM " + tableName
        + (unbounded ? "" : " " + databaseDialect.getWhereClass(tsCProfile, null, null, null));

    try (Connection conn = basicDataSource.getConnection(); PreparedStatement ps = conn.prepareStatement(query)) {
      if (!unbounded) {
        databaseDialect.setDateTime(tsCProfile, ps, 1, begin);
        databaseDialect.setDateTime(tsCProfile, ps, 2, end);
      }
      try (ResultSet rs = ps.executeQuery()) {
        Object max = rs.next() ? rs.getObject(1) : null;
        return max != null ? convertRawToLong(max, tsCProfile) : 0L;
      }
    } catch (SQLException e) {
      throw new RuntimeException("Error finding last timestamp of table " + tableName
                                     + " [" + begin + ", " + end + "]: " + e.getMessage(), e);
    }
  }

  /** @throws UnsupportedOperationException when the column's DB type contains {@code dataType} */
  protected static void checkDataType(CProfile cProfile, String dataType) {
    String typeName = cProfile.getColDbTypeName();
    if (typeName != null
        && typeName.toUpperCase(Locale.ROOT).contains(dataType.toUpperCase(Locale.ROOT))) {
      throw new UnsupportedOperationException(
          "Operation is not supported for " + dataType + " column " + cProfile.getColName());
    }
  }
}
