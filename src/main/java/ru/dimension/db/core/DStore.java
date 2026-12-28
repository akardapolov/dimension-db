package ru.dimension.db.core;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import ru.dimension.db.exception.BeginEndWrongOrderException;
import ru.dimension.db.exception.EnumByteExceedException;
import ru.dimension.db.exception.GanttColumnNotSupportedException;
import ru.dimension.db.exception.SqlColMetadataException;
import ru.dimension.db.exception.TableNameEmptyException;
import ru.dimension.db.model.GranularityFunction;
import ru.dimension.db.model.GroupFunction;
import ru.dimension.db.model.OrderBy;
import ru.dimension.db.model.PercentileFunction;
import ru.dimension.db.model.filter.CompositeFilter;
import ru.dimension.db.model.output.BlockKeyTail;
import ru.dimension.db.model.output.GanttColumnCount;
import ru.dimension.db.model.output.GanttColumnSum;
import ru.dimension.db.model.output.NumericBucketStat;
import ru.dimension.db.model.output.StackedColumn;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.SProfile;
import ru.dimension.db.model.profile.TProfile;
import ru.dimension.db.sql.BatchResultSet;

/**
 * Main Dimension DB API for data management
 */
public interface DStore {

  /**
   * Get Table profile
   *
   * @param tableName - Table name
   * @return TProfile - Table profile
   */
  TProfile getTProfile(String tableName) throws TableNameEmptyException;

  /**
   * Load metadata from storage profile directly
   *
   * @param sProfile - Storage profile
   * @return TProfile - Table profile
   */
  TProfile loadDirectTableMetadata(SProfile sProfile) throws TableNameEmptyException;

  /**
   * Load metadata from connection using query
   *
   * @param connection - JDBC connection
   * @param query      - Query text
   * @param sProfile   - Storage profile
   * @return TProfile  - Table profile
   */
  TProfile loadJdbcTableMetadata(Connection connection,
                                 String query,
                                 SProfile sProfile)
      throws SQLException, TableNameEmptyException;


  /**
   * Load metadata from connection using schema and table name (Oracle specific)
   *
   * @param connection    - JDBC connection
   * @param sqlSchemaName - Schema name
   * @param sqlTableName  - Table name
   * @param sProfile      - Storage profile
   * @return TProfile     - Table profile
   */
  TProfile loadJdbcTableMetadata(Connection connection,
                                 String sqlSchemaName,
                                 String sqlTableName,
                                 SProfile sProfile)
      throws SQLException, TableNameEmptyException;

  /**
   * Update Table profile with new timestamp column
   *
   * @param tableName           - Table name
   * @param timestampColumnName - Timestamp column name
   */
  void setTimestampColumn(String tableName,
                          String timestampColumnName)
      throws TableNameEmptyException;

  /**
   * Save data in table using intermediate Java table structure
   *
   * @param tableName - Table name
   * @param data      - Intermediate table structure as Java objects to store data
   */
  void putDataDirect(String tableName,
                     List<List<Object>> data)
      throws SqlColMetadataException, EnumByteExceedException;

  /**
   * Save data in table directly from JDBC ResultSet
   *
   * @param tableName - Table name
   * @param resultSet - ResultSet to get data from sql source
   * @return long - timestamp value of column for last row
   */
  long putDataJdbc(String tableName,
                   ResultSet resultSet)
      throws SqlColMetadataException, EnumByteExceedException;

  /**
   * Save data in table in batch mode from JDBC ResultSet
   *
   * @param tableName      - Table name
   * @param resultSet      - ResultSet to get data from sql source
   * @param batchSize      - batch size
   */
  void putDataJdbcBatch(String tableName,
                        ResultSet resultSet,
                        Integer batchSize)
      throws SqlColMetadataException, EnumByteExceedException;

  /**
   * Get list of blocks with key and tail in selected range
   *
   * @param tableName     - Table name
   * @param begin         - start of range
   * @param end           - end of range
   * @return {@literal List<BlockKeyTail>} - list data for key and tail for blocks
   * @throws SqlColMetadataException
   * @throws BeginEndWrongOrderException
   */
  List<BlockKeyTail> getBlockKeyTailList(String tableName,
                                         long begin,
                                         long end)
      throws SqlColMetadataException, BeginEndWrongOrderException;

  /**
   * Get list stacked data by column
   *
   * @param tableName       - Table name
   * @param cProfile        - Column profile
   * @param groupFunction   - COUNT, SUM or AVG
   * @param compositeFilter - Composite filter with multiple conditions (AND/OR logic)
   * @param begin           - start of range
   * @param end             - end of range
   * @return {@literal List<StackedColumn>} - list data in StackedColumn
   * @throws SqlColMetadataException
   * @throws BeginEndWrongOrderException
   */
  List<StackedColumn> getStacked(String tableName,
                                 CProfile cProfile,
                                 GroupFunction groupFunction,
                                 CompositeFilter compositeFilter,
                                 long begin,
                                 long end)
      throws SqlColMetadataException, BeginEndWrongOrderException;

  /**
   * Get list stacked data by column with percentile support.
   *
   * <p>COUNT: the range is split into buckets of the given granularity; for every key the percentile
   * of its per-bucket counts is returned in keyPercentile (nearest-rank, a bucket without the key
   * counts as 0). If fewer than 5 buckets contain data, no percentile is computed: a single column
   * [begin, end] is returned with keyCount (totals per key) and an empty keyPercentile.
   * The last bucket may be shorter than the granularity because end is inclusive.
   *
   * <p>SUM/AVG: the percentile is taken over the raw column values of the range, not over bucket aggregates.
   *
   * <p>For MAP columns COUNT is weighted by the map values, as in the plain COUNT.
   * An empty result is an empty list.
   *
   * @param tableName            - Table name
   * @param cProfile             - Column profile
   * @param groupFunction        - COUNT, SUM or AVG
   * @param percentileFunction   - NONE, P50, P90, P95, P99
   * @param granularityFunction  - AUTO, MINUTE, HOUR, DAY, WEEK, MONTH (used only for COUNT, ignored for SUM/AVG)
   * @param compositeFilter      - Composite filter with multiple conditions (AND/OR logic)
   * @param begin                - start of range
   * @param end                  - end of range
   * @return {@literal List<StackedColumn>}
   * @throws SqlColMetadataException
   * @throws BeginEndWrongOrderException
   */
  List<StackedColumn> getStacked(String tableName,
                                 CProfile cProfile,
                                 GroupFunction groupFunction,
                                 PercentileFunction percentileFunction,
                                 GranularityFunction granularityFunction,
                                 CompositeFilter compositeFilter,
                                 long begin,
                                 long end)
      throws SqlColMetadataException, BeginEndWrongOrderException;

  /**
   * Get statistics of a numeric column per fixed-width time bucket in a single pass over blocks.
   * Buckets are {@code [begin + i * bucketMs, min(begin + (i + 1) * bucketMs, end))}; empty buckets
   * are returned with {@code count = 0} and NaN statistics. Percentiles use the nearest-rank method,
   * and {@code percentiles[i]} matches the i-th requested ratio. BerkeleyDB tables only.
   *
   * @param tableName       - Table name
   * @param cProfile        - Numeric column profile (not Map, Array or timestamp)
   * @param compositeFilter - Composite filter with multiple conditions (AND/OR logic)
   * @param begin           - start of range (inclusive)
   * @param end             - end of range (exclusive)
   * @param bucketMs        - bucket width in milliseconds, must be positive
   * @param percentiles     - ratios in (0, 1], e.g. 0.5, 0.9, 0.95, 0.99
   * @return {@literal List<NumericBucketStat>} - buckets in time order; empty list if begin == end
   * @throws SqlColMetadataException
   * @throws BeginEndWrongOrderException
   */
  List<NumericBucketStat> getNumericBucketStats(String tableName,
                                                CProfile cProfile,
                                                CompositeFilter compositeFilter,
                                                long begin,
                                                long end,
                                                long bucketMs,
                                                double[] percentiles)
      throws SqlColMetadataException, BeginEndWrongOrderException;

  /**
   * Get list of gantt data in single threading
   *
   * @param tableName       - Table name
   * @param firstGrpBy      - Column profile for first level
   * @param secondGrpBy     - Column profile for second level
   * @param compositeFilter - Composite filter with multiple conditions (AND/OR logic)
   * @param begin           - start of range
   * @param end             - end of range
   * @return {@literal List<GanttColumn>} - list data in GanttColumn
   * @throws SqlColMetadataException
   * @throws BeginEndWrongOrderException
   */
  List<GanttColumnCount> getGanttCount(String tableName,
                                       CProfile firstGrpBy,
                                       CProfile secondGrpBy,
                                       CompositeFilter compositeFilter,
                                       long begin,
                                       long end)
      throws SqlColMetadataException, BeginEndWrongOrderException, GanttColumnNotSupportedException;

  /**
   * Get list of gantt data using multithreading
   *
   * @param tableName       - Table name
   * @param firstGrpBy      - Column profile for first level
   * @param secondGrpBy     - Column profile for second level
   * @param compositeFilter - Composite filter with multiple conditions (AND/OR logic)
   * @param batchSize       - batch size of multithreading
   * @param begin           - start of range
   * @param end             - end of range
   * @return {@literal List<GanttColumn>} - list data in GanttColumn
   * @throws SqlColMetadataException
   * @throws BeginEndWrongOrderException
   */
  List<GanttColumnCount> getGanttCount(String tableName,
                                       CProfile firstGrpBy,
                                       CProfile secondGrpBy,
                                       CompositeFilter compositeFilter,
                                       int batchSize,
                                       long begin,
                                       long end)
      throws SqlColMetadataException, BeginEndWrongOrderException, GanttColumnNotSupportedException;

  /**
   * Get list of one-level gantt data using sum function
   *
   * @param tableName       - Table name
   * @param firstGrpBy      - Column profile for first level
   * @param secondGrpBy     - Column profile for second level (ONLY number data type supported)
   * @param compositeFilter - Composite filter with multiple conditions (AND/OR logic)
   * @param begin           - start of range
   * @param end             - end of range
   * @return {@literal List<GanttColumn>} - list data in GanttColumn
   * @throws SqlColMetadataException
   * @throws BeginEndWrongOrderException
   */
  List<GanttColumnSum> getGanttSum(String tableName,
                                   CProfile firstGrpBy,
                                   CProfile secondGrpBy,
                                   CompositeFilter compositeFilter,
                                   long begin,
                                   long end)
      throws SqlColMetadataException, BeginEndWrongOrderException, GanttColumnNotSupportedException;

  /**
   * Get list of distinct data by column
   *
   * @param tableName       - Table name
   * @param cProfile        - Column profile for first level
   * @param compositeFilter - Composite filter with multiple conditions (AND/OR logic)
   * @param orderBy         - ASC or DESC order
   * @param limit           - limit data in list
   * @param begin           - start of range
   * @param end             - end of range
   * @return {@literal List<String>} - list distinct data
   * @throws BeginEndWrongOrderException
   */
  List<String> getDistinct(String tableName,
                           CProfile cProfile,
                           OrderBy orderBy,
                           CompositeFilter compositeFilter,
                           int limit,
                           long begin,
                           long end)
      throws BeginEndWrongOrderException;

  /**
   * Get list of raw data
   *
   * @param tableName - Table name
   * @param begin     - start of range
   * @param end       - end of range
   * @return {@literal List<List<Object>>} - list raw data
   */
  List<List<Object>> getRawDataAll(String tableName,
                                   long begin,
                                   long end);

  /**
   * Get list of raw data with filter by column
   *
   * @param tableName      - Table name
   * @param cProfileFilter - Column profile filter
   * @param filter         - Filter value for column profile filter
   * @param begin          - start of range
   * @param end            - end of range
   * @return {@literal List<List<Object>>} - list raw data
   */
  List<List<Object>> getRawDataAll(String tableName,
                                   CProfile cProfileFilter,
                                   String filter,
                                   long begin,
                                   long end);

  /**
   * Get raw data by column
   *
   * @param tableName - Table name
   * @param cProfile  - Column profile to get data from
   * @param begin     - start of range
   * @param end       - end of range
   * @return {@literal List<Object>} - list raw data by column
   */
  List<List<Object>> getRawDataByColumn(String tableName,
                                        CProfile cProfile,
                                        long begin,
                                        long end);

  /**
   * Get list of raw data for regular table using BatchResultSet
   *
   * @param tableName - Table name
   * @param fetchSize - the number of rows to fetch
   * @return {@literal BatchResultSet} - batch result set
   */
  BatchResultSet getBatchResultSet(String tableName,
                                   int fetchSize);

  /**
   * Get list of raw data for time-series table using BatchResultSet
   *
   * @param tableName - Table name
   * @param begin     - start of range
   * @param end       - end of range
   * @param fetchSize - the number of rows to fetch
   * @return {@literal BatchResultSet} - batch result set
   */
  BatchResultSet getBatchResultSet(String tableName,
                                   long begin,
                                   long end,
                                   int fetchSize);

  /**
   * Get first timestamp value
   *
   * @param tableName - Table name
   * @param begin     - start of range
   * @param end       - end of range
   * @return
   */
  long getFirst(String tableName,
               long begin,
               long end);

  /**
   * Get last timestamp value
   *
   * @param tableName - Table name
   * @param begin     - start of range
   * @param end       - end of range
   * @return
   */
  long getLast(String tableName,
               long begin,
               long end);

  /**
   * Sync data to persistent storage
   */
  void syncBackendDb();

  /**
   * Close persistent storage
   */
  void closeBackendDb();
}
