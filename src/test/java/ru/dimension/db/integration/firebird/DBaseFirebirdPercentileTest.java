package ru.dimension.db.integration.firebird;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.dbcp2.BasicDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import ru.dimension.db.common.AbstractBackendSQLTest;
import ru.dimension.db.exception.BeginEndWrongOrderException;
import ru.dimension.db.exception.SqlColMetadataException;
import ru.dimension.db.exception.TableNameEmptyException;
import ru.dimension.db.model.GranularityFunction;
import ru.dimension.db.model.GroupFunction;
import ru.dimension.db.model.PercentileFunction;
import ru.dimension.db.model.output.StackedColumn;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.SProfile;
import ru.dimension.db.model.profile.TProfile;
import ru.dimension.db.model.profile.table.BType;

@Log4j2
@TestInstance(Lifecycle.PER_CLASS)
@Disabled
public class DBaseFirebirdPercentileTest extends AbstractBackendSQLTest {

  private static final long MINUTE_MS = 60_000L;

  private final String dbUrl = "jdbc:firebirdsql://localhost:3050//firebird/data/testrs.fdb?charSet=UTF-8";
  private final String driverClassName = "org.firebirdsql.jdbc.FBDriver";
  private final String tableName = "FIREBIRD_PERCENTILE_DATA";
  private final String tsName = "ts";

  private BasicDataSource ds;
  private TProfile tProfile;
  private long rangeBegin;
  private long rangeEnd;

  @BeforeAll
  public void setUp() throws SQLException, TableNameEmptyException {
    BType bType = BType.FIREBIRD;
    this.ds = getDatasource(bType, driverClassName, dbUrl, "SYSDBA", "masterkey");

    try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
      try {
        st.executeUpdate("DROP TABLE " + tableName);
      } catch (SQLException ignored) {
        // table may not exist
      }
      st.executeUpdate("CREATE TABLE " + tableName +
          " (ts TIMESTAMP, long_field BIGINT, string_field VARCHAR(10))");
    }

    rangeBegin = Timestamp.valueOf("2024-01-01 10:00:00").getTime();
    rangeEnd = rangeBegin + 10 * MINUTE_MS;

    try (Connection conn = ds.getConnection();
         PreparedStatement ps = conn.prepareStatement(
             "INSERT INTO " + tableName + " VALUES (?, ?, ?)")) {
      for (int i = 0; i < 10; i++) {
        ps.setTimestamp(1, new Timestamp(rangeBegin + i * MINUTE_MS));
        ps.setLong(2, i + 1L);
        ps.setString(3, (i % 2 == 0) ? "A" : "B");
        ps.executeUpdate();
      }
    }

    initMetaDataBackend(bType, ds);
    SProfile sProfile = getSProfileForBackend(
        tableName, ds, bType,
        "SELECT FIRST 1 * FROM " + tableName,
        tsName);

    try (Connection conn = ds.getConnection()) {
      tProfile = dStore.loadJdbcTableMetadata(
          conn,
          "SELECT FIRST 1 * FROM " + tableName,
          sProfile);
    }
  }

  private CProfile profile(String colName) {
    return tProfile.getCProfiles().stream()
        .filter(c -> c.getColName().equalsIgnoreCase(colName))
        .findAny()
        .orElseThrow();
  }

  @Test
  public void avgWithP50ReturnsMedian() throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> result = dStore.getStacked(tableName,
                                                   profile("long_field"),
                                                   GroupFunction.AVG,
                                                   PercentileFunction.P50,
                                                   GranularityFunction.AUTO,
                                                   null,
                                                   rangeBegin, rangeEnd);
    assertEquals(1, result.size());
    Map<String, Double> percentile = result.getFirst().getKeyPercentile();
    assertNotNull(percentile);
    assertEquals(5.0, percentile.get("LONG_FIELD"));
  }

  @Test
  public void avgWithP90ReturnsExpected() throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> result = dStore.getStacked(tableName,
                                                   profile("long_field"),
                                                   GroupFunction.AVG,
                                                   PercentileFunction.P90,
                                                   GranularityFunction.AUTO,
                                                   null,
                                                   rangeBegin, rangeEnd);
    assertEquals(9.0, result.getFirst().getKeyPercentile().get("LONG_FIELD"));
  }

  @Test
  public void sumWithP95ReturnsExpected() throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> result = dStore.getStacked(tableName,
                                                   profile("long_field"),
                                                   GroupFunction.SUM,
                                                   PercentileFunction.P95,
                                                   GranularityFunction.AUTO,
                                                   null,
                                                   rangeBegin, rangeEnd);
    assertEquals(10.0, result.getFirst().getKeyPercentile().get("LONG_FIELD"));
  }

  @Test
  public void countWithP50MinuteGranularityProducesPercentilePerGroup()
      throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> result = dStore.getStacked(tableName,
                                                   profile("string_field"),
                                                   GroupFunction.COUNT,
                                                   PercentileFunction.P50,
                                                   GranularityFunction.MINUTE,
                                                   null,
                                                   rangeBegin, rangeEnd);
    assertEquals(1, result.size());
    Map<String, Double> percentile = result.getFirst().getKeyPercentile();
    assertNotNull(percentile);
    assertTrue(percentile.containsKey("A"));
    assertTrue(percentile.containsKey("B"));
    // 11 minute buckets (the last one is the 1 ms tail [end, end]): 5 ones and 6 zeros per key.
    // Zero buckets are kept, nearest-rank median = sorted[5] = 0.
    assertEquals(0.0, percentile.get("A"));
    assertEquals(0.0, percentile.get("B"));
  }

  @Test
  public void countWithP90MinuteGranularityReflectsNonEmptyBuckets()
      throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> result = dStore.getStacked(tableName,
                                                   profile("string_field"),
                                                   GroupFunction.COUNT,
                                                   PercentileFunction.P90,
                                                   GranularityFunction.MINUTE,
                                                   null,
                                                   rangeBegin, rangeEnd);
    assertEquals(1, result.size());
    // sorted [0,0,0,0,0,0,1,1,1,1,1], index ceil(0.9 * 11) - 1 = 9 -> 1
    assertEquals(1.0, result.getFirst().getKeyPercentile().get("A"));
    assertEquals(1.0, result.getFirst().getKeyPercentile().get("B"));
  }

  @Test
  public void countWithP90HourGranularityFallsBack()
      throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> result = dStore.getStacked(tableName,
                                                   profile("string_field"),
                                                   GroupFunction.COUNT,
                                                   PercentileFunction.P90,
                                                   GranularityFunction.HOUR,
                                                   null,
                                                   rangeBegin, rangeEnd);
    assertEquals(1, result.size());
    assertEquals(Map.of("A", 5, "B", 5), result.getFirst().getKeyCount());
    assertTrue(result.getFirst().getKeyPercentile().isEmpty(),
               "keyPercentile must stay empty when buckets < 5");
  }

  @Test
  public void countOnEmptyRangeReturnsEmptyList()
      throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> result = dStore.getStacked(tableName,
                                                   profile("string_field"),
                                                   GroupFunction.COUNT,
                                                   PercentileFunction.P50,
                                                   GranularityFunction.MINUTE,
                                                   null,
                                                   rangeEnd + MINUTE_MS, rangeEnd + 2 * MINUTE_MS);
    assertTrue(result.isEmpty());
  }

  @Test
  public void noneDelegatesToRegularGetStacked()
      throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> percentileNone = dStore.getStacked(tableName,
                                                           profile("string_field"),
                                                           GroupFunction.COUNT,
                                                           PercentileFunction.NONE,
                                                           GranularityFunction.AUTO,
                                                           null,
                                                           rangeBegin, rangeEnd);

    List<StackedColumn> regular = dStore.getStacked(tableName,
                                                    profile("string_field"),
                                                    GroupFunction.COUNT,
                                                    null,
                                                    rangeBegin, rangeEnd);

    assertEquals(regular.size(), percentileNone.size());
    for (int i = 0; i < regular.size(); i++) {
      assertEquals(regular.get(i).getKeyCount(), percentileNone.get(i).getKeyCount());
    }
  }

  @AfterAll
  public void tearDown() throws SQLException {
    if (ds != null) {
      try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
        try {
          st.executeUpdate("DROP TABLE " + tableName);
        } catch (SQLException ignored) {
          // table may not exist
        }
      }
      ds.close();
    }
  }
}
