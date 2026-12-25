package ru.dimension.db;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.File;
import java.io.IOException;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import lombok.extern.log4j.Log4j2;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import ru.dimension.db.common.mode.JDBCMode;
import ru.dimension.db.exception.BeginEndWrongOrderException;
import ru.dimension.db.exception.SqlColMetadataException;
import ru.dimension.db.exception.TableNameEmptyException;
import ru.dimension.db.model.DBaseTestConfig;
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
import ru.dimension.db.source.H2Database;

/**
 * When an ENUM column overflows to RAW inside UStore, the block metadata must be
 * written as RAW. The JDBC put path never refreshes the storage type map, so with
 * the stale map the block header says ENUM while the data is stored RAW — reading
 * then fails (no EColumn) instead of returning values.
 *
 * All 300 rows go in a SINGLE put so the block really overflows.
 */
@Log4j2
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class StoreServiceImplBug4Test implements JDBCMode {

  private static final String TABLE = "bug4_overflow_table";
  private static final int ROWS = 300; // > 256 distinct ENUM codes

  @TempDir
  static File databaseDir;

  private DBaseTestConfig config;
  private H2Database h2Db;
  private TProfile tProfile;

  @AfterAll
  public void closeDb() {
    config.getBerkleyDB().closeDatabase();
  }

  private void setup() throws SQLException, TableNameEmptyException, IOException {
    h2Db = new H2Database("jdbc:h2:mem:bug4_overflow");
    config = new DBaseTestConfig(databaseDir, h2Db);

    h2Db.execute("""
        CREATE TABLE BUG4 (
            id INT,
            s   VARCHAR(64)
        )
        """);
    for (int i = 0; i < ROWS; i++) {
      h2Db.execute("INSERT INTO BUG4 (id, s) VALUES (" + (i + 1) + ", 'v" + i + "')");
    }

    SProfile sProfile = getSProfileJdbc(TABLE, TType.TIME_SERIES, IType.GLOBAL,
        AType.ON_LOAD, BType.BERKLEYDB, false);
    sProfile.getCsTypeMap().put("ID", CSType.builder()
        .isTimeStamp(true).sType(SType.RAW).cType(CType.LONG).build());
    // Column explicitly starts as ENUM and overflows to RAW inside UStore
    sProfile.getCsTypeMap().put("S", CSType.builder()
        .sType(SType.ENUM).cType(CType.STRING).build());

    tProfile = config.getDStore().loadJdbcTableMetadata(config.getH2DbConnection(),
        "SELECT * FROM BUG4", sProfile);
  }

  @Test
  public void enumOverflowWritesRawMetadata() throws Exception {
    setup();

    // Single put: one block with 300 distinct values -> real ENUM overflow
    putDataJdbc(config.getDStore(), tProfile, config.getH2DbConnection(), "SELECT * FROM BUG4");

    // Reading the column back must work: the block is stored and classified as RAW.
    // With the stale ENUM header the reader looks for an EColumn and fails.
    List<List<Object>> raw = config.getDStore().getRawDataAll(TABLE, Long.MIN_VALUE, Long.MAX_VALUE);
    assertEquals(ROWS, raw.size());
    assertEquals("v0", String.valueOf(raw.get(0).get(1)));
    assertEquals("v" + (ROWS - 1), String.valueOf(raw.get(raw.size() - 1).get(1)));

    CProfile sColumn = tProfile.getCProfiles().stream()
        .filter(p -> p.getColName().equals("S")).findFirst().orElseThrow();
    log.info("Bug4 verified for colId {}", sColumn.getColId());
  }
}
