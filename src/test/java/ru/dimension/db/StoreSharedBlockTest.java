package ru.dimension.db;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import ru.dimension.db.common.mode.JDBCMode;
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
import ru.dimension.db.service.store.UStore;
import ru.dimension.db.storage.Converter;
import ru.dimension.db.common.FakeDimensionDao;
import ru.dimension.db.source.H2Database;

/**
 * Two batches that start with the same timestamp share one block. The second batch is
 * appended to the existing block (RAW, ENUM and HISTOGRAM alike) and keeps the storage
 * types of that block, so every column ends up with all rows of both batches.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class StoreSharedBlockTest implements JDBCMode {

  private static final String TABLE = "shared_block_table";
  private static final long SHARED_TS = 1_700_000_000_000L;

  @TempDir
  static File databaseDir;

  private DBaseTestConfig config;

  @AfterAll
  public void closeDb() {
    if (config != null) {
      config.getBerkleyDB().closeDatabase();
    }
  }

  private TProfile setup() throws Exception {
    H2Database h2Db = new H2Database("jdbc:h2:mem:shared_block");
    config = new DBaseTestConfig(databaseDir, h2Db);
    h2Db.execute("CREATE TABLE SB (id BIGINT, grp INT, h INT, e INT, s VARCHAR(64))");
    // batch 1: 100 rows with the same timestamp; H has two long runs -> HISTOGRAM,
    // E alternates -> ENUM, S is a string -> RAW
    for (int i = 0; i < 100; i++) {
      h2Db.execute("INSERT INTO SB VALUES (" + SHARED_TS + ", 1, " + (i < 50 ? 1 : 2) + ", " + (i % 3) + ", 'a" + i + "')");
    }
    // batch 2: same first timestamp, different group, 20 rows per timestamp
    for (int t = 0; t < 5; t++) {
      for (int i = 0; i < 20; i++) {
        h2Db.execute("INSERT INTO SB VALUES (" + (SHARED_TS + t) + ", 2, " + (i < 10 ? 1 : 2) + ", " + (i % 3) + ", 'b" + t + "_" + i + "')");
      }
    }

    SProfile sProfile = getSProfileJdbc(TABLE, TType.TIME_SERIES, IType.LOCAL, AType.ON_LOAD, BType.BERKLEYDB, false);
    sProfile.getCsTypeMap().put("ID", CSType.builder().isTimeStamp(true).sType(SType.RAW).cType(CType.LONG).build());
    sProfile.getCsTypeMap().put("GRP", CSType.builder().sType(SType.RAW).cType(CType.INT).build());
    sProfile.getCsTypeMap().put("H", CSType.builder().sType(SType.RAW).cType(CType.INT).build());
    sProfile.getCsTypeMap().put("E", CSType.builder().sType(SType.RAW).cType(CType.INT).build());
    sProfile.getCsTypeMap().put("S", CSType.builder().sType(SType.RAW).cType(CType.STRING).build());

    return config.getDStore().loadJdbcTableMetadata(config.getH2DbConnection(), "SELECT * FROM SB", sProfile);
  }

  @Test
  public void secondBatchIsAppendedToTheSharedBlock() throws Exception {
    TProfile tProfile = setup();

    putDataJdbc(config.getDStore(), tProfile, config.getH2DbConnection(),
                "SELECT * FROM SB WHERE grp = 1 ORDER BY id");
    long tail;
    try (PreparedStatement ps = config.getH2DbConnection().prepareStatement("SELECT * FROM SB WHERE grp = 2 ORDER BY id");
         ResultSet rs = ps.executeQuery()) {
      tail = config.getDStore().putDataJdbc(TABLE, rs);
    }
    assertEquals(SHARED_TS + 4, tail, "tail is the greatest timestamp of the batch");

    List<List<Object>> raw = config.getDStore().getRawDataAll(TABLE, Long.MIN_VALUE, Long.MAX_VALUE);
    assertEquals(200, raw.size());

    CProfile sColumn = tProfile.getCProfiles().stream().filter(p -> p.getColName().equals("S")).findFirst().orElseThrow();
    int sIdx = tProfile.getCProfiles().indexOf(sColumn);
    List<String> strings = new ArrayList<>();
    raw.forEach(row -> strings.add(String.valueOf(row.get(sIdx))));
    assertTrue(strings.contains("a0") && strings.contains("a99"), "first batch rows kept");
    assertTrue(strings.contains("b4_19"), "second batch rows appended");
    assertEquals(200, strings.stream().distinct().count());

    // compressed columns survive the merge as well
    CProfile hColumn = tProfile.getCProfiles().stream().filter(p -> p.getColName().equals("H")).findFirst().orElseThrow();
    List<Integer> h = new ArrayList<>();
    raw.forEach(row -> h.add(Integer.parseInt(String.valueOf(row.get(tProfile.getCProfiles().indexOf(hColumn))))));
    assertEquals(100, h.stream().filter(v -> v == 1).count());
    assertEquals(100, h.stream().filter(v -> v == 2).count());
  }

  @Test
  public void uStoreCanBeReStoredInTheStorageTypeOfTheExistingBlock() {
    FakeDimensionDao dao = new FakeDimensionDao();
    UStore uStore = new UStore(new Converter(dao));
    CProfile h = CProfile.builder().colId(1).colIdSql(1).colName("H").colDbTypeName("INT")
        .csType(CSType.builder().sType(SType.RAW).cType(CType.INT).dType(ru.dimension.db.metadata.DataType.INT).build()).build();
    uStore.addColumn(h, SType.HISTOGRAM);
    for (int i = 0; i < 10; i++) {
      uStore.add(h, i, i < 5 ? 1 : 2);
    }
    uStore.forceStorageType(h, SType.RAW);
    assertEquals(SType.RAW, uStore.getStorageTypeMap().get(1));
    assertEquals(10, uStore.getRawDataMap().get(1).size());

    uStore.forceStorageType(h, SType.ENUM);
    assertEquals(SType.ENUM, uStore.getStorageTypeMap().get(1));
    assertEquals(10, uStore.getEnumDataMap().get(1).size());

    CProfile text = CProfile.builder().colId(2).colIdSql(2).colName("S").colDbTypeName("VARCHAR")
        .csType(CSType.builder().sType(SType.RAW).cType(CType.STRING).dType(ru.dimension.db.metadata.DataType.VARCHAR).build()).build();
    uStore.addColumn(text, SType.RAW);
    assertThrows(IllegalStateException.class, () -> uStore.forceStorageType(text, SType.ENUM));
  }
}
