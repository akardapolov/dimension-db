package ru.dimension.db.core;

import java.io.File;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.LinkedHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.dimension.db.common.mode.JDBCMode;
import ru.dimension.db.metadata.DataType;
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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Table id handling on metadata load: an existing id is reused only for an empty table
 * (with statistics and cache reset), a table with stored blocks always gets a fresh id,
 * and a repeated Start without schema or type changes does not refetch metadata.
 */
public class MetadataTableIdTest implements JDBCMode {

  private static final String TABLE = "T";

  @TempDir
  File databaseDir;

  private DBaseTestConfig config;
  private H2Database h2Db;

  @AfterEach
  public void tearDown() {
    if (config != null) {
      config.getBerkleyDB().closeDatabase();
    }
  }

  private void init() throws Exception {
    h2Db = new H2Database("jdbc:h2:mem:meta_" + System.nanoTime());
    h2Db.execute("CREATE TABLE T (ID BIGINT, V INT)");
    config = new DBaseTestConfig(databaseDir, h2Db);
  }

  private SProfile profile(boolean withW) {
    SProfile sProfile = new SProfile();
    sProfile.setTableName(TABLE);
    sProfile.setTableType(TType.TIME_SERIES);
    sProfile.setIndexType(IType.LOCAL);
    sProfile.setBackendType(BType.BERKLEYDB);
    sProfile.setCompression(false);

    LinkedHashMap<String, CSType> map = new LinkedHashMap<>();
    map.put("ID", CSType.builder().isTimeStamp(true).sType(SType.RAW).cType(CType.LONG).build());
    map.put("V", CSType.builder().sType(SType.RAW).cType(CType.INT).build());
    if (withW) {
      map.put("W", CSType.builder().sType(SType.RAW).cType(CType.INT).build());
    }
    sProfile.setCsTypeMap(map);
    return sProfile;
  }

  private TProfile load(boolean withW) throws Exception {
    return config.getDStore().loadJdbcTableMetadata(config.getH2DbConnection(), "SELECT * FROM T", profile(withW));
  }

  private CommonStore store() {
    return (CommonStore) config.getDStore();
  }

  private byte tableId() {
    return store().metaModel.getMetadata().get(TABLE).getTableId();
  }

  private void storeOneRow() throws Exception {
    h2Db.execute("INSERT INTO T VALUES (1700000000000, 1)");
    try (PreparedStatement ps = config.getH2DbConnection().prepareStatement("SELECT * FROM T");
         ResultSet rs = ps.executeQuery()) {
      config.getDStore().putDataJdbc(TABLE, rs);
    }
  }

  @Test
  public void emptyTableKeepsItsIdOnRefetchAndResetsState() throws Exception {
    init();
    load(false);
    byte idBefore = tableId();
    store().statisticsService.updateSType(idBefore, 1, SType.ENUM);
    assertTrue(store().statisticsService.isStatByTableExist(idBefore), "statistics existed before the reset");

    h2Db.execute("ALTER TABLE T ADD COLUMN W INT");
    load(true);

    assertEquals(idBefore, tableId(), "empty table keeps its id");
    assertEquals(3, store().metaModel.getMetadata().get(TABLE).getCProfiles().size());
    assertFalse(store().statisticsService.isStatByTableExist(idBefore), "stale statistics are dropped");
  }

  @Test
  public void tableWithDataGetsNewIdOnRefetch() throws Exception {
    init();
    load(false);
    byte idBefore = tableId();
    storeOneRow();
    assertTrue(store().rawDAO.getLastBlockId(idBefore) > 0, "data was stored under the old id");

    h2Db.execute("ALTER TABLE T ADD COLUMN W INT");
    load(true);

    assertNotEquals(idBefore, tableId(), "table with blocks must not reuse its id");
    assertTrue(store().rawDAO.getLastBlockId(idBefore) > 0, "old blocks are kept untouched");
    assertEquals(3, store().metaModel.getMetadata().get(TABLE).getCProfiles().size());
  }

  @Test
  public void repeatedLoadWithoutChangesDoesNotRefetch() throws Exception {
    init();
    TProfile first = load(false);
    TProfile second = load(false);

    assertSame(first.getCProfiles(), second.getCProfiles(), "metadata was not refetched");
  }

  @Test
  public void legacyNumberIntEnumColumnDoesNotCauseRefetchLoop() throws Exception {
    init();
    load(false);
    storeOneRow();

    CProfile v = store().metaModel.getMetadata().get(TABLE).getCProfiles().stream()
        .filter(c -> c.getColName().equals("V")).findFirst().orElseThrow();
    v.getCsType().setDType(DataType.NUMBER);
    v.getCsType().setCType(CType.INT);
    v.getCsType().setSType(SType.ENUM);
    TProfile afterMutation = config.getDStore().getTProfile(TABLE);

    TProfile reloaded = load(false);

    assertSame(afterMutation.getCProfiles(), reloaded.getCProfiles(), "no refetch for legacy enum column with data");
    assertEquals(CType.INT, v.getCsType().getCType(), "legacy enum column keeps its type");
  }

  @Test
  public void legacyNumberIntColumnIsMigratedAndAcceptsLargeValue() throws Exception {
    init();
    load(false);
    storeOneRow();
    byte id = tableId();

    CProfile v = store().metaModel.getMetadata().get(TABLE).getCProfiles().stream()
        .filter(c -> c.getColName().equals("V")).findFirst().orElseThrow();
    v.getCsType().setDType(DataType.NUMBER);
    v.getCsType().setCType(CType.INT);

    h2Db.execute("ALTER TABLE T ALTER COLUMN V BIGINT");
    load(false);

    assertEquals(CType.DOUBLE, v.getCsType().getCType());
    assertEquals(1.0, store().rawDAO.getRawDouble(id, 1700000000000L, v.getColId())[0]);

    h2Db.execute("INSERT INTO T VALUES (1700000001000, 4108307767)");
    try (PreparedStatement ps = config.getH2DbConnection()
             .prepareStatement("SELECT * FROM T WHERE ID = 1700000001000");
         ResultSet rs = ps.executeQuery()) {
      config.getDStore().putDataJdbc(TABLE, rs);
    }

    assertEquals(4108307767.0, store().rawDAO.getRawDouble(id, 1700000001000L, v.getColId())[0]);
  }
}
