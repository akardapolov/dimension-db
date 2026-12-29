package ru.dimension.db;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import ru.dimension.db.common.AbstractDirectTest;
import ru.dimension.db.exception.BeginEndWrongOrderException;
import ru.dimension.db.exception.SqlColMetadataException;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.model.OrderBy;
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
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * BDB test that verifies distinct for a DOUBLE column keeps full precision (no rounding to one
 * decimal) and does not use scientific notation. Guards against a lossy {@code %.1f} formatter,
 * which would turn {@code 100.51} into {@code 100.5}.
 */
public class DBase13LongDoubleDistinctTest extends AbstractDirectTest {

  private TProfile tProfile;
  private CProfile cProfileDouble;
  private long begin;
  private long end;

  @BeforeAll
  public void init() {
    SProfile sProfile = new SProfile();
    sProfile.setTableName(tableName);
    sProfile.setTableType(TType.TIME_SERIES);
    sProfile.setIndexType(IType.GLOBAL);
    sProfile.setAnalyzeType(AType.ON_LOAD);
    sProfile.setBackendType(BType.BERKLEYDB);
    sProfile.setCompression(true);

    Map<String, CSType> csTypeMap = new java.util.LinkedHashMap<>();
    csTypeMap.put("ID", CSType.builder().isTimeStamp(true).sType(SType.RAW).cType(CType.LONG).dType(DataType.LONG).build());
    csTypeMap.put("DOUBLE_FIELD", CSType.builder().isTimeStamp(false).sType(SType.RAW).cType(CType.DOUBLE).dType(DataType.DOUBLE).build());

    sProfile.setCsTypeMap(csTypeMap);

    try {
      tProfile = dStore.loadDirectTableMetadata(sProfile);
      cProfileDouble = tProfile.getCProfiles().stream()
          .filter(c -> c.getColName().equalsIgnoreCase("DOUBLE_FIELD"))
          .findAny().orElseThrow();

      // Build row-by-row: data[colId] is the list of values across rows.
      // Use realistic millisecond timestamps and a finite begin/end range.
      AtomicLong id = new AtomicLong(0);
      long base = System.currentTimeMillis();
      double[] values = {3.14, 100.51, 0.1, 1000.0, 1.7073877482E10};
      List<List<Object>> data = new ArrayList<>();
      data.add(0, new ArrayList<>()); // ID (timestamp) column
      data.add(1, new ArrayList<>()); // DOUBLE_FIELD column
      for (double v : values) {
        data.get(0).add(base + id.getAndIncrement());
        data.get(1).add(v);
      }
      dStore.putDataDirect(tableName, data);
      this.begin = base;
      this.end = base + values.length;
    } catch (SqlColMetadataException | ru.dimension.db.exception.EnumByteExceedException | ru.dimension.db.exception.TableNameEmptyException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void distinctKeepsFullPrecisionAndNoScientificNotation() throws BeginEndWrongOrderException {
    List<String> actual = dStore.getDistinct(
        tProfile.getTableName(), cProfileDouble, OrderBy.ASC, null, 100, begin, end);

    // Full precision preserved (100.51 must NOT be rounded to 100.5), and scientific notation expanded.
    assertEquals(List.of(
        "0.1",
        "3.14",
        "100.51",
        "1000.0",
        "17073877482.0"), actual);
  }
}
