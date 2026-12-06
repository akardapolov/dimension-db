package ru.dimension.db;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import ru.dimension.db.common.AbstractDirectTest;
import ru.dimension.db.exception.BeginEndWrongOrderException;
import ru.dimension.db.exception.SqlColMetadataException;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.model.CompareFunction;
import ru.dimension.db.model.GroupFunction;
import ru.dimension.db.model.OrderBy;
import ru.dimension.db.model.filter.CompositeFilter;
import ru.dimension.db.model.filter.FilterCondition;
import ru.dimension.db.model.filter.LogicalOperator;
import ru.dimension.db.model.output.GanttColumnCount;
import ru.dimension.db.model.output.GanttColumnSum;
import ru.dimension.db.model.output.StackedColumn;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.SProfile;
import ru.dimension.db.model.profile.cstype.CSType;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.model.profile.cstype.SType;
import ru.dimension.db.model.profile.table.AType;
import ru.dimension.db.model.profile.table.BType;
import ru.dimension.db.model.profile.table.IType;
import ru.dimension.db.model.profile.table.TType;

public class DBase15MapTypedTest extends AbstractDirectTest {

  private static final String COLUMN_MESSAGE = "MESSAGE";
  private static final String COLUMN_CPU_MAP = "CPU_MAP";
  private static final String COLUMN_MEM_MAP = "MEM_MAP";
  private static final String COLUMN_LONG = "LONG_COL";

  private Map<String, Double> cpuMap1;
  private Map<String, Double> cpuMap2;
  private Map<String, Double> cpuMap3;
  private Map<String, Long> memMap1;
  private Map<String, Long> memMap2;
  private Map<String, Long> memMap3;

  @BeforeAll
  public void init() throws Exception {
    cpuMap1 = new LinkedHashMap<>();
    cpuMap1.put("chrome.exe", 12.5d);
    cpuMap1.put("firefox", 30.25d);
    cpuMap1.put("Система", 1.5d);

    cpuMap2 = new LinkedHashMap<>();
    cpuMap2.put("chrome.exe", 7.5d);
    cpuMap2.put("firefox", 9.75d);

    cpuMap3 = new LinkedHashMap<>();
    cpuMap3.put("System Idle Process", 5.0d);

    memMap1 = new LinkedHashMap<>();
    memMap1.put("chrome.exe", 3_000_000_000L);
    memMap1.put("firefox", 1_500_000_000L);

    memMap2 = new LinkedHashMap<>();
    memMap2.put("chrome.exe", 3_500_000_000L);

    memMap3 = new LinkedHashMap<>();
    memMap3.put("System Idle Process", 100L);

    SProfile sProfile = new SProfile();
    sProfile.setTableName(tableName);
    sProfile.setTableType(TType.TIME_SERIES);
    sProfile.setIndexType(IType.LOCAL);
    sProfile.setAnalyzeType(AType.ON_LOAD);
    sProfile.setBackendType(BType.BERKLEYDB);
    sProfile.setCompression(true);

    Map<String, CSType> csTypeMap = new LinkedHashMap<>();
    csTypeMap.put("ID", CSType.builder().isTimeStamp(true).sType(SType.RAW).cType(CType.LONG).dType(DataType.LONG).build());
    csTypeMap.put(COLUMN_MESSAGE, CSType.builder().isTimeStamp(false).sType(SType.RAW).cType(CType.STRING).dType(DataType.VARCHAR).build());
    csTypeMap.put(COLUMN_CPU_MAP, CSType.builder().isTimeStamp(false).sType(SType.RAW).cType(CType.STRING).dType(DataType.MAP).build());
    csTypeMap.put(COLUMN_MEM_MAP, CSType.builder().isTimeStamp(false).sType(SType.RAW).cType(CType.STRING).dType(DataType.MAP).build());
    csTypeMap.put(COLUMN_LONG, CSType.builder().isTimeStamp(false).sType(SType.RAW).cType(CType.LONG).dType(DataType.LONG).build());

    sProfile.setCsTypeMap(csTypeMap);

    cProfiles = dStore.loadDirectTableMetadata(sProfile).getCProfiles();

    List<Object> timestamps = new ArrayList<>();
    timestamps.add(0L);
    timestamps.add(1L);
    timestamps.add(2L);

    List<Object> messages = new ArrayList<>();
    messages.add(testMessage1);
    messages.add(testMessage2);
    messages.add(testMessage3);

    List<Object> cpuMaps = new ArrayList<>();
    cpuMaps.add(cpuMap1);
    cpuMaps.add(cpuMap2);
    cpuMaps.add(cpuMap3);

    List<Object> memMaps = new ArrayList<>();
    memMaps.add(memMap1);
    memMaps.add(memMap2);
    memMaps.add(memMap3);

    List<Object> longValues = new ArrayList<>();
    longValues.add(testLongValue1);
    longValues.add(testLongValue2);
    longValues.add(testLongValue3);

    List<List<Object>> data = new ArrayList<>();
    data.add(timestamps);
    data.add(messages);
    data.add(cpuMaps);
    data.add(memMaps);
    data.add(longValues);

    try {
      dStore.putDataDirect(tableName, data);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void rawRoundTripTest() {
    List<List<Object>> raw = dStore.getRawDataAll(tableName, Integer.MIN_VALUE, Integer.MAX_VALUE);

    assertEquals(3, raw.size());
    assertEquals(String.valueOf(cpuMap1), raw.get(0).get(columnId(COLUMN_CPU_MAP)));
    assertEquals(String.valueOf(memMap1), raw.get(0).get(columnId(COLUMN_MEM_MAP)));
    assertEquals(String.valueOf(cpuMap2), raw.get(1).get(columnId(COLUMN_CPU_MAP)));
    assertEquals(String.valueOf(memMap2), raw.get(1).get(columnId(COLUMN_MEM_MAP)));
    assertEquals(String.valueOf(cpuMap3), raw.get(2).get(columnId(COLUMN_CPU_MAP)));
    assertEquals(String.valueOf(memMap3), raw.get(2).get(columnId(COLUMN_MEM_MAP)));
  }

  @Test
  public void stackedCountTest() throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> stacked = dStore.getStacked(tableName, profile(COLUMN_CPU_MAP), GroupFunction.COUNT,
                                                    null, Integer.MIN_VALUE, Integer.MAX_VALUE);

    Map<String, Integer> counts = stacked.stream()
        .flatMap(sc -> sc.getKeyCount().entrySet().stream())
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, Integer::sum));

    assertEquals(21, counts.get("chrome.exe"));
    assertEquals(40, counts.get("firefox"));
    assertEquals(2, counts.get("Система"));
    assertEquals(5, counts.get("System Idle Process"));
  }

  @Test
  public void stackedSumTest() throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> stacked = dStore.getStacked(tableName, profile(COLUMN_CPU_MAP), GroupFunction.SUM,
                                                    null, Integer.MIN_VALUE, Integer.MAX_VALUE);

    Map<String, Double> sums = stacked.stream()
        .flatMap(sc -> sc.getKeySum().entrySet().stream())
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, Double::sum));

    assertEquals(20.0d, sums.get("chrome.exe"), 0.001);
    assertEquals(40.0d, sums.get("firefox"), 0.001);
    assertEquals(1.5d, sums.get("Система"), 0.001);
    assertEquals(5.0d, sums.get("System Idle Process"), 0.001);
  }

  @Test
  public void stackedAvgTest() throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> stacked = dStore.getStacked(tableName, profile(COLUMN_CPU_MAP), GroupFunction.AVG,
                                                    null, Integer.MIN_VALUE, Integer.MAX_VALUE);

    assertEquals(1, stacked.size());

    Map<String, Double> averages = stacked.getFirst().getKeyAvg();

    assertEquals(10.0d, averages.get("chrome.exe"), 0.001);
    assertEquals(20.0d, averages.get("firefox"), 0.001);
    assertEquals(1.5d, averages.get("Система"), 0.001);
    assertEquals(5.0d, averages.get("System Idle Process"), 0.001);
  }

  @Test
  public void distinctKeysTest() throws BeginEndWrongOrderException {
    CProfile cpuProfile = profile(COLUMN_CPU_MAP);

    List<String> distinct = dStore.getDistinct(tableName, cpuProfile, OrderBy.ASC, null, 100,
                                               Integer.MIN_VALUE, Integer.MAX_VALUE);

    assertEquals(4, distinct.size());
    assertTrue(distinct.contains("chrome.exe"));
    assertTrue(distinct.contains("firefox"));
    assertTrue(distinct.contains("Система"));
    assertTrue(distinct.contains("System Idle Process"));
  }

  @Test
  public void stackedCountWithMapFilterTest() throws BeginEndWrongOrderException, SqlColMetadataException {
    CProfile cpuProfile = profile(COLUMN_CPU_MAP);
    CProfile messageProfile = profile(COLUMN_MESSAGE);

    FilterCondition condition = new FilterCondition(cpuProfile, new String[]{"chrome.exe"}, CompareFunction.EQUAL);
    CompositeFilter filter = new CompositeFilter(List.of(condition), LogicalOperator.AND);

    List<StackedColumn> stacked = dStore.getStacked(tableName, messageProfile, GroupFunction.COUNT, filter,
                                                    Integer.MIN_VALUE, Integer.MAX_VALUE);

    Map<String, Integer> counts = stacked.stream()
        .flatMap(sc -> sc.getKeyCount().entrySet().stream())
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, Integer::sum));

    assertEquals(1, counts.get(testMessage1));
    assertEquals(1, counts.get(testMessage2));
    assertFalse(counts.containsKey(testMessage3));
  }

  @Test
  public void stackedSumWithMapKeyFilterTest() throws BeginEndWrongOrderException, SqlColMetadataException {
    CProfile cpuProfile = profile(COLUMN_CPU_MAP);

    FilterCondition condition = new FilterCondition(cpuProfile, new String[]{"firefox"}, CompareFunction.EQUAL);
    CompositeFilter filter = new CompositeFilter(List.of(condition), LogicalOperator.AND);

    List<StackedColumn> stacked = dStore.getStacked(tableName, cpuProfile, GroupFunction.SUM, filter,
                                                    Integer.MIN_VALUE, Integer.MAX_VALUE);

    Map<String, Double> sums = stacked.stream()
        .flatMap(sc -> sc.getKeySum().entrySet().stream())
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, Double::sum));

    assertEquals(1, sums.size());
    assertEquals(40.0d, sums.get("firefox"), 0.001);
  }

  @Test
  public void ganttCountWithLargeValuesTest() throws Exception {
    CProfile memProfile = profile(COLUMN_MEM_MAP);
    CProfile messageProfile = profile(COLUMN_MESSAGE);

    List<GanttColumnCount> gantt = dStore.getGanttCount(tableName, memProfile, messageProfile, null,
                                                        Integer.MIN_VALUE, Integer.MAX_VALUE);

    GanttColumnCount chrome = gantt.stream()
        .filter(column -> "chrome.exe".equals(column.getKey()))
        .findFirst()
        .orElseThrow();

    assertEquals(2, chrome.getGantt().size());
    assertTrue(chrome.getGantt().containsKey(testMessage1));
    assertTrue(chrome.getGantt().containsKey(testMessage2));
  }

  @Test
  public void ganttSumWithMapKeyTest() throws Exception {
    CProfile cpuProfile = profile(COLUMN_CPU_MAP);
    CProfile longProfile = profile(COLUMN_LONG);

    List<GanttColumnSum> ganttSum = dStore.getGanttSum(tableName, cpuProfile, longProfile, null,
                                                       Integer.MIN_VALUE, Integer.MAX_VALUE);

    Map<String, Double> sums = ganttSum.stream()
        .collect(Collectors.toMap(GanttColumnSum::getKey, GanttColumnSum::getValue, Double::sum));

    assertNotNull(sums.get("chrome.exe"));
    assertEquals(2750.0d, sums.get("chrome.exe"), 0.001);
    assertEquals(4975.0d, sums.get("firefox"), 0.001);
    assertEquals(150.0d, sums.get("Система"), 0.001);
    assertEquals(1500.0d, sums.get("System Idle Process"), 0.001);
  }

  @Test
  public void memMapStackedSumTest() throws BeginEndWrongOrderException, SqlColMetadataException {
    List<StackedColumn> stacked = dStore.getStacked(tableName, profile(COLUMN_MEM_MAP), GroupFunction.SUM,
                                                    null, Integer.MIN_VALUE, Integer.MAX_VALUE);

    Map<String, Double> sums = stacked.stream()
        .flatMap(sc -> sc.getKeySum().entrySet().stream())
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, Double::sum));

    assertEquals(6_500_000_000.0d, sums.get("chrome.exe"), 0.001);
    assertEquals(1_500_000_000.0d, sums.get("firefox"), 0.001);
    assertEquals(100.0d, sums.get("System Idle Process"), 0.001);
  }

  private int columnId(String columnName) {
    return profile(columnName).getColId();
  }

  private CProfile profile(String columnName) {
    return cProfiles.stream()
        .filter(profile -> profile.getColName().equals(columnName))
        .findFirst()
        .orElseThrow();
  }
}
