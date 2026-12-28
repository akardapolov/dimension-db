package ru.dimension.db.storage.dialect;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.model.CompareFunction;
import ru.dimension.db.model.GroupFunction;
import ru.dimension.db.model.OrderBy;
import ru.dimension.db.model.PercentileFunction;
import ru.dimension.db.model.filter.CompositeFilter;
import ru.dimension.db.model.filter.FilterCondition;
import ru.dimension.db.model.filter.LogicalOperator;
import ru.dimension.db.model.profile.CProfile;

public class OracleDialect implements DatabaseDialect {

  @Override
  public boolean limitClauseRequiresOrderBy() {
    return true;
  }

  @Override
  public String getOrderByForOffset() {
    // a scalar subquery is not allowed in ORDER BY on Oracle; the first column is always there
    return " ORDER BY 1 ";
  }

  @Override
  public String getSelectClassGantt(CProfile firstCProfile,
                                    CProfile secondCProfile) {
    String firstColName = firstCProfile.getColName().toLowerCase();
    String secondColName = secondCProfile.getColName().toLowerCase();

    return "SELECT " + firstColName + ", " + secondColName + ", " +
        " SUM(CASE WHEN " + secondColName + " IS NULL OR " + secondColName + " = '' THEN 1 ELSE 1 END) AS value ";
  }

  @Override
  public String getSelectClassStacked(GroupFunction groupFunction, CProfile cProfile) {
    String colName = cProfile.getColName();

    if (GroupFunction.COUNT.equals(groupFunction)) {
      return "SELECT '" + colName + "', COUNT(*) AS value ";
    } else if (GroupFunction.SUM.equals(groupFunction)) {
      return "SELECT '" + colName + "', SUM(" + colName + ") ";
    } else if (GroupFunction.AVG.equals(groupFunction)) {
      return "SELECT '" + colName + "', AVG(" + colName + ") ";
    } else {
      throw new RuntimeException("Not supported");
    }
  }

  @Override
  public boolean supportsNativeNumericPercentile() {
    return true;
  }

  @Override
  public String getSelectClassStackedPercentile(PercentileFunction percentileFunction,
                                                CProfile cProfile) {
    String colName = cProfile.getColName().toLowerCase();
    return "SELECT PERCENTILE_DISC(" + percentileFunction.getValue()
        + ") WITHIN GROUP (ORDER BY " + colName + ") AS value ";
  }

  @Override
  public String getWhereClass(CProfile tsCProfile,
                              CProfile cProfileFilter,
                              String[] filterData,
                              CompareFunction compareFunction) {
    DataType dataType = tsCProfile.getCsType().getDType();

    if (DataType.DATE.equals(dataType) ||
        DataType.DATETIME.equals(dataType) ||
        DataType.TIMESTAMP.equals(dataType) ||
        DataType.TIMESTAMPTZ.equals(dataType) ||
        DataType.DATETIME2.equals(dataType) ||
        DataType.SMALLDATETIME.equals(dataType)) {
      return "WHERE " + tsCProfile.getColName().toLowerCase()
          + " BETWEEN ? AND ? " + getFilterAndString(cProfileFilter, filterData, compareFunction);
    } else {
      throw new RuntimeException("Not supported datatype for time-series column: " + tsCProfile.getColName());
    }
  }

  @Override
  public String getOrderByClass(CProfile tsCProfile) {
    return " ORDER BY " + tsCProfile.getColName();
  }

  @Override
  public String getOrderByClass(CProfile cProfile, OrderBy orderBy) {
    return " ORDER BY " + cProfile.getColName() + " " + orderBy.name();
  }

  @Override
  public String getLimitClass(Integer fetchSize) {
    if (fetchSize != null) {
      return " FETCH NEXT " + fetchSize + " ROWS ONLY ";
    }
    return "";
  }

  @Override
  public String getOffsetClass(int offset) {
    return " OFFSET " + offset + " ROWS ";
  }

  @Override
  public void setDateTime(CProfile tsCProfile,
                          PreparedStatement ps,
                          int parameterIndex,
                          long unixTimestamp) throws SQLException {
    DataType dataType = tsCProfile.getCsType().getDType();

    if (DataType.DATE.equals(dataType) || DataType.DATETIME.equals(dataType)) {
      ps.setTimestamp(parameterIndex, new Timestamp(unixTimestamp));
    } else if (DataType.TIMESTAMP.equals(dataType)
        || DataType.TIMESTAMPTZ.equals(dataType)) {
      ps.setTimestamp(parameterIndex, new Timestamp(unixTimestamp));
    } else if (DataType.DATETIME2.equals(dataType) || DataType.SMALLDATETIME.equals(dataType)) {
      ps.setTimestamp(parameterIndex, new Timestamp(unixTimestamp));
    } else {
      throw new RuntimeException("Not supported datatype for time-series column: " + tsCProfile.getColName());
    }
  }

  @Override
  public String getWhereClassWithCompositeFilter(CProfile tsCProfile, CompositeFilter compositeFilter) {
    StringBuilder whereClause = new StringBuilder();
    whereClause.append("WHERE ")
        .append(tsCProfile.getColName().toLowerCase())
        .append(" BETWEEN ? AND ?");

    if (compositeFilter != null && !compositeFilter.getConditions().isEmpty()) {
      whereClause.append(" AND (");

      List<String> conditions = new ArrayList<>();
      for (FilterCondition condition : compositeFilter.getConditions()) {
        String conditionStr = buildCondition(condition);
        if (!conditionStr.isEmpty()) {
          conditions.add(conditionStr);
        }
      }

      if (!conditions.isEmpty()) {
        String joinOperator = compositeFilter.getOperator() == LogicalOperator.AND ? " AND " : " OR ";
        whereClause.append(String.join(joinOperator, conditions))
            .append(")");
      }
    }

    return whereClause.toString();
  }

  @Override
  public String getWhereClassWithCompositeFilterNoTimestamp(CompositeFilter compositeFilter) {
    if (compositeFilter == null || compositeFilter.getConditions().isEmpty()) {
      return "";
    }

    StringBuilder whereClause = new StringBuilder();
    whereClause.append("WHERE (");

    List<String> conditions = new ArrayList<>();
    for (FilterCondition condition : compositeFilter.getConditions()) {
      String conditionStr = buildCondition(condition);
      if (!conditionStr.isEmpty()) {
        conditions.add(conditionStr);
      }
    }

    if (conditions.isEmpty()) {
      return "";
    }

    String joinOperator = compositeFilter.getOperator() == LogicalOperator.AND ? " AND " : " OR ";
    whereClause.append(String.join(joinOperator, conditions))
        .append(")");

    return whereClause.toString();
  }

  private String buildCondition(FilterCondition condition) {
    CProfile filterProfile = condition.getCProfile();
    CompareFunction compareFunction = condition.getCompareFunction();
    String[] filterData = condition.getFilterData();

    if (filterData == null || filterData.length == 0) {
      return "";
    }

    String columnName = filterProfile.getColName().toLowerCase();
    StringBuilder conditionBuilder = new StringBuilder();
    boolean isNumeric = isNumericType(filterProfile);

    for (String value : filterData) {
      if (!conditionBuilder.isEmpty()) {
        conditionBuilder.append(" OR ");
      }
      if (value == null || value.trim().isEmpty()) {
        if (isNumeric) {
          conditionBuilder.append(columnName).append(" IS NULL");
        } else {
          conditionBuilder.append("(").append(columnName).append(" IS NULL OR ")
              .append(columnName).append(" = '')");
        }
      } else {
        String escapedValue = value.trim().replace("'", "''");
        if (compareFunction == CompareFunction.CONTAIN) {
          conditionBuilder.append("LOWER(").append(columnName).append(") LIKE '%")
              .append(escapedValue.toLowerCase()).append("%'");
        } else {
          conditionBuilder.append(columnName).append(" = '").append(escapedValue).append("'");
        }
      }
    }

    return conditionBuilder.isEmpty() ? "" : "(" + conditionBuilder + ")";
  }

  private String getFilterAndString(CProfile cProfileFilter, String[] filterData, CompareFunction compareFunction) {
    if (cProfileFilter == null || filterData == null) {
      return "";
    }

    String columnName = cProfileFilter.getColName();
    StringBuilder filterClause = new StringBuilder();
    boolean isNumeric = isNumericType(cProfileFilter);

    for (String filterValue : filterData) {
      String condition;
      if (filterValue == null || filterValue.trim().isEmpty()) {
        if (isNumeric) {
          condition = columnName + " IS NULL";
        } else {
          condition = columnName + " IS NULL OR " + columnName + " = ''";
        }
      } else {
        String formattedValue = filterValue.trim();
        if (CompareFunction.CONTAIN.equals(compareFunction)) {
          formattedValue = "%" + formattedValue.toLowerCase() + "%";
          condition = "LOWER(" + columnName + ") LIKE '" + formattedValue.replace("'", "''") + "'";
        } else {
          condition = columnName + " = '" + formattedValue.replace("'", "''") + "'";
        }
      }
      if (!filterClause.isEmpty()) {
        filterClause.append(" OR ");
      }
      filterClause.append(condition);
    }

    return filterClause.isEmpty() ? "" : " AND (" + filterClause + ")";
  }
}
