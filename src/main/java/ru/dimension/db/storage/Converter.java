package ru.dimension.db.storage;

import static ru.dimension.db.metadata.DataType.INT64;
import static ru.dimension.db.util.MapArrayUtil.arrayToString;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Wrapper;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import lombok.extern.log4j.Log4j2;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.service.mapping.Mapper;
import ru.dimension.db.storage.helper.ClickHouseHelper;
import ru.dimension.db.util.DateHelper;

@Log4j2
public class Converter {

  private final DimensionDAO dimensionDAO;

  public Converter(DimensionDAO dimensionDAO) {
    this.dimensionDAO = dimensionDAO;
  }

  public int convertRawToInt(Object obj,
                             CProfile cProfile) {
    if (obj == null) {
      return Mapper.INT_NULL;
    }

    return switch (dictFor(cProfile.getCsType().getDType())) {
      case STRING -> encodeString(obj, cProfile);
      case DOUBLE -> encodeDouble(obj, cProfile);
      case LONG -> encodeLong(obj, cProfile);
      case NONE -> encodeInt(obj, cProfile);
    };
  }

  private int encodeString(Object obj, CProfile cProfile) {
    if (obj instanceof Inet4Address inet4Address) {
      return dimensionDAO.getOrLoad(inet4Address.getHostAddress());
    }
    if (obj instanceof Inet6Address inet6Address) {
      return dimensionDAO.getOrLoad(inet6Address.getHostAddress());
    }
    if (obj instanceof byte[] bytes) {
      return dimensionDAO.getOrLoad(new String(bytes, StandardCharsets.UTF_8));
    }
    if (obj instanceof Clob clob) {
      try {
        return dimensionDAO.getOrLoad(clob.getSubString(1, (int) clob.length()));
      } catch (SQLException e) {
        log.warn("Failed to read Clob in convertRawToInt: {}", e.getMessage());
        return dimensionDAO.getOrLoad(String.valueOf(obj));
      }
    }
    if (obj instanceof Blob blob) {
      try {
        return dimensionDAO.getOrLoad(new String(blob.getBytes(1, (int) blob.length()), StandardCharsets.UTF_8));
      } catch (SQLException e) {
        log.warn("Failed to read Blob (Text) in convertRawToInt: {}", e.getMessage());
        return dimensionDAO.getOrLoad(String.valueOf(obj));
      }
    }
    if (obj.getClass().isArray()) {
      return dimensionDAO.getOrLoad(arrayToString(obj));
    }
    if (obj instanceof java.sql.Array sqlArray) {
      try {
        return dimensionDAO.getOrLoad(arrayToString(sqlArray.getArray()));
      } catch (SQLException e) {
        throw new RuntimeException("Failed to read java.sql.Array for column " + cProfile.getColName(), e);
      }
    }
    if (obj instanceof Collection<?> collection) {
      return dimensionDAO.getOrLoad(arrayToString(collection.toArray()));
    }
    return dimensionDAO.getOrLoad(String.valueOf(obj));
  }

  private int encodeLong(Object obj, CProfile cProfile) {
    if (ClickHouseHelper.checkUnsigned(obj.getClass().getName())) {
      return dimensionDAO.getOrLoad(ClickHouseHelper.invokeMethod(obj, "longValue", Long.class));
    }
    if (obj instanceof java.math.BigInteger bigInteger) {
      return dimensionDAO.getOrLoad(bigInteger.longValue());
    }
    if (obj instanceof Number number) {
      return dimensionDAO.getOrLoad(number.longValue());
    }
    // date/time values are stored as epoch millis in the long dictionary
    return dimensionDAO.getOrLoad(getKeyValue(obj, cProfile));
  }

  private int encodeDouble(Object obj, CProfile cProfile) {
    if (obj instanceof Number number) {
      return dimensionDAO.getOrLoad(number.doubleValue());
    }
    try {
      return dimensionDAO.getOrLoad(Double.parseDouble(String.valueOf(obj)));
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          "Cannot encode " + obj.getClass().getName() + " as numeric column " + cProfile.getColName(), e);
    }
  }

  private int encodeInt(Object obj, CProfile cProfile) {
    if (obj instanceof Boolean bool) {
      return bool ? 1 : 0;
    }
    if (obj instanceof java.util.Date date) {
      // TIME/TIMETZ are stored as millis-since-midnight (value itself)
      return Math.toIntExact(date.getTime());
    }
    if (obj instanceof Number number) {
      return number.intValue();
    }
    if (ClickHouseHelper.checkUnsigned(obj.getClass().getName())) {
      return ClickHouseHelper.invokeMethod(obj, "intValue", Integer.class);
    }
    throw new IllegalArgumentException(
        "Cannot encode " + obj.getClass().getName() + " as integer column " + cProfile.getColName());
  }
  /**
   * One value rule per DType. The dictionary (string/double/long) is determined
   * solely by DType; decode never "searches" foreign dictionaries.
   */
  public enum Dict { NONE, STRING, DOUBLE, LONG }

  public Dict dictFor(DataType dType) {
    return switch (dType) {
      // Values kept as strings in the string dictionary
      case ENUM8, ENUM16, ENUM, FIXEDSTRING, CHAR, SYSNAME, NCLOB, NCHAR, BPCHAR, CLOB, NAME,
           TEXT, NTEXT, VARCHAR, NVARCHAR2, VARCHAR2, NVARCHAR, NULLABLE, SET, STRING,
           UNIQUEIDENTIFIER, IPV4, IPV6, BYTEA, JSONB, POINT, BINARY, RAW, VARBINARY, INTERVAL,
           UUID, ARRAY, MAP -> Dict.STRING;
      // Values kept as doubles in the double dictionary
      case FLOAT64, DECIMAL, FLOAT4, REAL, FLOAT8, FLOAT32, FLOAT, NUMERIC, MONEY,
           SMALLMONEY, DOUBLE, DOUBLE_PRECISION, NUMBER -> Dict.DOUBLE;
      // Values kept as longs in the long dictionary (incl. date/time as epoch millis)
      case LONG, OID, UINT32, UINT64, SERIAL, SMALLSERIAL, BIGSERIAL, BIGINT, INT64,
           INT128, INT256, DATE, DATE32, TIMESTAMP, TIMESTAMPTZ, DATETIME, DATETIME2,
           SMALLDATETIME -> Dict.LONG;
      // Integer-valued DTypes are stored as the value itself (no dictionary)
      default -> Dict.NONE;
    };
  }

  private boolean isDateTimeDType(DataType dType) {
    return dType == DataType.DATE || dType == DataType.DATE32 || dType == DataType.TIMESTAMP
        || dType == DataType.TIMESTAMPTZ || dType == DataType.DATETIME || dType == DataType.DATETIME2
        || dType == DataType.SMALLDATETIME;
  }

  public String convertIntToRaw(int objIndex,
                                CProfile cProfile) {
    if (objIndex == Mapper.INT_NULL) return "";

    DataType dType = cProfile.getCsType().getDType();
    return switch (dictFor(dType)) {
      case STRING -> {
        String value = dimensionDAO.getStringById(objIndex);
        yield (dType == DataType.IPV4 || dType == DataType.IPV6) ? getCanonicalHost(value) : value;
      }
      case NONE -> String.valueOf(objIndex);
      case LONG -> isDateTimeDType(dType)
          ? getDateForLong(objIndex)
          : String.valueOf(dimensionDAO.getLongById(objIndex));
      case DOUBLE -> {
        double value = dimensionDAO.getDoubleById(objIndex);
        yield (cProfile.getCsType().getCType() == CType.FLOAT)
            ? String.valueOf((float) value)
            : String.valueOf(value);
      }
    };
  }

  public long convertIntToLong(int objIndex,
                               CProfile cProfile) {
    if (objIndex == Mapper.INT_NULL) {
      return Mapper.LONG_NULL;
    }
    return switch (dictFor(cProfile.getCsType().getDType())) {
      case LONG -> dimensionDAO.getLongById(objIndex);
      case DOUBLE -> (long) dimensionDAO.getDoubleById(objIndex);
      case NONE -> objIndex;
      case STRING -> throw new IllegalStateException(
          "Cannot decode long from string dictionary column " + cProfile.getColName());
    };
  }

  public double convertIntToDouble(int objIndex,
                                   CProfile cProfile) {
    if (objIndex == Mapper.INT_NULL) {
      return Mapper.DOUBLE_NULL;
    }
    return switch (dictFor(cProfile.getCsType().getDType())) {
      case DOUBLE -> dimensionDAO.getDoubleById(objIndex);
      case LONG -> dimensionDAO.getLongById(objIndex);
      case NONE -> objIndex;
      case STRING -> throw new IllegalStateException(
          "Cannot decode double from string dictionary column " + cProfile.getColName());
    };
  }

  public double convertIntFromDoubleLong(int objIndex,
                                         CProfile cProfile) {
    if (objIndex == Mapper.INT_NULL) {
      return Mapper.DOUBLE_NULL;
    }
    return switch (dictFor(cProfile.getCsType().getDType())) {
      case DOUBLE -> dimensionDAO.getDoubleById(objIndex);
      case LONG -> dimensionDAO.getLongById(objIndex);
      case NONE -> objIndex;
      case STRING -> throw new IllegalStateException(
          "Cannot decode double from string dictionary column " + cProfile.getColName());
    };
  }

  public long getKeyValue(Object obj, CProfile cProfile) {
    if (obj == null) {
      throw new IllegalArgumentException("Cannot derive key value from null for column " + cProfile.getColName());
    }

    switch (cProfile.getCsType().getDType()) {
      case LONG, INTEGER -> {
        if (obj instanceof Long l) {
          return l;
        } else if (obj instanceof Number n) {
          return n.longValue();
        } else {
          return ((Integer) obj).longValue();
        }
      }
      case DATE, DATE32, TIMESTAMP, TIMESTAMPTZ, DATETIME, DATETIME2, SMALLDATETIME -> {
        if (obj instanceof Timestamp ts) {
          return ts.getTime();
        } else if (obj instanceof Instant instant) {
          return instant.toEpochMilli();
        } else if (obj instanceof LocalDateTime localDateTime) {
          return localDateTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        } else if (obj instanceof LocalDate localDate) {
          return localDate.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        } else if (obj instanceof java.util.Date javaDate) {
          return javaDate.getTime();
        } else if (obj instanceof OffsetDateTime offsetDateTime) {
          return offsetDateTime.toInstant().toEpochMilli();
        } else if (obj instanceof ZonedDateTime zonedDateTime) {
          return zonedDateTime.toInstant().toEpochMilli();
        } else if (obj instanceof Date date) {
          return date.getTime();
        } else if (obj instanceof byte[] ba) {
          java.sql.Timestamp timestamp = new java.sql.Timestamp(
              java.nio.ByteBuffer.wrap(ba).getLong()
          );
          java.util.Date date = new java.util.Date(timestamp.getTime());
          return date.getTime();
        } else {
          return handleOracleTimestamp(obj, cProfile);
        }
      }
      default -> {
        return 0L;
      }
    }
  }

  private long handleOracleTimestamp(Object obj, CProfile cProfile) {
    if (obj instanceof Timestamp) {
      return ((Timestamp) obj).getTime();
    }
    if (obj instanceof java.util.Date date) {
      return date.getTime();
    }
    if (obj instanceof Wrapper) {
      try {
        Timestamp ts = ((Wrapper) obj).unwrap(Timestamp.class);
        return ts.getTime();
      } catch (SQLException ignored) {
        log.warn("Unwrap failed, fall through");
      }
    }
    throw new IllegalArgumentException(
        "Unsupported date/time value type " + obj.getClass().getName()
            + " for column " + cProfile.getColName());
  }

  private String getDateForLong(int key) {
    return Instant.ofEpochMilli(dimensionDAO.getLongById(key))
        .atZone(ZoneId.systemDefault())
        .format(DateHelper.FORMATTER);
  }

  private String getCanonicalHost(String host) {
    try {
      return InetAddress.getByName(host).getHostAddress();
    } catch (UnknownHostException e) {
      log.info(e.getMessage());
      return host;
    }
  }
}
