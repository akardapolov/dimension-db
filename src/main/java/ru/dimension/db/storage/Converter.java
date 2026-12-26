package ru.dimension.db.storage;

import static ru.dimension.db.service.mapping.Mapper.bytesToString;
import static ru.dimension.db.service.mapping.Mapper.toEpochMilli;
import static ru.dimension.db.util.MapArrayUtil.arrayToString;

import java.math.BigInteger;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.SQLException;
import java.sql.Time;
import java.time.LocalTime;
import java.util.Collection;
import java.util.regex.Pattern;
import lombok.extern.log4j.Log4j2;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.service.mapping.Mapper;
import ru.dimension.db.storage.helper.ClickHouseHelper;
import ru.dimension.db.util.DateHelper;

/**
 * Dictionary encoding: one value rule per {@link DataType}. The dictionary (string/double/long) is
 * determined solely by DType; decode never "searches" foreign dictionaries.
 */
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
    DataType dType = cProfile.getCsType().getDType();
    if (obj instanceof Inet4Address inet4Address) {
      return dimensionDAO.getOrLoad(inet4Address.getHostAddress());
    }
    if (obj instanceof Inet6Address inet6Address) {
      return dimensionDAO.getOrLoad(inet6Address.getHostAddress());
    }
    if (obj instanceof byte[] bytes) {
      return dimensionDAO.getOrLoad(bytesToString(bytes, dType));
    }
    if (obj instanceof Clob clob) {
      try {
        return dimensionDAO.getOrLoad(clob.getSubString(1, (int) clob.length()));
      } catch (SQLException e) {
        throw new RuntimeException("Failed to read Clob for column " + cProfile.getColName(), e);
      }
    }
    if (obj instanceof Blob blob) {
      try {
        return dimensionDAO.getOrLoad(bytesToString(blob.getBytes(1, (int) blob.length()), dType));
      } catch (SQLException e) {
        throw new RuntimeException("Failed to read Blob for column " + cProfile.getColName(), e);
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
    return dimensionDAO.getOrLoad(Mapper.convertRawToString(obj, cProfile));
  }

  private int encodeLong(Object obj, CProfile cProfile) {
    if (ClickHouseHelper.checkUnsigned(obj.getClass().getName())) {
      return dimensionDAO.getOrLoad(ClickHouseHelper.invokeMethod(obj, "longValue", Long.class));
    }
    if (obj instanceof BigInteger bigInteger) {
      try {
        return dimensionDAO.getOrLoad(bigInteger.longValueExact());
      } catch (ArithmeticException e) {
        throw new IllegalArgumentException("Value " + bigInteger + " of column " + cProfile.getColName()
                                             + " does not fit into BIGINT", e);
      }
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
    if (obj instanceof Time time) {
      // TIME/TIMETZ are stored as millis since local midnight (the value itself)
      return Math.toIntExact(time.toLocalTime().toNanoOfDay() / 1_000_000L);
    }
    if (obj instanceof LocalTime time) {
      return Math.toIntExact(time.toNanoOfDay() / 1_000_000L);
    }
    if (obj instanceof Number number) {
      return Mapper.convertRawToInt(number, cProfile);
    }
    if (ClickHouseHelper.checkUnsigned(obj.getClass().getName())) {
      return ClickHouseHelper.invokeMethod(obj, "intValue", Integer.class);
    }
    return Mapper.convertRawToInt(obj, cProfile);
  }

  /**
   * One value rule per DType. Every {@link DataType} constant is mapped explicitly; an unknown
   * DType fails loudly instead of being treated as an int value.
   */
  public enum Dict {
    NONE, STRING, DOUBLE, LONG
  }

  public Dict dictFor(DataType dType) {
    return switch (dType) {
      // Values kept as strings in the string dictionary
      case ENUM8, ENUM16, ENUM, FIXEDSTRING, CHAR, SYSNAME, NCLOB, NCHAR, BPCHAR, CLOB, NAME,
           TEXT, NTEXT, VARCHAR, NVARCHAR2, VARCHAR2, NVARCHAR, NULLABLE, SET, STRING,
           UNIQUEIDENTIFIER, IPV4, IPV6, BYTEA, JSONB, POINT, BINARY, RAW, VARBINARY, INTERVAL,
           UUID, ARRAY, MAP -> Dict.STRING;
      // Values kept as doubles in the double dictionary
      case FLOAT64, DEC, DECIMAL, FLOAT4, REAL, FLOAT8, FLOAT32, FLOAT, NUMERIC, MONEY,
           SMALLMONEY, DOUBLE, DOUBLE_PRECISION, NUMBER -> Dict.DOUBLE;
      // Values kept as longs in the long dictionary (incl. date/time as epoch millis)
      case LONG, OID, UINT32, UINT64, SERIAL, SMALLSERIAL, BIGSERIAL, BIGINT, INT64,
           INT128, INT256, DATE, DATE32, TIMESTAMP, TIMESTAMPTZ, DATETIME, DATETIME2,
           SMALLDATETIME -> Dict.LONG;
      // Integer-valued DTypes are stored as the value itself (no dictionary)
      case BOOL, BOOLEAN, BIT, TIME, TIMETZ, UINT8, UINT16, INT1, INT2, INT4, INT8, INT16,
           INT32, BYTE, TINYINT, INTEGER, SMALLINT, INT -> Dict.NONE;
    };
  }

  private static boolean isDateTimeDType(DataType dType) {
    return dType == DataType.DATE || dType == DataType.DATE32 || dType == DataType.TIMESTAMP
        || dType == DataType.TIMESTAMPTZ || dType == DataType.DATETIME || dType == DataType.DATETIME2
        || dType == DataType.SMALLDATETIME;
  }

  private static boolean isPlainDecimalDType(DataType dType) {
    return dType == DataType.DECIMAL || dType == DataType.DEC || dType == DataType.NUMERIC
        || dType == DataType.MONEY || dType == DataType.SMALLMONEY || dType == DataType.NUMBER;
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
      case LONG -> {
        long value = dimensionDAO.getLongById(objIndex);
        yield isDateTimeDType(dType) ? DateHelper.format(value)
            : dType == DataType.UINT64 ? Long.toUnsignedString(value)
            : String.valueOf(value);
      }
      case DOUBLE -> {
        double value = dimensionDAO.getDoubleById(objIndex);
        yield formatDouble(value, dType, cProfile.getCsType().getCType());
      }
    };
  }

  /** Same textual form as the RAW path ({@link Mapper#convertRawToString}). */
  private static String formatDouble(double value, DataType dType, CType cType) {
    if (cType == CType.FLOAT) {
      return String.valueOf((float) value);
    }
    if (isPlainDecimalDType(dType)) {
      return java.math.BigDecimal.valueOf(value).toPlainString();
    }
    return String.valueOf(value);
  }

  /** Null sentinel of the column's raw representation (readers compare against exactly this value). */
  private static double nullDouble(CProfile cProfile) {
    return cProfile.getCsType().getCType() == CType.FLOAT ? Mapper.FLOAT_NULL : Mapper.DOUBLE_NULL;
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
      return nullDouble(cProfile);
    }
    return switch (dictFor(cProfile.getCsType().getDType())) {
      case DOUBLE -> dimensionDAO.getDoubleById(objIndex);
      case LONG -> dimensionDAO.getLongById(objIndex);
      case NONE -> objIndex;
      case STRING -> throw new IllegalStateException(
          "Cannot decode double from string dictionary column " + cProfile.getColName());
    };
  }

  /** @deprecated identical to {@link #convertIntToDouble(int, CProfile)}; kept for callers. */
  @Deprecated(forRemoval = false)
  public double convertIntFromDoubleLong(int objIndex,
                                         CProfile cProfile) {
    return convertIntToDouble(objIndex, cProfile);
  }

  /**
   * Block key for a timestamp column value: epoch millis for date/time DTypes, the numeric value
   * itself for numeric DTypes. Fails loudly for unsupported values instead of returning {@code 0}.
   */
  public long getKeyValue(Object obj, CProfile cProfile) {
    if (obj == null) {
      throw new IllegalArgumentException("Cannot derive key value from null for column " + cProfile.getColName());
    }

    DataType dType = cProfile.getCsType().getDType();
    if (isDateTimeDType(dType)) {
      return toEpochMilli(obj, cProfile);
    }
    if (obj instanceof Number number) {
      return number.longValue();
    }
    throw new IllegalArgumentException(
        "Unsupported key value type " + obj.getClass().getName() + " for column "
            + cProfile.getColName() + " (" + dType + ")");
  }

  private String getCanonicalHost(String host) {
    if (!IP_LITERAL.matcher(host).matches()) {
      // Not an IP literal: no DNS lookup (slow, non-deterministic); return as is
      return host;
    }
    try {
      return InetAddress.getByName(host).getHostAddress();
    } catch (UnknownHostException e) {
      log.info(e.getMessage());
      return host;
    }
  }

  private static final Pattern IP_LITERAL = Pattern.compile(
      "([0-9]{1,3}(\\.[0-9]{1,3}){3})|\\[?([0-9a-fA-F]{0,4}:){2,7}[0-9a-fA-F:.%]*]?");
}
