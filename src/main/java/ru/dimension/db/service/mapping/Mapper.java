package ru.dimension.db.service.mapping;

import static java.lang.String.valueOf;
import static ru.dimension.db.util.MapArrayUtil.arrayToString;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Wrapper;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.ChronoField;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import lombok.extern.log4j.Log4j2;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.metadata.DTGroup;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CSType;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.model.profile.cstype.SType;
import ru.dimension.db.storage.helper.ClickHouseHelper;

/**
 * Raw JDBC value → storage value conversions and DB type name → {@link DataType}/{@link CType} mapping.
 *
 * <p>Null sentinels: {@link #INT_NULL}, {@link #LONG_NULL}, {@link #FLOAT_NULL}, {@link #DOUBLE_NULL}
 * are persisted on disk and therefore kept as is. Note that {@code FLOAT_NULL}/{@code DOUBLE_NULL}
 * are the smallest <i>positive</i> values of their type; every aggregation must exclude them
 * (readers already map them to {@code NaN} / empty string).
 */
@Log4j2
public final class Mapper {

  public static final int INT_NULL = Integer.MIN_VALUE;
  public static final long LONG_NULL = Long.MIN_VALUE;
  public static final float FLOAT_NULL = Float.MIN_VALUE;
  public static final double DOUBLE_NULL = Double.MIN_VALUE;
  public static final String STRING_NULL = "";

  private static final BigDecimal MAX_EXACT_DOUBLE = BigDecimal.valueOf(2).pow(53);
  private static final BigInteger MAX_EXACT_BIGINT = BigInteger.valueOf(1L << 53);
  private static final long MAX_EXACT_LONG = 1L << 53;
  private static final Set<String> PRECISION_WARNED = ConcurrentHashMap.newKeySet();

  private static final DateTimeFormatter UTC_DATE_TIME = new DateTimeFormatterBuilder()
      .appendPattern("yyyy-MM-dd")
      .optionalStart()
      .appendLiteral(' ')
      .appendPattern("HH:mm:ss")
      .optionalStart()
      .appendFraction(ChronoField.MILLI_OF_SECOND, 0, 9, true)
      .optionalEnd()
      .optionalEnd()
      .toFormatter();

  private static final Pattern EPOCH_MILLIS = Pattern.compile("-?\\d{10,}");

  private Mapper() {}

  /**
   * CType decided when the table metadata was loaded. Stored blocks are read and written with
   * that type, so a later change of the mapping rules does not break existing blocks; profiles
   * built without a type fall back to {@link #isCType(CProfile)}.
   */
  public static CType storedCType(CProfile cProfile) {
    CSType csType = cProfile.getCsType();
    return csType != null && csType.getCType() != null ? csType.getCType() : isCType(cProfile);
  }

  // ---------------------------------------------------------------------------------------------
  // Type mapping
  // ---------------------------------------------------------------------------------------------

  public static CType isCType(CProfile cProfile) {
    String rawTypeName = cProfile.getColDbTypeName();
    String typeName = rawTypeName.toUpperCase();

    // Composite types first: "Array(Decimal(10,2))" is an ARRAY, not a DECIMAL
    if (isComposite(typeName)) return CType.STRING;
    if (typeName.equals("NULLABLE") || typeName.startsWith("NULLABLE(")) return CType.STRING;
    if (typeName.equals("SET") || typeName.startsWith("SET(")) return CType.STRING;
    if (typeName.contains("FIXEDSTRING")) return CType.STRING;
    if (typeName.contains("ENUM")) return CType.STRING;

    if (typeName.equals("DOUBLE PRECISION")) return CType.DOUBLE;

    if (typeName.contains("DECIMAL")) return CType.DOUBLE;
    if (typeName.contains("DATETIME")) return CType.LONG;

    DataType dataType = isDBType(cProfile);
    return isCType(dataType, rawTypeName);
  }

  private static CType isCType(DataType dataType, String rawTypeName) {
    return switch (dataType) {
      case BOOL, BOOLEAN, UINT8, UINT16, INT16, INT2, INT4, INT32,
           INTEGER, SMALLINT, INT, BIT, TIME, TIMETZ, TINYINT, BYTE, INT1 -> CType.INT;
      case OID, DATE, TIMESTAMP, TIMESTAMPTZ, DATETIME, DATETIME2, SMALLDATETIME,
           UINT32, UINT64, INT64, INT128, INT256,
           SERIAL, SMALLSERIAL, BIGSERIAL, LONG, BIGINT -> CType.LONG;
      case FLOAT4, FLOAT32, REAL -> CType.FLOAT;
      case FLOAT64, NUMERIC, FLOAT, FLOAT8, MONEY, SMALLMONEY, DECIMAL, DEC, DOUBLE,
           DOUBLE_PRECISION, NUMBER -> CType.DOUBLE;
      // PostgreSQL "int8" is an 8-byte bigint; ClickHouse "Int8" is a 1-byte integer
      case INT8 -> isPostgreSqlInt8(rawTypeName) ? CType.LONG : CType.INT;
      default -> CType.STRING;
    };
  }

  public static DataType isDBType(CProfile cProfile) {
    String typeName = cProfile.getColDbTypeName().toUpperCase();
    if (isComposite(typeName)) return compositeType(typeName);
    if (typeName.equals("NULLABLE") || typeName.startsWith("NULLABLE(")) return DataType.NULLABLE;
    return isDBType(typeName, cProfile.getColDbTypeName());
  }

  private static DataType isDBType(String typeName, String rawTypeName) {
    // Strip parameters ("TIMESTAMP(6)", "VARCHAR(255)", "NUMBER(10,2)") before matching
    String base = typeName.replaceAll("\\([^)]*\\)", " ").replaceAll("\\s+", " ").trim();

    if (base.contains("UNSIGNED")) {
      if (base.contains("TINYINT")) return DataType.UINT8;
      if (base.contains("SMALLINT")) return DataType.UINT16;
      // BIGINT first: "BIGINT UNSIGNED" also contains "INT"
      if (base.contains("BIGINT")) return DataType.UINT64;
      if (base.contains("INT") || base.contains("INTEGER")) return DataType.UINT32;
    }

    if (base.equals("DOUBLE PRECISION")) return DataType.DOUBLE_PRECISION;

    if (base.contains("DECIMAL")) return DataType.DECIMAL;
    if (base.contains("FIXEDSTRING")) return DataType.FIXEDSTRING;
    if (base.contains("ENUM8")) return DataType.ENUM8;
    if (base.contains("ENUM16")) return DataType.ENUM16;
    if (base.contains("ENUM")) return DataType.ENUM;

    if (base.contains("TIMESTAMP WITH TIME ZONE")) return DataType.TIMESTAMPTZ;

    if (base.equals("DATETIME")) return DataType.DATETIME;
    if (base.equals("DATETIME2")) return DataType.DATETIME2;
    if (base.contains("DATETIME")) return DataType.DATETIME;

    if (base.contains("BLOB SUB_TYPE TEXT")) return DataType.TEXT;

    if (base.equals("SET") || base.startsWith("SET ")) return DataType.SET;
    try {
      return DataType.valueOf(base);
    } catch (IllegalArgumentException e) {
      log.warn("Unknown data type: {}, fallback to STRING", rawTypeName);
      return DataType.STRING;
    }
  }

  private static boolean isComposite(String typeName) {
    return typeName.startsWith("ARRAY(") || typeName.equals("ARRAY")
        || typeName.startsWith("MAP(") || typeName.equals("MAP");
  }

  private static DataType compositeType(String typeName) {
    return typeName.startsWith("ARRAY") ? DataType.ARRAY : DataType.MAP;
  }

  /**
   * PostgreSQL reports {@code bigint} as {@code "int8"} (lowercase), ClickHouse reports its 1-byte
   * integer as {@code "Int8"}; the JDBC type name keeps the case of the server.
   */
  private static boolean isPostgreSqlInt8(String rawTypeName) {
    return "int8".equals(rawTypeName);
  }

  // ---------------------------------------------------------------------------------------------
  // Raw → storage values
  // ---------------------------------------------------------------------------------------------

  public static int convertRawToInt(Object obj,
                                    CProfile cProfile) {
    if (obj == null) {
      return INT_NULL;
    }
    switch (cProfile.getCsType().getDType()) {
      case UINT8, UINT16, INT16, INT32, INT2, INT4, INT8, INT1, BYTE, NUMBER, INTEGER, SMALLINT,
           INT, BIGINT, TINYINT, BIT, BOOL, BOOLEAN, TIME, TIMETZ -> {
        if (obj instanceof Boolean b) {
          return b ? 1 : 0;
        }
        if (obj instanceof Time t) {
          return timeToMillisSinceMidnight(t.toLocalTime());
        }
        if (obj instanceof LocalTime t) {
          return timeToMillisSinceMidnight(t);
        }
        if ((cProfile.getCsType().getDType() == DataType.BIT
            || cProfile.getCsType().getDType() == DataType.BOOL
            || cProfile.getCsType().getDType() == DataType.BOOLEAN) && obj instanceof Number n) {
          return n.intValue() != 0 ? 1 : 0;
        }
        if (ClickHouseHelper.checkUnsigned(obj.getClass().getName())) {
          return ClickHouseHelper.invokeMethod(obj, "intValue", Integer.class);
        }
        if (obj instanceof Number n) {
          return narrowToInt(n, cProfile);
        }
        if (obj instanceof String s) {
          return Integer.parseInt(s.trim());
        }
        throw cannotConvert(obj, cProfile, "int");
      }
      default ->
        throw new IllegalStateException("DType " + cProfile.getCsType().getDType()
                                            + " of column " + cProfile.getColName() + " is not an integer column");
    }
  }

  private static int narrowToInt(Number n, CProfile cProfile) {
    if (n instanceof BigDecimal || n instanceof BigInteger || n instanceof Long || n instanceof Double
        || n instanceof Float || n instanceof Short || n instanceof Byte) {
      try {
        return new BigDecimal(n.toString()).intValueExact();
      } catch (ArithmeticException e) {
        throw new IllegalArgumentException("Value " + n + " of column " + cProfile.getColName()
                                             + " does not fit into INT", e);
      }
    }
    return n.intValue();
  }

  /** Milliseconds since local midnight, as stored for TIME/TIMETZ (fits into int). */
  private static int timeToMillisSinceMidnight(LocalTime t) {
    return Math.toIntExact(t.toNanoOfDay() / 1_000_000L);
  }

  /**
   * Single entry point for date/time → epoch millis. Used by both the RAW and the dictionary path.
   * Zone policy: {@link LocalDate} → UTC midnight; {@link LocalDateTime} → default zone;
   * {@link java.util.Date}/{@link Timestamp}/{@link OffsetDateTime}/{@link ZonedDateTime} → instant.
   *
   * @throws IllegalArgumentException for an unsupported value type or an unparsable string
   */
  public static long toEpochMilli(Object obj, CProfile cProfile) {
    if (obj == null) {
      throw new IllegalArgumentException("Cannot derive epoch millis from null for column " + cProfile.getColName());
    }
    if (obj instanceof Number n) {
      return n.longValue();
    }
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
    } else if (obj instanceof byte[] ba) {
      if (ba.length < Long.BYTES) {
        throw new IllegalArgumentException("Byte value of length " + ba.length
                                               + " is too short for a timestamp in column " + cProfile.getColName());
      }
      return ByteBuffer.wrap(ba).getLong();
    } else if (obj instanceof String s) {
      return parseUtcDateTimeString(s, cProfile);
    } else if (obj instanceof Wrapper wrapper) {
      try {
        return wrapper.unwrap(Timestamp.class).getTime();
      } catch (SQLException e) {
        throw new IllegalArgumentException("Cannot unwrap " + obj.getClass().getName()
                                               + " to Timestamp for column " + cProfile.getColName(), e);
      }
    }
    throw new IllegalArgumentException("Unsupported date/time value type " + obj.getClass().getName()
                                           + " for column " + cProfile.getColName());
  }

  private static long parseUtcDateTimeString(String s, CProfile cProfile) {
    String value = s.trim();
    if (EPOCH_MILLIS.matcher(value).matches()) {
      return Long.parseLong(value);
    }
    try {
      TemporalAccessor parsed = UTC_DATE_TIME.parse(value);
      LocalDateTime local = parsed.isSupported(ChronoField.HOUR_OF_DAY)
          ? LocalDateTime.from(parsed)
          : LocalDate.from(parsed).atStartOfDay();
      return local.toInstant(ZoneOffset.UTC).toEpochMilli();
    } catch (DateTimeParseException e) {
      throw new IllegalArgumentException("Cannot parse '" + s + "' as date/time for column "
                                             + cProfile.getColName(), e);
    }
  }

  public static long convertRawToLong(Object obj,
                                      CProfile cProfile) {
    if (obj == null) {
      return LONG_NULL;
    }

    DataType dType = cProfile.getCsType().getDType();
    switch (dType) {
      case DATE, DATE32, TIMESTAMP, TIMESTAMPTZ, DATETIME, DATETIME2, SMALLDATETIME:
        return toEpochMilli(obj, cProfile);
      case OID, BIGSERIAL, UINT32, INT64, UINT64, LONG, INT128, INT256,
           SERIAL, SMALLSERIAL, INTEGER, INT, BIGINT, NUMBER, SMALLINT, INT2, INT4, INT8,
           INT16, INT32, TINYINT, UINT8, UINT16, BYTE, INT1:
        return numberToLong(obj, cProfile);
      default:
        throw new IllegalStateException("DType " + dType + " of column " + cProfile.getColName()
                                            + " is not a long column");
    }
  }

  private static long numberToLong(Object obj, CProfile cProfile) {
    if (obj instanceof Long l) {
      return l;
    }
    if (obj instanceof BigInteger bi) {
      try {
        return bi.longValueExact();
      } catch (ArithmeticException e) {
        throw new IllegalArgumentException("Value " + bi + " of column " + cProfile.getColName()
                                             + " does not fit into BIGINT", e);
      }
    }
    if (ClickHouseHelper.checkUnsigned(obj.getClass().getName())) {
      return ClickHouseHelper.invokeMethod(obj, "longValue", Long.class);
    }
    if (obj instanceof Number n) {
      return n.longValue();
    }
    if (obj instanceof String s) {
      if (s.isBlank()) {
        return LONG_NULL;
      }
      try {
        return new BigDecimal(s.trim()).longValueExact();
      } catch (ArithmeticException | NumberFormatException e) {
        throw new IllegalArgumentException("Cannot parse '" + s + "' as BIGINT for column "
                                               + cProfile.getColName(), e);
      }
    }
    throw cannotConvert(obj, cProfile, "long");
  }

  public static float convertRawToFloat(Object obj,
                                        CProfile cProfile) {
    if (obj == null) {
      return FLOAT_NULL;
    }
    switch (cProfile.getCsType().getDType()) {
      case FLOAT32, FLOAT4, REAL, FLOAT, FLOAT64, FLOAT8, DOUBLE, DOUBLE_PRECISION, NUMBER,
           DECIMAL, NUMERIC, DEC, MONEY, SMALLMONEY:
        if (obj instanceof Number n) {
          return n.floatValue();
        }
        throw cannotConvert(obj, cProfile, "float");
      default:
        throw new IllegalStateException("DType " + cProfile.getCsType().getDType()
                                            + " of column " + cProfile.getColName() + " is not a float column");
    }
  }

  public static double convertRawToDouble(Object obj,
                                          CProfile cProfile) {
    if (obj == null) {
      return DOUBLE_NULL;
    }
    switch (cProfile.getCsType().getDType()) {
      case FLOAT64, FLOAT8, DOUBLE, DOUBLE_PRECISION, MONEY, FLOAT, FLOAT32, FLOAT4, REAL,
           DECIMAL, NUMERIC, DEC, SMALLMONEY, NUMBER:
        if (obj instanceof Number n) {
          warnIfDoubleLosesPrecision(n, cProfile);
          return n.doubleValue();
        }
        throw cannotConvert(obj, cProfile, "double");
      default:
        throw new IllegalStateException("DType " + cProfile.getCsType().getDType()
                                            + " of column " + cProfile.getColName() + " is not a double column");
    }
  }

  private static void warnIfDoubleLosesPrecision(Number n, CProfile cProfile) {
    boolean beyond;
    if (n instanceof BigDecimal bd) {
      if (bd.precision() - bd.scale() <= 15) {
        return;
      }
      beyond = bd.compareTo(MAX_EXACT_DOUBLE) > 0 || bd.compareTo(MAX_EXACT_DOUBLE.negate()) < 0;
    } else if (n instanceof BigInteger bi) {
      beyond = bi.abs().compareTo(MAX_EXACT_BIGINT) > 0;
    } else if (n instanceof Long l) {
      beyond = l > MAX_EXACT_LONG || l < -MAX_EXACT_LONG;
    } else {
      return;
    }

    if (beyond && PRECISION_WARNED.add(cProfile.getColName())) {
      log.warn("Values of column {} exceed 2^53 and lose precision as DOUBLE (first: {})",
               cProfile.getColName(), n);
    }
  }

  public static String convertRawToString(Object obj,
                                          CProfile cProfile) {
    if (obj == null) {
      return STRING_NULL;
    }

    DataType dType = cProfile.getCsType().getDType();
    switch (dType) {
      case ENUM8, ENUM16, FIXEDSTRING, BPCHAR, NAME, NTEXT, VARCHAR, NVARCHAR2, VARCHAR2,
           NVARCHAR, NULLABLE, SET, STRING, UNIQUEIDENTIFIER, SYSNAME, NCHAR, CHAR:
        return stripChars(obj, dType);
      case ARRAY:
        if (obj.getClass().isArray()) {
          return arrayToString(obj);
        }
        if (obj instanceof java.sql.Array sqlArray) {
          try {
            return arrayToString(sqlArray.getArray());
          } catch (SQLException e) {
            throw new RuntimeException("Failed to read java.sql.Array for column " + cProfile.getColName(), e);
          }
        }
        if (obj instanceof Collection<?> collection) {
          return arrayToString(collection.toArray());
        }
        return valueOf(obj);
      case MAP:
        if (obj instanceof Map<?, ?> mapValue) {
          return valueOf(mapValue);
        }
        return valueOf(obj);
      case IPV4:
        return obj instanceof Inet4Address inet4Address ? inet4Address.getHostAddress() : valueOf(obj);
      case IPV6:
        return obj instanceof Inet6Address inet6Address ? inet6Address.getHostAddress() : valueOf(obj);
      case OID:
        return valueOf(obj);
      case INT2, INT4, INT8, TINYINT, UINT8, UINT16, INT16, INT32, INT1, BYTE,
           SERIAL, SMALLSERIAL, BIGSERIAL, INTEGER, SMALLINT, INT, BIGINT, UINT32,
           INT64, LONG, INT128, INT256:
        return formatLong(obj, dType);
      case UINT64:
        return obj instanceof Number n ? Long.toUnsignedString(n.longValue()) : valueOf(obj);
      case FLOAT4, REAL, FLOAT32, FLOAT, FLOAT64, FLOAT8, DOUBLE, DOUBLE_PRECISION:
        return obj instanceof Float f ? valueOf(f) : numberToPlainString(obj);
      case DECIMAL, NUMERIC, DEC, MONEY, SMALLMONEY, NUMBER:
        return numberToPlainString(obj);
      case NCLOB, CLOB, TEXT:
        return lobToString(obj, cProfile);
      case BOOL, BOOLEAN:
        // same textual form as the dictionary path (encodeInt): 1/0, not true/false
        return obj instanceof Boolean b ? (b ? "1" : "0") : valueOf(obj);
      case UUID:
        return obj instanceof UUID u ? u.toString() : valueOf(obj);
      case RAW, BYTEA, BINARY, VARBINARY:
        if (obj instanceof byte[] bytes) {
          return bytesToString(bytes, dType);
        }
        if (obj instanceof Blob blob) {
          return bytesToString(blobToBytes(blob, cProfile), dType);
        }
        return valueOf(obj);
      case JSONB, POINT, INTERVAL, TIMESTAMPTZ, TIMESTAMP:
        return valueOf(obj);
      default:
        return valueOf(obj);
    }
  }

  /** CHAR-like values are stored without trailing blanks on both RAW and dictionary paths. */
  private static String stripChars(Object obj, DataType dType) {
    String v = valueOf(obj);
    return (dType == DataType.CHAR || dType == DataType.NCHAR || dType == DataType.SYSNAME || dType == DataType.BPCHAR)
        ? v.stripTrailing() : v;
  }

  private static String formatLong(Object obj, DataType dType) {
    if (obj instanceof Long || obj instanceof Integer || obj instanceof Short || obj instanceof Byte) {
      return valueOf(obj);
    }
    return numberToPlainString(obj);
  }

  /** {@code BigDecimal.toString()} may yield {@code 1E+3}; the plain form is stable for equality filters. */
  private static String numberToPlainString(Object obj) {
    if (obj instanceof BigDecimal bd) {
      return bd.toPlainString();
    }
    if (obj instanceof BigInteger || obj instanceof Long || obj instanceof Integer
        || obj instanceof Short || obj instanceof Byte || obj instanceof Double || obj instanceof Float) {
      return valueOf(obj);
    }
    if (obj instanceof Number n) {
      return valueOf(n);
    }
    return valueOf(obj);
  }

  /** Binary columns are stored as Base64 so that distinct byte sequences stay distinct. */
  public static String bytesToString(byte[] bytes, DataType dType) {
    if (dType != null && dType.getGroup() == DTGroup.BINARY) {
      return Base64.getEncoder().encodeToString(bytes);
    }
    return new String(bytes, StandardCharsets.UTF_8);
  }

  public static String lobToString(Object obj, CProfile cProfile) {
    if (obj instanceof Clob clob) {
      try {
        return clob.getSubString(1, (int) clob.length());
      } catch (SQLException e) {
        throw new RuntimeException("Failed to read Clob for column " + cProfile.getColName(), e);
      }
    }
    if (obj instanceof Blob blob) {
      return new String(blobToBytes(blob, cProfile), StandardCharsets.UTF_8);
    }
    if (obj instanceof byte[] bytes) {
      return new String(bytes, StandardCharsets.UTF_8);
    }
    return valueOf(obj);
  }

  private static byte[] blobToBytes(Blob blob, CProfile cProfile) {
    try {
      return blob.getBytes(1, (int) blob.length());
    } catch (SQLException e) {
      throw new RuntimeException("Failed to read Blob for column " + cProfile.getColName(), e);
    }
  }

  private static IllegalArgumentException cannotConvert(Object obj, CProfile cProfile, String target) {
    return new IllegalArgumentException("Cannot encode " + obj.getClass().getName() + " (" + obj
                                            + ") as " + target + " column " + cProfile.getColName());
  }

  public static int getColumnCount(List<CProfile> cProfiles,
                                   Map<Integer, SType> colIdSTypeMap,
                                   Predicate<CProfile> isNotTimestamp,
                                   Predicate<CProfile> isCustom) {
    return (int) cProfiles.stream()
        .filter(isNotTimestamp)
        .filter(f -> SType.RAW.equals(colIdSTypeMap.get(f.getColId())))
        .filter(isCustom)
        .count();
  }

  public static int getColumnCount(List<CProfile> cProfiles,
                                   Predicate<CProfile> isRaw,
                                   Predicate<CProfile> isCustom) {
    return (int) cProfiles.stream()
        .filter(isRaw)
        .filter(isCustom)
        .count();
  }
}
