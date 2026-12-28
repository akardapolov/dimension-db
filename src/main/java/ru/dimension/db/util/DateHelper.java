package ru.dimension.db.util;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

public final class DateHelper {

  public static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("dd.MM.yyyy HH:mm:ss");

  private DateHelper() {}

  public static String format(LocalDateTime dateTime) {
    return dateTime.format(FORMATTER);
  }

  /** @param epochSeconds seconds since 1970-01-01T00:00:00Z */
  public static String formatEpochSeconds(long epochSeconds) {
    return format(Instant.ofEpochSecond(epochSeconds));
  }

  /** @param epochMilli milliseconds since 1970-01-01T00:00:00Z */
  public static String format(long epochMilli) {
    return format(Instant.ofEpochMilli(epochMilli));
  }

  private static String format(Instant instant) {
    return LocalDateTime.ofInstant(instant, ZoneId.systemDefault()).format(FORMATTER);
  }
}
