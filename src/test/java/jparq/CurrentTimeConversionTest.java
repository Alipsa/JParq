package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Time;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.util.Calendar;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies that the JDBC TIME conversions accept the values produced by the
 * statement clock functions (#357): CURRENT_TIME and CURRENT_TIMESTAMP carry
 * UTC offsets, LOCALTIMESTAMP is a LocalDateTime, and CAST(... AS TIME) must
 * convert all of them to java.sql.Time anchored at the local date 1970-01-01.
 */
class CurrentTimeConversionTest {
  @TempDir
  Path directory;

  /**
   * Opens a connection to an empty in-memory database; the statement clock
   * functions need no tables.
   *
   * @return the open connection
   * @throws Exception
   *           if the connection fails
   */
  private Connection connection() throws Exception {
    return DriverManager.getConnection("jdbc:jparq:" + directory);
  }

  /**
   * Builds the JDBC TIME for a clock time: the local date 1970-01-01 in the JVM
   * default zone with milliseconds, the representation #354 defines.
   *
   * @param clock
   *          the clock fields, possibly with sub-millisecond digits
   * @return the JDBC time with milliseconds
   */
  private static Time jdbcTime(LocalTime clock) {
    Time time = Time.valueOf(clock.withNano(0));
    return new Time(time.getTime() + clock.getNano() / 1_000_000);
  }

  /**
   * getTime reads every statement clock value: the offset CURRENT_TIME and
   * CURRENT_TIMESTAMP convert through the session displacement and the JVM local
   * fields, and LOCALTIMESTAMP and LOCALTIME contribute their own clock fields,
   * all with milliseconds at the 1970-01-01 anchor (#357).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void getTimeReadsStatementClockValues() throws Exception {
    String sql = "SELECT CURRENT_TIME AS ct, CURRENT_TIMESTAMP AS cts," + " LOCALTIMESTAMP AS lts, LOCALTIME AS lt";
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      OffsetTime currentTime = (OffsetTime) result.getObject("ct");
      OffsetDateTime currentTimestamp = (OffsetDateTime) result.getObject("cts");
      LocalDateTime localTimestamp = (LocalDateTime) result.getObject("lts");
      LocalTime localTime = (LocalTime) result.getObject("lt");
      assertEquals(currentTimestamp.toOffsetTime(), currentTime);
      assertEquals(currentTimestamp.toLocalTime(), localTime);
      assertEquals(currentTimestamp.toLocalDateTime(), localTimestamp);
      assertEquals(jdbcTime(currentTime.toLocalTime()), result.getTime("ct"));
      assertEquals(jdbcTime(currentTimestamp.toLocalTime()), result.getTime("cts"));
      assertEquals(jdbcTime(localTimestamp.toLocalTime()), result.getTime("lts"));
      assertEquals(jdbcTime(localTime), result.getTime("lt"));
    }
  }

  /**
   * CAST to TIME converts the statement clock values: CURRENT_TIME and
   * CURRENT_TIMESTAMP cast successfully, and without an explicit precision the
   * cast truncates the fractional seconds to zero digits while TIME(3) keeps the
   * milliseconds (#357).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void castCurrentTimeToTime() throws Exception {
    String sql = "SELECT CAST(CURRENT_TIME AS TIME) AS ct_time," + " CAST(CURRENT_TIME AS TIME(3)) AS ct_millis,"
        + " CAST(CURRENT_TIMESTAMP AS TIME) AS ts_time, CURRENT_TIME AS ct";
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      LocalTime wall = ((OffsetTime) result.getObject("ct")).toLocalTime();
      assertEquals(jdbcTime(wall.withNano(0)), result.getTime("ct_time"),
          "CAST AS TIME without precision truncates to whole seconds");
      assertEquals(jdbcTime(wall), result.getTime("ct_millis"), "CAST AS TIME(3) keeps the milliseconds");
      assertEquals(jdbcTime(wall.withNano(0)), result.getTime("ts_time"),
          "CAST(CURRENT_TIMESTAMP AS TIME) uses the same wall-clock fields");
    }
  }

  /**
   * The Calendar overload reads the statement clock values like the plain getter:
   * the offset CURRENT_TIME bypasses the re-anchoring and the zone-less
   * LOCALTIMESTAMP re-anchors identically in the JVM default zone (#357).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void calendarGettersReadStatementClockValues() throws Exception {
    String sql = "SELECT CURRENT_TIME AS ct, LOCALTIMESTAMP AS lts";
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      Calendar local = Calendar.getInstance();
      assertEquals(result.getTime("ct"), result.getTime("ct", local));
      assertEquals(result.getTime("lts"), result.getTime("lts", local));
    }
  }

  /**
   * The typed getObject reads the statement clock values as java.sql.Time and
   * LocalTime with milliseconds (#357).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void typedGetObjectReadsStatementClockValues() throws Exception {
    String sql = "SELECT CURRENT_TIME AS ct, LOCALTIMESTAMP AS lts";
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      OffsetTime currentTime = (OffsetTime) result.getObject("ct");
      LocalDateTime localTimestamp = (LocalDateTime) result.getObject("lts");
      assertEquals(jdbcTime(currentTime.toLocalTime()), result.getObject("ct", Time.class));
      LocalTime truncated = currentTime.toLocalTime()
          .withNano(currentTime.toLocalTime().getNano() / 1_000_000 * 1_000_000);
      assertEquals(truncated, result.getObject("ct", LocalTime.class));
      assertEquals(jdbcTime(localTimestamp.toLocalTime()), result.getObject("lts", Time.class));
    }
  }
}
