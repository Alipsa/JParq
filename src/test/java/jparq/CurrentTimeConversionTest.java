package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Time;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Calendar;
import java.util.TimeZone;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import se.alipsa.jparq.helper.TemporalValueType;

/**
 * Verifies that the JDBC TIME conversions accept the values produced by the
 * statement clock functions (#357): CURRENT_TIME and CURRENT_TIMESTAMP carry
 * UTC offsets, LOCALTIMESTAMP is a LocalDateTime, and CAST(... AS TIME) must
 * convert all of them to java.sql.Time anchored at the local date 1970-01-01.
 */
@Isolated("Changes the JVM default time zone")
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
   * Writes one row with two equal instants stored under different offsets and one
   * offset time, for the session-displacement conversions.
   *
   * @param month
   *          the fixture month, "01" or "07", so a pinned daylight-saving zone
   *          reads the instant under the opposite offset
   * @throws Exception
   *           if the fixture cannot be written
   */
  private void writeOffsetFixture(String month) throws Exception {
    Schema schema = SchemaBuilder.record("offsets").fields().requiredInt("id").name("o")
        .type(TemporalValueType.OFFSET_TIMESTAMP.schema()).noDefault().name("e")
        .type(TemporalValueType.OFFSET_TIMESTAMP.schema()).noDefault().name("t")
        .type(TemporalValueType.OFFSET_TIME.schema()).noDefault().endRecord();
    var file = new org.apache.hadoop.fs.Path(directory.resolve("offsets.parquet").toUri());
    try (var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(file, new Configuration()))
        .withSchema(schema).withConf(new Configuration()).build()) {
      var row = new GenericData.Record(schema);
      row.put("id", 1);
      row.put("o", "2024-" + month + "-01T10:00:00Z");
      row.put("e", "2024-" + month + "-01T11:00:00+01:00");
      row.put("t", "10:00:00Z");
      writer.write(row);
    }
  }

  /**
   * Restores the caller's JVM default zone and initialization property.
   *
   * @param previous
   *          the zone to restore
   * @param property
   *          the previous user.timezone property, possibly null
   */
  private static void restoreZone(TimeZone previous, String property) {
    TimeZone.setDefault(previous);
    if (property == null) {
      System.clearProperty("user.timezone");
    } else {
      System.setProperty("user.timezone", property);
    }
  }

  /**
   * getTime reads every statement clock value: the offset CURRENT_TIME and
   * CURRENT_TIMESTAMP convert at the session displacement, and LOCALTIMESTAMP and
   * LOCALTIME contribute their own clock fields, all with milliseconds at the
   * 1970-01-01 anchor (#357).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void getTimeReadsStatementClockValues() throws Exception {
    String sql = "SELECT CURRENT_TIME AS ct, CURRENT_TIMESTAMP AS cts, LOCALTIMESTAMP AS lts, LOCALTIME AS lt";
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
   * Stored offset columns convert at the session displacement, not at their own
   * offset: equal instants stored under different offsets cast to the same TIME,
   * and the typed and plain getters agree under a fixed-offset JVM zone (#357).
   *
   * @throws Exception
   *           if the fixture or the query fails
   */
  @Test
  void storedOffsetColumnsConvertAtTheSessionDisplacement() throws Exception {
    TimeZone previous = TimeZone.getDefault();
    String property = System.getProperty("user.timezone");
    try {
      System.setProperty("user.timezone", "Asia/Tokyo");
      TimeZone.setDefault(TimeZone.getTimeZone("Asia/Tokyo"));
      writeOffsetFixture("01");
      String sql = "SELECT o, e, t, CAST(o AS TIME) AS cast_o, CAST(e AS TIME) AS cast_e,"
          + " CAST(t AS TIME) AS cast_t, CURRENT_TIME AS ct FROM offsets WHERE id = 1";
      try (var connection = connection();
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        assertTrue(result.next());
        ZoneOffset session = ((OffsetTime) result.getObject("ct")).getOffset();
        Instant stored = ((OffsetDateTime) result.getObject("o")).toInstant();
        Time expected = jdbcTime(stored.atOffset(session).toLocalTime());
        assertEquals(expected, result.getTime("cast_o"));
        assertEquals(expected, result.getTime("cast_e"),
            "equal instants stored under different offsets cast to the same TIME");
        assertEquals(expected, result.getObject("cast_o", Time.class));
        assertEquals(expected, result.getTime("o"), "getTime converts at the session displacement");
        Time fromOffsetTime = jdbcTime(OffsetTime.parse("10:00:00Z").withOffsetSameInstant(session).toLocalTime());
        assertEquals(fromOffsetTime, result.getTime("cast_t"));
        assertEquals(fromOffsetTime, result.getTime("t"));
        assertEquals(fromOffsetTime, result.getObject("cast_t", Time.class));
      }
    } finally {
      restoreZone(previous, property);
    }
  }

  /**
   * The three TIME conversion paths agree on a stored offset timestamp in a
   * daylight-saving zone: CAST, the typed getter, and the plain getter all
   * convert at the displacement captured at execution. The fixture month is
   * chosen so the stored instant falls under the opposite daylight-saving offset,
   * so the JVM-zone rendering of the instant would differ from the session
   * displacement (#357).
   *
   * @throws Exception
   *           if the fixture or the query fails
   */
  @Test
  void storedOffsetColumnsAgreeInADaylightSavingZone() throws Exception {
    TimeZone previous = TimeZone.getDefault();
    String property = System.getProperty("user.timezone");
    try {
      System.setProperty("user.timezone", "Europe/Stockholm");
      TimeZone.setDefault(TimeZone.getTimeZone("Europe/Stockholm"));
      boolean summer = ZoneId.systemDefault().getRules().isDaylightSavings(Instant.now());
      writeOffsetFixture(summer ? "01" : "07");
      String sql = "SELECT o, CAST(o AS TIME) AS cast_o, CURRENT_TIME AS ct FROM offsets WHERE id = 1";
      try (var connection = connection();
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        assertTrue(result.next());
        ZoneOffset session = ((OffsetTime) result.getObject("ct")).getOffset();
        Instant stored = ((OffsetDateTime) result.getObject("o")).toInstant();
        Time expected = jdbcTime(stored.atOffset(session).toLocalTime());
        Time instantZoneRendering = jdbcTime(stored.atZone(ZoneId.of("Europe/Stockholm")).toLocalTime());
        assertNotEquals(instantZoneRendering, expected,
            "the fixture instant falls under the opposite daylight-saving offset");
        assertEquals(expected, result.getTime("cast_o"));
        assertEquals(expected, result.getObject("cast_o", Time.class));
        assertEquals(expected, result.getTime("o"),
            "getTime converts at the session displacement like CAST in a daylight-saving zone");
      }
    } finally {
      restoreZone(previous, property);
    }
  }

  /**
   * The getTime conversions run under the owning execution's datetime snapshot:
   * changing the JVM default zone between execution and reading does not shift
   * the session displacement used for an offset time or timestamp (#357).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void getTimeUsesTheStatementDisplacementAfterTheZoneChanges() throws Exception {
    TimeZone previous = TimeZone.getDefault();
    String property = System.getProperty("user.timezone");
    try {
      System.setProperty("user.timezone", "Asia/Tokyo");
      TimeZone.setDefault(TimeZone.getTimeZone("Asia/Tokyo"));
      try (var connection = connection();
          var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT CURRENT_TIME AS ct, CURRENT_TIMESTAMP AS cts")) {
        assertTrue(result.next());
        OffsetTime currentTime = (OffsetTime) result.getObject("ct");
        OffsetDateTime currentTimestamp = (OffsetDateTime) result.getObject("cts");
        TimeZone.setDefault(TimeZone.getTimeZone("Europe/Stockholm"));
        Time expected = jdbcTime(currentTime.toLocalTime());
        Time expectedTimestamp = jdbcTime(currentTimestamp.toLocalTime());
        assertEquals(expected, result.getTime("ct"),
            "the conversion uses the displacement captured at statement execution");
        assertEquals(expected, result.getObject("ct", Time.class));
        assertEquals(expectedTimestamp, result.getTime("cts"), "an offset timestamp converts under the same snapshot");
        assertEquals(expectedTimestamp, result.getObject("cts", Time.class));
      }
    } finally {
      restoreZone(previous, property);
    }
  }

  /**
   * The Calendar overload reads the statement clock values like the plain getter:
   * a calendar in a non-default zone leaves the offset CURRENT_TIME unchanged
   * because it bypasses the re-anchoring, while the zone-less LOCALTIMESTAMP
   * re-anchors at midnight of the calendar's zone and keeps its clock fields
   * (#357).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void calendarGettersReadStatementClockValues() throws Exception {
    TimeZone previous = TimeZone.getDefault();
    String property = System.getProperty("user.timezone");
    try {
      System.setProperty("user.timezone", "UTC");
      TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
      Calendar kiritimati = Calendar.getInstance(TimeZone.getTimeZone("Pacific/Kiritimati"));
      String sql = "SELECT CURRENT_TIME AS ct, LOCALTIMESTAMP AS lts";
      try (var connection = connection();
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        assertTrue(result.next());
        assertEquals(result.getTime("ct"), result.getTime("ct", kiritimati),
            "a value carrying its own time zone bypasses the calendar");
        Time plain = result.getTime("lts");
        Time shifted = result.getTime("lts", kiritimati);
        assertNotEquals(plain, shifted, "a zone-less value re-anchors in the calendar's zone");
        LocalDateTime localTimestamp = (LocalDateTime) result.getObject("lts");
        Calendar readBack = Calendar.getInstance(kiritimati.getTimeZone());
        readBack.setTimeInMillis(shifted.getTime());
        assertEquals(localTimestamp.getHour(), readBack.get(Calendar.HOUR_OF_DAY));
        assertEquals(localTimestamp.getMinute(), readBack.get(Calendar.MINUTE));
        assertEquals(localTimestamp.getSecond(), readBack.get(Calendar.SECOND));
        assertEquals(localTimestamp.getNano() / 1_000_000, readBack.get(Calendar.MILLISECOND));
      }
    } finally {
      restoreZone(previous, property);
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
