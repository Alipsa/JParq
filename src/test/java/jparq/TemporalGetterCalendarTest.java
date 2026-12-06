package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Calendar;
import java.util.Properties;
import java.util.TimeZone;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.JParqConnection;

/**
 * Verifies that the Calendar overloads of getDate, getTime and getTimestamp
 * construct the millisecond value in the supplied calendar's time zone instead
 * of silently returning null for non-NULL values (#356).
 */
class TemporalGetterCalendarTest {
  @TempDir
  Path directory;

  private static final Date DATE = Date.valueOf("2024-01-01");
  private static final Time TIME = Time.valueOf("10:20:30");
  private static final Timestamp TIMESTAMP = Timestamp.valueOf("2024-01-01 10:20:30.123456");
  private static final byte[] BYTES = {
      0, 65, (byte) 255
  };
  private static final String QUERY = "SELECT DATE '2024-01-01' AS the_date, d AS stored_date,"
      + " TIME '10:20:30.500' AS the_time, t AS stored_time,"
      + " TIMESTAMP '2024-01-01 10:20:30.123456' AS the_ts, ts AS stored_ts" + " FROM typed WHERE id = 1";

  /**
   * Writes the typed fixture rows with ids 1 to 3; row 3 keeps the nullable
   * columns null and row 1 holds the binary, date, time and timestamp values.
   *
   * @throws Exception
   *           if the fixture cannot be written
   */
  @BeforeEach
  void createFixture() throws Exception {
    Schema binary = Schema.create(Schema.Type.BYTES);
    binary.addProp("jparq.binary", true);
    Schema schema = SchemaBuilder.record("typed").fields().requiredInt("id").name("b")
        .type(Schema.createUnion(Schema.create(Schema.Type.NULL), binary)).noDefault().name("d")
        .type(Schema.createUnion(Schema.create(Schema.Type.NULL),
            LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT))))
        .noDefault().name("t")
        .type(Schema.createUnion(Schema.create(Schema.Type.NULL),
            LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT))))
        .noDefault().name("ts").type(Schema.createUnion(Schema.create(Schema.Type.NULL),
            LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG))))
        .noDefault().endRecord();
    var file = new org.apache.hadoop.fs.Path(directory.resolve("typed.parquet").toUri());
    try (
        var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(file, new Configuration(false)))
            .withSchema(schema).withConf(new Configuration(false)).build()) {
      for (int id = 1; id <= 3; id++) {
        var row = new GenericData.Record(schema);
        row.put("id", id);
        if (id < 3) {
          row.put("b", ByteBuffer.wrap(id == 1 ? BYTES : new byte[]{
              66
          }));
          row.put("d", (int) DATE.toLocalDate().toEpochDay() + id - 1);
          row.put("t", (int) (TIME.toLocalTime().toNanoOfDay() / 1_000_000) + (id - 1) * 1000);
          row.put("ts",
              TIMESTAMP.toInstant().getEpochSecond() * 1_000_000 + TIMESTAMP.getNanos() / 1000 + (id - 1) * 1_000_000);
        }
        writer.write(row);
      }
    }
  }

  /**
   * The Calendar overloads return the stored values instead of null and preserve
   * the SQL fields when rendered in the calendar's time zone, for both literal
   * and stored temporal columns and by index and by label (#356).
   *
   * @param zoneId
   *          the time zone of the calendar under test
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "UTC", "America/New_York", "Asia/Tokyo", "Europe/Stockholm"
  })
  void calendarOverloadsPreserveTemporalFields(String zoneId) throws Exception {
    ZoneId zone = ZoneId.of(zoneId);
    Calendar cal = Calendar.getInstance(TimeZone.getTimeZone(zoneId));
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery(QUERY)) {
      assertTrue(result.next());

      LocalDate expectedDate = LocalDate.of(2024, 1, 1);
      Date literalDate = result.getDate(1);
      Date adjustedLiteralDate = result.getDate("the_date", cal);
      assertNotNull(adjustedLiteralDate, "getDate(String, Calendar) must not return null for a non-NULL value");
      assertEquals(expectedDate, literalDate.toLocalDate());
      assertEquals(expectedDate, Instant.ofEpochMilli(adjustedLiteralDate.getTime()).atZone(zone).toLocalDate());

      Date storedDate = result.getDate(2);
      Date adjustedStoredDate = result.getDate(2, cal);
      assertNotNull(adjustedStoredDate, "getDate(int, Calendar) must not return null for a non-NULL value");
      assertEquals(expectedDate, storedDate.toLocalDate());
      assertEquals(expectedDate, Instant.ofEpochMilli(adjustedStoredDate.getTime()).atZone(zone).toLocalDate());

      Calendar lens = Calendar.getInstance(TimeZone.getTimeZone(zoneId));
      lens.setTime(adjustedLiteralDate);
      assertEquals(2024, lens.get(Calendar.YEAR));
      assertEquals(Calendar.JANUARY, lens.get(Calendar.MONTH));
      assertEquals(1, lens.get(Calendar.DAY_OF_MONTH));

      Time literalTime = result.getTime(3);
      Time adjustedLiteralTime = result.getTime("the_time", cal);
      assertNotNull(adjustedLiteralTime, "getTime(String, Calendar) must not return null for a non-NULL value");
      LocalTime expectedLiteralTime = LocalTime.of(10, 20, 30, 500_000_000);
      assertEquals(expectedLiteralTime,
          Instant.ofEpochMilli(literalTime.getTime()).atZone(ZoneId.systemDefault()).toLocalTime());
      assertEquals(expectedLiteralTime, Instant.ofEpochMilli(adjustedLiteralTime.getTime()).atZone(zone).toLocalTime());
      assertEquals(LocalDate.EPOCH, Instant.ofEpochMilli(adjustedLiteralTime.getTime()).atZone(zone).toLocalDate(),
          "adjusted times keep the 1970-01-01 anchor in the calendar's zone");

      Time storedTime = result.getTime(4);
      Time adjustedStoredTime = result.getTime(4, cal);
      assertNotNull(adjustedStoredTime, "getTime(int, Calendar) must not return null for a non-NULL value");
      LocalTime expectedStoredTime = LocalTime.of(10, 20, 30);
      assertEquals(expectedStoredTime,
          Instant.ofEpochMilli(storedTime.getTime()).atZone(ZoneId.systemDefault()).toLocalTime());
      assertEquals(expectedStoredTime, Instant.ofEpochMilli(adjustedStoredTime.getTime()).atZone(zone).toLocalTime());
      assertEquals(LocalDate.EPOCH, Instant.ofEpochMilli(adjustedStoredTime.getTime()).atZone(zone).toLocalDate(),
          "adjusted times keep the 1970-01-01 anchor in the calendar's zone");

      Timestamp literalTs = result.getTimestamp(5);
      Timestamp adjustedLiteralTs = result.getTimestamp("the_ts", cal);
      assertNotNull(adjustedLiteralTs, "getTimestamp(String, Calendar) must not return null for a non-NULL value");
      LocalDateTime expectedTs = LocalDateTime.of(2024, 1, 1, 10, 20, 30, 123_456_000);
      assertEquals(expectedTs, literalTs.toLocalDateTime());
      assertEquals(expectedTs, adjustedLiteralTs.toInstant().atZone(zone).toLocalDateTime());

      Timestamp storedTs = result.getTimestamp(6);
      Timestamp adjustedStoredTs = result.getTimestamp(6, cal);
      assertNotNull(adjustedStoredTs, "getTimestamp(int, Calendar) must not return null for a non-NULL value");
      assertEquals(expectedTs, storedTs.toLocalDateTime());
      assertEquals(expectedTs, adjustedStoredTs.toInstant().atZone(zone).toLocalDateTime());

      lens.setTime(adjustedLiteralTs);
      assertEquals(2024, lens.get(Calendar.YEAR));
      assertEquals(10, lens.get(Calendar.HOUR_OF_DAY));
      assertEquals(20, lens.get(Calendar.MINUTE));
      assertEquals(30, lens.get(Calendar.SECOND));
    }
  }

  /**
   * TIMESTAMP WITH TIME ZONE and TIME WITH TIME ZONE values already carry a time
   * zone, so the Calendar overloads return them unchanged instead of shifting the
   * point in time: the JDBC specification applies the calendar only when the
   * underlying value stores no time zone information (#356).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void offsetTemporalValuesIgnoreCalendar() throws Exception {
    Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
    Calendar tokyo = Calendar.getInstance(TimeZone.getTimeZone("Asia/Tokyo"));
    String sql = "SELECT CAST(TIMESTAMP '2024-01-01 10:20:30.123456' AS TIMESTAMP WITH TIME ZONE) AS the_tstz,"
        + " CAST(TIME '10:20:30.500' AS TIME WITH TIME ZONE) AS the_timetz";
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      Timestamp plainTs = result.getTimestamp(1);
      assertNotNull(plainTs);
      assertEquals(plainTs, result.getTimestamp("the_tstz", utc),
          "the calendar must not shift a TIMESTAMP WITH TIME ZONE value");
      assertEquals(plainTs, result.getTimestamp(1, tokyo));
      Date plainDate = result.getDate(1);
      assertNotNull(plainDate);
      assertEquals(plainDate, result.getDate(1, utc));
      assertEquals(plainDate, result.getDate("the_tstz", tokyo));
      Time plainTime = result.getTime(2);
      assertNotNull(plainTime);
      assertEquals(plainTime, result.getTime("the_timetz", utc),
          "the calendar must not shift a TIME WITH TIME ZONE value");
      assertEquals(plainTime, result.getTime(2, tokyo));
    }
  }

  /**
   * Dates before the Gregorian cutover and before standardized zone offsets still
   * match the plain getters with a null or default-time-zone calendar, because
   * the adjusted values are built through the legacy calendar classes rather than
   * java.time (#356).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void historicalValuesMatchPlainGetters() throws Exception {
    String sql = "SELECT DATE '1500-01-01' AS d1500, DATE '1800-06-01' AS d1800,"
        + " TIMESTAMP '1500-01-01 10:00:00' AS ts1500, TIMESTAMP '1800-06-01 10:00:00' AS ts1800";
    Calendar defaultCal = Calendar.getInstance();
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      Date plain1500 = result.getDate(1);
      Date plain1800 = result.getDate(2);
      assertEquals(plain1500, result.getDate("d1500", null));
      assertEquals(plain1500, result.getDate(1, defaultCal));
      assertEquals(plain1800, result.getDate(2, null));
      assertEquals(plain1800, result.getDate("d1800", defaultCal));
      Timestamp plainTs1500 = result.getTimestamp(3);
      assertEquals(plainTs1500, result.getTimestamp(3, null));
      assertEquals(plainTs1500, result.getTimestamp("ts1500", defaultCal));
      Timestamp plainTs1800 = result.getTimestamp(4);
      assertEquals(plainTs1800, result.getTimestamp(4, null));
      assertEquals(plainTs1800, result.getTimestamp("ts1800", defaultCal));

      Calendar lens = Calendar.getInstance();
      lens.setTime(result.getDate(1, null));
      assertEquals(1500, lens.get(Calendar.YEAR));
      assertEquals(Calendar.JANUARY, lens.get(Calendar.MONTH));
      assertEquals(1, lens.get(Calendar.DAY_OF_MONTH));
      lens.setTime(result.getTimestamp(3, null));
      assertEquals(1500, lens.get(Calendar.YEAR));
      assertEquals(10, lens.get(Calendar.HOUR_OF_DAY));

      Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
      utc.setTime(result.getDate(1, utc));
      assertEquals(1500, utc.get(Calendar.YEAR),
          "a UTC calendar must keep 1500-01-01 instead of reading 1499-12-23 through the legacy lens");
      assertEquals(Calendar.JANUARY, utc.get(Calendar.MONTH));
      assertEquals(1, utc.get(Calendar.DAY_OF_MONTH));
    }
  }

  /**
   * A null calendar and a default-time-zone calendar construct the same
   * millisecond values as the plain getters (#356).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void nullAndDefaultCalendarsMatchPlainGetters() throws Exception {
    Calendar defaultCal = Calendar.getInstance();
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery(QUERY)) {
      assertTrue(result.next());
      Date plainDate = result.getDate(1);
      assertEquals(plainDate.getTime(), result.getDate(1, null).getTime());
      assertEquals(plainDate, result.getDate(1, defaultCal));
      Time plainTime = result.getTime(3);
      assertEquals(plainTime.getTime(), result.getTime(3, null).getTime());
      assertEquals(plainTime, result.getTime(3, defaultCal));
      Timestamp plainTs = result.getTimestamp(5);
      assertEquals(plainTs, result.getTimestamp(5, null));
      assertEquals(plainTs, result.getTimestamp(5, defaultCal));
    }
  }

  /**
   * SQL NULL values still return null through every Calendar overload (#356).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void sqlNullReturnsNullWithCalendar() throws Exception {
    Calendar cal = Calendar.getInstance(TimeZone.getTimeZone("Asia/Tokyo"));
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT d, t, ts FROM typed WHERE id = 3")) {
      assertTrue(result.next());
      assertNull(result.getDate(1, cal));
      assertNull(result.getDate("d", cal));
      assertNull(result.getTime(2, cal));
      assertNull(result.getTime("t", cal));
      assertNull(result.getTimestamp(3, cal));
      assertNull(result.getTimestamp("ts", cal));
    }
  }

  /**
   * The issue reproduction: getTime with a Calendar returns the literal time
   * instead of null (#356).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void issueReproductionReturnsTimeWithCalendar() throws Exception {
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT TIME '10:00:00'")) {
      assertTrue(result.next());
      Time plain = result.getTime(1);
      Time withCalendar = result.getTime(1, Calendar.getInstance());
      assertNotNull(plain);
      assertNotNull(withCalendar, "the Calendar overload must not return null (#356)");
      assertEquals(plain, withCalendar);
    }
  }

  /**
   * Opens a connection with the default optimizer settings.
   *
   * @return the test connection
   * @throws SQLException
   *           if the connection cannot be opened
   */
  private JParqConnection connection() throws SQLException {
    return new JParqConnection("jdbc:jparq:" + directory, new Properties());
  }
}
