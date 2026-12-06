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

      Time literalTime = result.getTime(3);
      Time adjustedLiteralTime = result.getTime("the_time", cal);
      assertNotNull(adjustedLiteralTime, "getTime(String, Calendar) must not return null for a non-NULL value");
      LocalTime expectedLiteralTime = LocalTime.of(10, 20, 30, 500_000_000);
      assertEquals(expectedLiteralTime,
          Instant.ofEpochMilli(literalTime.getTime()).atZone(ZoneId.systemDefault()).toLocalTime());
      assertEquals(expectedLiteralTime, Instant.ofEpochMilli(adjustedLiteralTime.getTime()).atZone(zone).toLocalTime());

      Time storedTime = result.getTime(4);
      Time adjustedStoredTime = result.getTime(4, cal);
      assertNotNull(adjustedStoredTime, "getTime(int, Calendar) must not return null for a non-NULL value");
      LocalTime expectedStoredTime = LocalTime.of(10, 20, 30);
      assertEquals(expectedStoredTime,
          Instant.ofEpochMilli(storedTime.getTime()).atZone(ZoneId.systemDefault()).toLocalTime());
      assertEquals(expectedStoredTime, Instant.ofEpochMilli(adjustedStoredTime.getTime()).atZone(zone).toLocalTime());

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
