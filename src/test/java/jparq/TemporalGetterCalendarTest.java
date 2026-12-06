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
import java.util.GregorianCalendar;
import java.util.Locale;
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
   * Dates before the Gregorian cutover, before standardized zone offsets and in
   * the BC era still match the plain getters with a null or default-time-zone
   * calendar, because the adjusted values are built through the legacy calendar
   * classes rather than java.time (#356). The default time zone is pinned to
   * Europe/Stockholm so the local-mean-time drift of a java.time-based
   * construction fails on any build agent, not only on ones whose pre-1900 offset
   * is not a whole hour.
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void historicalValuesMatchPlainGetters() throws Exception {
    String sql = "SELECT DATE '1500-01-01' AS d1500, DATE '1800-06-01' AS d1800,"
        + " TIMESTAMP '1500-01-01 10:00:00' AS ts1500, TIMESTAMP '1800-06-01 10:00:00' AS ts1800,"
        + " DATE '0001-01-01' - INTERVAL '1' DAY AS d_bc, TIMESTAMP '0001-01-01 10:00:00' - INTERVAL '1' DAY AS ts_bc";
    TimeZone originalZone = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("Europe/Stockholm"));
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
        Date plainBc = result.getDate(5);
        assertEquals(plainBc.getTime(), result.getDate("d_bc", null).getTime(),
            "a BC date must not lose its era and shift a year forward");
        assertEquals(plainBc.getTime(), result.getDate(5, defaultCal).getTime());
        Timestamp plainTsBc = result.getTimestamp(6);
        assertEquals(plainTsBc.getTime(), result.getTimestamp(6, null).getTime(),
            "a BC timestamp must not lose its era and shift a year forward");
        assertEquals(plainTsBc.getTime(), result.getTimestamp("ts_bc", defaultCal).getTime());

        Calendar lens = Calendar.getInstance();
        lens.setTime(result.getDate(1, null));
        assertEquals(1500, lens.get(Calendar.YEAR));
        assertEquals(Calendar.JANUARY, lens.get(Calendar.MONTH));
        assertEquals(1, lens.get(Calendar.DAY_OF_MONTH));
        lens.setTime(result.getTimestamp(3, null));
        assertEquals(1500, lens.get(Calendar.YEAR));
        assertEquals(10, lens.get(Calendar.HOUR_OF_DAY));
        lens.setTime(result.getDate(5, null));
        assertEquals(GregorianCalendar.BC, lens.get(Calendar.ERA), "the BC era must survive the re-anchoring");
        assertEquals(1, lens.get(Calendar.YEAR));

        Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        utc.setTime(result.getDate(1, utc));
        assertEquals(1500, utc.get(Calendar.YEAR),
            "a UTC calendar must keep 1500-01-01 instead of reading 1499-12-23 through the legacy lens");
        assertEquals(Calendar.JANUARY, utc.get(Calendar.MONTH));
        assertEquals(1, utc.get(Calendar.DAY_OF_MONTH));
      }
    } finally {
      TimeZone.setDefault(originalZone);
    }
  }

  /**
   * The calendar argument only supplies its time zone: a Buddhist or Japanese
   * Imperial calendar in UTC produces the same Gregorian-UTC millisecond values
   * as a Gregorian calendar in UTC, instead of reading the Gregorian field values
   * in the caller's calendar system (#356).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void nonGregorianCalendarsUseOnlyTheTimeZone() throws Exception {
    Calendar gregorianUtc = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
    Calendar buddhistUtc = Calendar.getInstance(TimeZone.getTimeZone("UTC"), Locale.forLanguageTag("th-TH"));
    Calendar japaneseUtc = Calendar.getInstance(TimeZone.getTimeZone("UTC"),
        Locale.forLanguageTag("ja-JP-u-ca-japanese"));
    String sql = "SELECT DATE '2024-01-01' AS the_date, TIME '10:00:00' AS the_time,"
        + " TIMESTAMP '2024-01-01 10:00:00' AS the_ts";
    long expectedDate = Instant.parse("2024-01-01T00:00:00Z").toEpochMilli();
    long expectedTime = Instant.parse("1970-01-01T10:00:00Z").toEpochMilli();
    long expectedTs = Instant.parse("2024-01-01T10:00:00Z").toEpochMilli();
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals(expectedDate, result.getDate(1, gregorianUtc).getTime());
      assertEquals(expectedDate, result.getDate(1, buddhistUtc).getTime(),
          "a Buddhist calendar must only supply its time zone, not its calendar system");
      assertEquals(expectedDate, result.getDate(1, japaneseUtc).getTime(),
          "a Japanese Imperial calendar must only supply its time zone, not its calendar system");
      assertEquals(expectedTime, result.getTime(2, gregorianUtc).getTime());
      assertEquals(expectedTime, result.getTime(2, buddhistUtc).getTime());
      assertEquals(expectedTime, result.getTime(2, japaneseUtc).getTime());
      assertEquals(expectedTs, result.getTimestamp(3, gregorianUtc).getTime());
      assertEquals(expectedTs, result.getTimestamp(3, buddhistUtc).getTime());
      assertEquals(expectedTs, result.getTimestamp(3, japaneseUtc).getTime());
    }
  }

  /**
   * The date getters anchor at midnight in the calendar's zone even for columns
   * that carry a time of day: a TIMESTAMP column contributes only its calendar
   * date, so getDate never returns a non-zero time component, both in the
   * calendar's zone and in the JVM default zone for a null calendar (#356, see
   * also #655 for the plain getter).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void dateGetterAnchorsTimestampColumnsAtMidnight() throws Exception {
    Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
    Calendar tokyo = Calendar.getInstance(TimeZone.getTimeZone("Asia/Tokyo"));
    String sql = "SELECT TIMESTAMP '2024-01-01 10:00:00' AS the_ts, DATE '2024-01-01' AS the_date";
    long expectedUtcMidnight = Instant.parse("2024-01-01T00:00:00Z").toEpochMilli();
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals(expectedUtcMidnight, result.getDate(1, utc).getTime(),
          "getDate must drop the time of day of a TIMESTAMP column");
      assertEquals(expectedUtcMidnight, result.getDate("the_ts", utc).getTime());
      assertEquals(Instant.parse("2023-12-31T15:00:00Z").toEpochMilli(), result.getDate(1, tokyo).getTime(),
          "the calendar date is anchored at midnight in the calendar's zone");
      Date nullCalendarTs = result.getDate(1, null);
      ZoneId systemZone = ZoneId.systemDefault();
      assertEquals(LocalDate.of(2024, 1, 1),
          Instant.ofEpochMilli(nullCalendarTs.getTime()).atZone(systemZone).toLocalDate());
      assertEquals(LocalTime.MIDNIGHT, Instant.ofEpochMilli(nullCalendarTs.getTime()).atZone(systemZone).toLocalTime(),
          "a null calendar anchors at midnight in the JVM default zone");
      assertEquals(expectedUtcMidnight, result.getDate(2, utc).getTime(),
          "a DATE column is anchored at midnight in the calendar's zone");
      Date plainDate = result.getDate(2);
      assertEquals(plainDate.getTime(), result.getDate(2, Calendar.getInstance()).getTime(),
          "a default-time-zone calendar keeps the plain-getter value of a DATE column");
    }
  }

  /**
   * A strict (non-lenient) calendar does not raise an unchecked exception for a
   * wall-clock time inside a DST gap: only the calendar's time zone is applied,
   * so the result stays lenient and shifts the skipped time forward like the
   * plain legacy calendar classes do (#356).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void strictCalendarDoesNotThrowInDstGap() throws Exception {
    Calendar lenientNy = Calendar.getInstance(TimeZone.getTimeZone("America/New_York"));
    Calendar strictNy = Calendar.getInstance(TimeZone.getTimeZone("America/New_York"));
    strictNy.setLenient(false);
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT TIMESTAMP '2024-03-10 02:30:00' AS gap_ts")) {
      assertTrue(result.next());
      Timestamp lenient = result.getTimestamp(1, lenientNy);
      Timestamp strict = result.getTimestamp(1, strictNy);
      assertNotNull(lenient);
      assertNotNull(strict, "a strict calendar must not raise an unchecked exception in a DST gap");
      assertEquals(lenient, strict);
      assertEquals(Instant.parse("2024-03-10T07:30:00Z").toEpochMilli(), strict.getTime(),
          "the skipped 02:30 shifts forward to 03:30 EDT");
    }
  }

  /**
   * A wall-clock time that occurs twice during a DST fall-back transition
   * resolves to the later instant in standard time, the choice the legacy
   * calendar classes make (#356).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void dstOverlapResolvesToTheLaterInstant() throws Exception {
    Calendar ny = Calendar.getInstance(TimeZone.getTimeZone("America/New_York"));
    try (var connection = connection();
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT TIMESTAMP '2024-11-03 01:30:00' AS overlap_ts")) {
      assertTrue(result.next());
      Timestamp overlap = result.getTimestamp(1, ny);
      assertNotNull(overlap);
      assertEquals(Instant.parse("2024-11-03T06:30:00Z").toEpochMilli(), overlap.getTime(),
          "the ambiguous 01:30 resolves to EST (06:30Z), not to EDT (05:30Z)");
    }
  }

  /**
   * A null calendar does not pick up the calendar system of the default locale:
   * under a Buddhist-locale default it still builds Gregorian fields, matching
   * the plain getter (#356).
   *
   * @throws Exception
   *           if the query fails
   */
  @Test
  void nullCalendarIgnoresNonGregorianDefaultLocale() throws Exception {
    Locale originalFormat = Locale.getDefault(Locale.Category.FORMAT);
    try {
      Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag("th-TH"));
      assertNotEquals(GregorianCalendar.class, Calendar.getInstance().getClass(),
          "the test premise requires a non-Gregorian default calendar under a th-TH locale");
      try (var connection = connection();
          var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT TIMESTAMP '2024-01-01 10:00:00' AS the_ts")) {
        assertTrue(result.next());
        Timestamp plain = result.getTimestamp(1);
        assertEquals(plain, result.getTimestamp(1, null),
            "a null calendar must not pick up the locale's Buddhist calendar system");
      }
    } finally {
      Locale.setDefault(Locale.Category.FORMAT, originalFormat);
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
