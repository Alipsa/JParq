package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLDataException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.JParqResultSet;
import se.alipsa.jparq.helper.TemporalInterval;

/** Checks stored TIME precision, relational operations, and data errors. */
class TimePrecisionTest {
  @TempDir
  Path directory;

  /**
   * Writes both TIME logical types with deliberately unordered fractions.
   *
   * @throws Exception
   *           if a fixture cannot be written
   */
  @BeforeEach
  void createFixture() throws Exception {
    write("clocks",
        SchemaBuilder.record("clocks").fields().requiredInt("id").name("t")
            .type(LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT))).noDefault().name("u")
            .type(LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG))).noDefault().endRecord(),
        List.of(List.of(1, 36_000_000, 36_000_000_999L), List.of(2, 36_000_500, 36_000_500_999L),
            List.of(3, 36_000_250, 36_000_250_999L)));
    Schema timestamps = SchemaBuilder.record("dated").fields().requiredInt("id").requiredString("s").name("ts")
        .type(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG))).noDefault().endRecord();
    List<List<?>> rows = new ArrayList<>();
    int id = 1;
    for (String date : List.of("2024-01-01", "2024-06-01", "2025-01-01")) {
      Timestamp timestamp = Timestamp.valueOf(date + " 10:00:00.500999");
      String text = id == 1 ? "2024-01-02 00:00:00.123456" : "2024-01-02 00:00:00.123456789";
      rows.add(List.of(id++, text, timestamp.toInstant().getEpochSecond() * 1_000_000 + timestamp.getNanos() / 1000));
    }
    write("dated", timestamps, rows);
    LocalDateTime local = LocalDateTime.of(2024, 1, 1, 10, 0, 0, 123456789);
    Instant instant = local.atZone(java.time.ZoneId.systemDefault()).toInstant();
    long nanos = instant.getEpochSecond() * 1_000_000_000L + instant.getNano();
    long micros = instant.getEpochSecond() * 1_000_000L + instant.getNano() / 1000;
    long localMicros = local.toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L + 123456;
    long localMillis = local.toEpochSecond(java.time.ZoneOffset.UTC) * 1000 + 123;
    write("precision", SchemaBuilder.record("precision").fields().requiredInt("id").name("tn")
        .type(LogicalTypes.timestampNanos().addToSchema(Schema.create(Schema.Type.LONG))).noDefault().name("tm")
        .type(LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG))).noDefault().name("tu")
        .type(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG))).noDefault().name("lt")
        .type(LogicalTypes.localTimestampMicros().addToSchema(Schema.create(Schema.Type.LONG))).noDefault().name("lm")
        .type(LogicalTypes.localTimestampMillis().addToSchema(Schema.create(Schema.Type.LONG))).noDefault().endRecord(),
        List.of(List.of(1, nanos, instant.toEpochMilli(), micros, localMicros, localMillis),
            List.of(2, nanos, instant.toEpochMilli(), micros, localMicros, localMillis)));
  }

  /**
   * Applies timestamp precision consistently across supported target spellings.
   *
   * @param target
   *          timestamp cast target
   * @param precision
   *          expected fractional-second precision
   * @throws Exception
   *           if a query fails
   */
  @ParameterizedTest
  @CsvSource({
      "TIMESTAMP,6", "TIMESTAMP WITHOUT TIME ZONE,6", "TIMESTAMP WITH TIME ZONE,6", "DATETIME,6",
      "TIMESTAMP(0) WITHOUT TIME ZONE,0", "TIMESTAMP(3) WITHOUT TIME ZONE,3", "TIMESTAMP(9) WITHOUT TIME ZONE,9"
  })
  void timestampTargetSpellingsKeepFractionalPrecision(String target, int precision) throws Exception {
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (int id : List.of(1, 2)) {
        int sourceNanos = id == 1 ? 123456000 : 123456789;
        int unit = (int) Math.pow(10, 9 - precision);
        int expectedNanos = sourceNanos / unit * unit;
        String query = "SELECT CAST(s AS " + target + ") AS x FROM dated WHERE id = " + id;
        try (var result = statement.executeQuery(query)) {
          assertTrue(result.next(), query);
          assertEquals(expectedNanos, result.getTimestamp(1).getNanos(), query);
          if (target.equals("TIMESTAMP WITH TIME ZONE")) {
            var offset = assertInstanceOf(java.time.OffsetDateTime.class, result.getObject(1));
            assertEquals(expectedNanos, offset.getNano(), query);
            assertEquals(offset.toInstant(), result.getTimestamp(1).toInstant(), query);
          } else {
            assertEquals(expectedNanos, assertInstanceOf(Timestamp.class, result.getObject(1)).getNanos(), query);
          }
          assertFalse(result.next(), query);
        }
        String difference = "SELECT CAST(s AS " + target
            + ") - TIMESTAMP '2024-01-01 00:00:00' AS x FROM dated WHERE id = " + id;
        for (String sql : List.of(difference, "SELECT x FROM (" + difference + ") q")) {
          try (var result = statement.executeQuery(sql)) {
            assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1), difference);
            assertTrue(result.next(), difference);
            TemporalInterval interval = assertInstanceOf(TemporalInterval.class, result.getObject(1));
            assertEquals(expectedNanos, interval.duration().getNano(), difference);
            assertEquals(precision, interval.fractionalPrecision(), difference);
            assertEquals(interval.toString(), result.getString(1), difference);
          }
        }
      }
      try (var result = statement.executeQuery(
          "SELECT CAST(s AS " + target + ") - TIMESTAMP '2024-01-01 00:00:00' AS x FROM dated WHERE id > 5")) {
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Applies offset CAST precision to temporal operands without shifting instants.
   *
   * @param precision
   *          declared fractional digits
   * @throws Exception
   *           if querying fails
   */
  @ParameterizedTest
  @ValueSource(ints = {
      0, 3, 6, 9
  })
  void offsetCastsApplyPrecisionToTemporalSources(int precision) throws Exception {
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String operand : List.of("TIMESTAMP '2024-01-02 00:00:00.123456789'", "ts")) {
        String suffix = operand.equals("ts") ? " FROM dated WHERE id = 1" : "";
        try (var result = statement.executeQuery("SELECT CAST(" + operand + " AS TIMESTAMP(" + precision
            + ") WITH TIME ZONE),CAST(TIME '01:02:03.987' AS TIME(" + precision + ") WITH TIME ZONE)" + suffix)) {
          assertTrue(result.next());
          int unit = (int) Math.pow(10, 9 - precision);
          int sourceNanos = operand.equals("ts") ? 500999000 : 123456789;
          var timestamp = result.getObject(1, java.time.OffsetDateTime.class);
          assertEquals(sourceNanos / unit * unit, timestamp.getNano());
          var time = result.getObject(2, java.time.OffsetTime.class);
          assertEquals(987000000 / unit * unit, time.getNano());
        }
      }
      try (var result = statement.executeQuery("SELECT CAST(TIMESTAMP '2024-01-02 00:00:00.123456789' "
          + "AS TIMESTAMP WITH TIME ZONE),CAST(TIME '01:02:03.987' AS TIME WITH TIME ZONE)")) {
        assertTrue(result.next());
        assertEquals(123456000, result.getObject(1, java.time.OffsetDateTime.class).getNano());
        assertEquals(0, result.getObject(2, java.time.OffsetTime.class).getNano());
      }
    }
  }

  /**
   * Normalizes timestamp casts before comparison, ordering, equality, and
   * hashing.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if a query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void timestampCastsUseOnlyTheClock(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection)) {
      for (String target : List.of("TIME", "TIME(3)")) {
        String cast = "CAST(ts AS " + target + ")";
        int millis = "TIME".equals(target) ? 0 : 500;
        String literal = millis == 0 ? "TIME '10:00:00'" : "TIME '10:00:00.5'";
        assertEquals(List.of(1, 2, 3),
            ids(connection, "SELECT id FROM dated WHERE " + cast + " = " + literal + " ORDER BY id"));
        try (var statement = connection.createStatement();
            var result = statement.executeQuery(
                "SELECT ts, " + cast + ", DENSE_RANK() OVER (ORDER BY " + cast + ") AS r FROM dated ORDER BY id")) {
          for (int id = 1; id <= 3; id++) {
            assertTrue(result.next());
            assertEquals(time(500), result.getTime(1));
            assertEquals(time(millis), assertInstanceOf(Time.class, result.getObject(2)));
            assertEquals(1, result.getInt(3));
          }
          assertFalse(result.next());
        }
        try (var statement = connection.createStatement();
            var result = statement.executeQuery("SELECT DISTINCT " + cast + " FROM dated")) {
          assertTrue(result.next());
          assertEquals(time(millis), result.getObject(1));
          assertFalse(result.next());
        }
        try (var statement = connection.createStatement();
            var result = statement.executeQuery("SELECT " + cast + ", COUNT(*) FROM dated GROUP BY " + cast)) {
          assertTrue(result.next());
          assertEquals(time(millis), result.getObject(1));
          assertEquals(3, result.getInt(2));
          assertFalse(result.next());
        }
      }
    }
  }

  /**
   * Retains milliseconds through interval arithmetic and midnight wraparound.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if a query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void intervalsRetainMilliseconds(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection)) {
      for (String column : List.of("t", "u")) {
        try (var statement = connection.createStatement();
            var result = statement.executeQuery("SELECT " + column + " + INTERVAL '1' HOUR FROM clocks ORDER BY id")) {
          for (int fraction : List.of(0, 500, 250)) {
            assertTrue(result.next());
            Time expected = Time.valueOf("11:00:00");
            expected.setTime(expected.getTime() + fraction);
            assertEquals(expected, assertInstanceOf(Time.class, result.getObject(1)));
          }
          assertFalse(result.next());
        }
        assertEquals(List.of(2),
            ids(connection, "SELECT id FROM clocks WHERE " + column + " + INTERVAL '1' HOUR = TIME '11:00:00.5'"));
        assertEquals(List.of(2),
            ids(connection, "SELECT id FROM clocks WHERE " + column + " - INTERVAL '1' HOUR = TIME '09:00:00.5'"));
      }
      try (var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT TIME '23:59:59.75' + INTERVAL '0.5' SECOND")) {
        assertTrue(result.next());
        Time expected = Time.valueOf("00:00:00");
        expected.setTime(expected.getTime() + 250);
        assertEquals(expected, assertInstanceOf(Time.class, result.getObject(1)));
      }
    }
  }

  /**
   * Exercises getter conversions directly, including LocalTime values currently
   * difficult to produce through SQL because of issue 274.
   *
   * @throws Exception
   *           if reading the result fails
   */
  @Test
  void gettersNormalizeAllSupportedTimeInputs() throws Exception {
    Timestamp timestamp = Timestamp.valueOf("2024-06-01 10:00:00.500999");
    Time dated = new Time(timestamp.getTime());
    List<List<Object>> rows = new ArrayList<>();
    for (Object value : List.of(timestamp, dated, LocalTime.of(10, 0, 0, 500_999_999), "10:00:00.500",
        timestamp.getTime(), (double) timestamp.getTime())) {
      rows.add(List.of(value));
    }
    rows.add(java.util.Collections.singletonList(null));
    try (var result = JParqResultSet.materializedResult("clock", List.of("t"), List.of(Types.TIME), rows)) {
      for (int row = 0; row < rows.size() - 1; row++) {
        assertTrue(result.next());
        assertEquals(time(500), result.getTime(1));
        assertEquals(time(500), result.getTime("t"));
      }
      assertTrue(result.next());
      assertNull(result.getTime(1));
      assertTrue(result.wasNull());
      assertFalse(result.next());
    }
    assertEquals(timestamp.getTime(), dated.getTime(), "Normalization must not mutate an input Time");
  }

  /**
   * Preserves fractions for getters, comparisons, grouping, sets, aggregates,
   * materialized inputs, and window ordering.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if a query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void preservesMilliseconds(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection)) {
      for (String column : List.of("t", "u")) {
        try (var statement = connection.createStatement();
            var result = statement.executeQuery("SELECT " + column + " FROM clocks ORDER BY id")) {
          for (int fraction : List.of(0, 500, 250)) {
            assertTrue(result.next());
            assertEquals(time(fraction), assertInstanceOf(Time.class, result.getObject(1)));
            assertEquals(time(fraction), result.getTime(1));
          }
          assertFalse(result.next());
        }
        assertEquals(List.of(2, 3, 1), ids(connection, "SELECT id FROM clocks ORDER BY " + column + " DESC"));
        for (String condition : List.of(" = TIME '10:00:00'", " = {t '10:00:00'}", " < TIME '10:00:00.25'")) {
          assertEquals(List.of(1), ids(connection, "SELECT id FROM clocks WHERE " + column + condition));
        }
        assertEquals(List.of(1, 2, 3),
            ids(connection, "SELECT id FROM clocks WHERE " + column + " >= TIME '10:00:00' ORDER BY id"));
        assertEquals(List.of(1, 3),
            ids(connection, "SELECT id FROM clocks WHERE " + column + " <= TIME '10:00:00.25' ORDER BY id"));
        assertEquals(List.of(2, 3),
            ids(connection, "SELECT id FROM clocks WHERE " + column + " <> TIME '10:00:00' ORDER BY id"));
        assertEquals(List.of(1, 3), ids(connection,
            "SELECT id FROM clocks WHERE " + column + " BETWEEN TIME '10:00:00' AND TIME '10:00:00.25' ORDER BY id"));
        assertEquals(List.of(1, 2), ids(connection,
            "SELECT id FROM clocks WHERE " + column + " IN (TIME '10:00:00', TIME '10:00:00.5') ORDER BY id"));
        assertEquals(List.of(), ids(connection, "SELECT id FROM clocks WHERE " + column + " > TIME '12:00:00'"));
        assertEquals(List.of(2), ids(connection, "SELECT id FROM clocks WHERE " + column + " = TIME '10:00:00.5'"));
        try (var statement = connection.prepareStatement("SELECT id FROM clocks WHERE " + column + " = ?")) {
          for (Object parameter : List.of(time(500), java.time.LocalTime.of(10, 0, 0, 500_999_999))) {
            if (parameter instanceof Time time) {
              statement.setTime(1, time);
            } else {
              statement.setObject(1, parameter);
            }
            try (var result = statement.executeQuery()) {
              assertTrue(result.next());
              assertEquals(2, result.getInt(1));
              assertFalse(result.next());
            }
          }
        }
        for (String sql : List.of("SELECT DISTINCT " + column + " FROM clocks",
            "SELECT " + column + " FROM clocks GROUP BY " + column,
            "SELECT " + column + " FROM clocks UNION SELECT " + column + " FROM clocks",
            "SELECT DISTINCT x FROM (SELECT " + column + " AS x FROM clocks) d",
            "WITH c AS (SELECT " + column + " AS x FROM clocks) SELECT DISTINCT x FROM c")) {
          List<Time> values = new ArrayList<>();
          try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
            while (result.next()) {
              values.add(assertInstanceOf(Time.class, result.getObject(1)));
            }
          }
          assertEquals(3, values.size(), sql);
          assertTrue(values.containsAll(List.of(time(0), time(250), time(500))), sql);
        }
        try (var statement = connection.createStatement();
            var result = statement.executeQuery("SELECT MIN(" + column + "), MAX(" + column + ") FROM clocks")) {
          assertTrue(result.next());
          assertEquals(time(0), result.getTime(1));
          assertEquals(time(500), result.getTime(2));
        }
        assertEquals(List.of(2, 3, 1), ids(connection,
            "SELECT id, ROW_NUMBER() OVER (ORDER BY " + column + " DESC) AS rn FROM clocks ORDER BY rn"));
      }
      try (var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT CAST(t AS VARCHAR) FROM clocks WHERE id = 1")) {
        assertTrue(result.next());
        // time-millis declares precision 3, so the cast text pads the zero
        // fraction to three digits (issue 374, ISO/IEC 9075-2 6.13 GR 11 d)
        assertEquals("10:00:00.000", result.getString(1));
      }
    }
  }

  /**
   * Rejects invalid stored clock fields through direct and residual projections.
   * With predicate pushdown the equality prunes the invalid row before decoding,
   * so the filtered query returns no rows instead of failing.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if writing a fixture or opening a connection fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void classifiesInvalidStoredTimes(boolean predicate, boolean projection) throws Exception {
    int index = 0;
    for (boolean micros : List.of(false, true)) {
      for (long invalid : micros ? List.of(-1L, 86_400_000_000L, Long.MAX_VALUE) : List.of(-1L, 86_400_000L)) {
        String table = "bad" + index++;
        Schema type = micros
            ? LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG))
            : LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT));
        Object stored = micros ? Long.valueOf(invalid) : (Object) Integer.valueOf((int) invalid);
        write(table, SchemaBuilder.record(table).fields().name("t").type(type).noDefault().endRecord(),
            List.of(List.of(stored)));
        try (var connection = connection(predicate, projection)) {
          for (String suffix : List.of("", " WHERE t = TIME '10:00:00'")) {
            if (predicate && !suffix.isEmpty()) {
              try (var statement = connection.createStatement();
                  var result = statement.executeQuery("SELECT t FROM " + table + suffix)) {
                assertFalse(result.next(), "the pushed-down equality must prune the invalid row");
              }
              continue;
            }
            for (String getter : List.of("object", "time", "string")) {
              var failure = assertThrows(SQLDataException.class, () -> {
                try (var statement = connection.createStatement();
                    var result = statement.executeQuery("SELECT t FROM " + table + suffix)) {
                  assertTrue(result.next());
                  switch (getter) {
                    case "object" -> result.getObject(1);
                    case "time" -> result.getTime(1);
                    case "string" -> result.getString(1);
                    default -> fail("Unknown getter");
                  }
                }
              });
              assertEquals("22008", failure.getSQLState());
              assertTrue(failure.getMessage().contains("TIME"), failure::getMessage);
            }
          }
        }
      }
    }
  }

  /**
   * Keeps invalid stored times raising 22008 when TIME predicates are pushed: the
   * physical predicate admits candidate rows for Java revalidation even when the
   * TIME column is not projected. Only rows the physical predicate excludes
   * outright skip validation, which equality does for out-of-range values.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if writing a fixture or opening a connection fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void invalidStoredTimesStayValidatedWithPushdown(boolean predicate, boolean projection) throws Exception {
    Schema schema = SchemaBuilder.record("mixedclocks").fields().requiredInt("id").name("t")
        .type(LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT))).noDefault().name("u")
        .type(LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG))).noDefault().endRecord();
    write("mixedclocks", schema,
        List.of(List.of(1, 36_000_000, 36_000_000_000L), List.of(2, -1, -1L), List.of(3, 86_400_000, 86_400_000_000L)));
    try (var connection = connection(predicate, projection)) {
      for (String column : List.of("t", "u")) {
        for (String condition : List.of(" < TIME '10:00:00'", " > TIME '10:00:00'", " <> TIME '10:00:00'",
            " <= TIME '10:00:00'", " >= TIME '10:00:00'")) {
          var failure = assertThrows(SQLDataException.class,
              () -> ids(connection, "SELECT id FROM mixedclocks WHERE " + column + condition));
          assertEquals("22008", failure.getSQLState());
        }
        // The residual decodes the TIME column even when COUNT(*) does not project it.
        var failure = assertThrows(SQLDataException.class,
            () -> ids(connection, "SELECT COUNT(*) FROM mixedclocks WHERE " + column + " <> TIME '10:00:00'"));
        assertEquals("22008", failure.getSQLState());
      }
      if (predicate) {
        // Equality prunes out-of-range values before decode, so it matches the
        // valid row without validating the others.
        for (String column : List.of("t", "u")) {
          assertEquals(List.of(1),
              ids(connection, "SELECT id FROM mixedclocks WHERE " + column + " = TIME '10:00:00'"));
        }
      } else {
        for (String column : List.of("t", "u")) {
          assertThrows(SQLDataException.class,
              () -> ids(connection, "SELECT id FROM mixedclocks WHERE " + column + " = TIME '10:00:00'"));
        }
      }
    }
  }

  /**
   * Creates an expected JDBC time with a fraction independent of the converter.
   *
   * @param millis
   *          milliseconds after 10:00:00
   * @return the expected time
   */
  private static Time time(int millis) {
    Time result = Time.valueOf("10:00:00");
    result.setTime(result.getTime() + millis);
    return result;
  }

  /**
   * Applies the common fractional-second precision of conditional TIME values so
   * every JSON row pads to the same width, whichever branch was selected.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void conditionalTimePrecisionPadsJsonRows() throws Exception {
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String[] sample : new String[][]{
          {
              "CASE WHEN id = 1 THEN CAST(TIME '01:02:03.123' AS TIME(3)) ELSE CAST(TIME '01:02:03' AS TIME(6)) END",
              "01:02:03.123000"
          }, {
              "CASE WHEN id = 2 THEN CAST(TIME '01:02:03.123' AS TIME(3)) ELSE CAST(TIME '01:02:03' AS TIME(6)) END",
              "01:02:03.000000"
          }, {
              "COALESCE(CAST(TIME '01:02:03.1' AS TIME(1)), CAST(TIME '01:02:03' AS TIME(6)))", "01:02:03.100000"
          }
      }) {
        String sql = "SELECT JSON_ARRAY(" + sample[0] + ") FROM (SELECT 1 AS id) q";
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next(), sql);
          assertEquals("[\"" + sample[1] + "\"]", result.getString(1), sql);
          assertFalse(result.next(), sql);
        }
      }
      try (var result = statement.executeQuery("SELECT JSON_ARRAY(CAST(TIME '01:02:03.123' AS TIME(6)))")) {
        assertTrue(result.next());
        assertEquals("[\"01:02:03.123000\"]", result.getString(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Derived tables, CTEs, and set operations retain the declared TIME precision
   * so JSON serialization pads every row to the common width.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void nestedTimePrecisionPadsJsonRows() throws Exception {
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      String[][] queries = {
          {
              "SELECT JSON_ARRAY(x) FROM (SELECT CAST(TIME '01:02:03' AS TIME(6)) AS x) d", "01:02:03.000000"
          }, {
              "WITH t AS (SELECT CAST(TIME '01:02:03' AS TIME(6)) AS x) SELECT JSON_ARRAY(x) FROM t", "01:02:03.000000"
          }
      };
      for (String[] sample : queries) {
        try (var result = statement.executeQuery(sample[0])) {
          assertTrue(result.next(), sample[0]);
          assertEquals("[\"" + sample[1] + "\"]", result.getString(1), sample[0]);
          assertFalse(result.next(), sample[0]);
        }
      }
      String[][] unions = {
          {
              "SELECT JSON_ARRAY(x) FROM (SELECT CAST(TIME '01:02:03.1' AS TIME(1)) AS x "
                  + "UNION ALL SELECT CAST(TIME '01:02:03' AS TIME(6))) d",
              "01:02:03.100000", "01:02:03.000000"
          }, {
              "WITH t AS (SELECT CAST(TIME '01:02:03.1' AS TIME(1)) AS x "
                  + "UNION ALL SELECT CAST(TIME '01:02:03' AS TIME(6))) SELECT JSON_ARRAY(x) FROM t",
              "01:02:03.100000", "01:02:03.000000"
          }
      };
      for (String[] sample : unions) {
        try (var result = statement.executeQuery(sample[0])) {
          assertTrue(result.next(), sample[0]);
          assertEquals("[\"" + sample[1] + "\"]", result.getString(1), sample[0]);
          assertTrue(result.next(), sample[0]);
          assertEquals("[\"" + sample[2] + "\"]", result.getString(1), sample[0]);
          assertFalse(result.next(), sample[0]);
        }
      }
    }
  }

  /**
   * Stored TIME columns preserve significant digits without storage-based
   * padding, directly and through nested inputs.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void storedTimePadsToSqlPrecision() throws Exception {
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      List<String> expected = List.of("[\"10:00:00.000\"]", "[\"10:00:00.500\"]", "[\"10:00:00.250\"]");
      try (var result = statement.executeQuery("SELECT JSON_ARRAY(t) FROM clocks ORDER BY id")) {
        for (String json : expected) {
          assertTrue(result.next());
          assertEquals(json, result.getString(1));
        }
        assertFalse(result.next());
      }
      List<String> queries = List.of("SELECT JSON_ARRAY(t) FROM (SELECT t FROM clocks) d",
          "WITH c AS (SELECT t FROM clocks) SELECT JSON_ARRAY(t) FROM c");
      for (String sql : queries) {
        List<String> rows = new ArrayList<>();
        try (var result = statement.executeQuery(sql)) {
          while (result.next()) {
            rows.add(result.getString(1));
          }
        }
        assertEquals(expected.stream().sorted().toList(), rows.stream().sorted().toList(), sql);
      }
    }
  }

  /**
   * Matches stored TIME text to equivalent explicit and conditional declarations.
   *
   * @throws Exception
   *           if querying fails
   */
  @Test
  void storedTimeMatchesDeclaredJsonPrecision() throws Exception {
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String[] sample : List.of(new String[]{
          "t", "3"
      }, new String[]{
          "u", "6"
      })) {
        String column = sample[0];
        String type = "TIME(" + sample[1] + ")";
        try (var result = statement.executeQuery("SELECT JSON_ARRAY(" + column + "),JSON_ARRAY(CAST(" + column + " AS "
            + type + ")),JSON_ARRAY(COALESCE(" + column + ",CAST(NULL AS " + type + "))) FROM clocks")) {
          while (result.next()) {
            assertEquals(result.getString(1), result.getString(2));
            assertEquals(result.getString(1), result.getString(3));
          }
        }
      }
    }
  }

  /**
   * Physical microsecond timestamps retain their fractional digits through
   * derived tables, CTEs, DISTINCT, and set operations (ISO/IEC 9075-2 7.12 GR 2,
   * 7.13 SR 5a).
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void storedTimestampPrecisionSurvivesMaterialization() throws Exception {
    List<String> queries = List.of("SELECT ts FROM dated WHERE id = 1",
        "SELECT x FROM (SELECT ts AS x FROM dated WHERE id = 1) q",
        "WITH c AS (SELECT ts AS x FROM dated WHERE id = 1) SELECT x FROM c",
        "SELECT DISTINCT ts FROM dated WHERE id = 1",
        "SELECT x FROM (SELECT DISTINCT ts AS x FROM dated WHERE id = 1) q",
        "SELECT x FROM (SELECT ts AS x FROM dated WHERE id = 1 UNION ALL SELECT ts FROM dated WHERE id = 1) q",
        "WITH c AS (SELECT ts AS x FROM dated WHERE id = 1 UNION ALL SELECT ts FROM dated WHERE id = 1) "
            + "SELECT x FROM c",
        "SELECT CAST(x AS TIMESTAMP(9)) FROM (SELECT ts AS x FROM dated WHERE id = 1) q");
    int nanos = Timestamp.valueOf("2024-01-01 10:00:00.500999").getNanos();
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String sql : queries) {
        assertTimestamps(statement, sql, nanos, sql.contains("UNION ALL") ? 2 : 1);
      }
    }
  }

  /**
   * Window and aggregate results over microsecond and nanosecond timestamp
   * expressions keep every fractional digit when materialized through derived
   * tables, CTEs, set operations, and LATERAL inputs (ISO/IEC 9075-2 6.11 SR 4,
   * 6.13 SR 2, 7.12 GR 2).
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void windowTimestampPrecisionSurvivesMaterialization() throws Exception {
    int micros = Timestamp.valueOf("2024-01-02 00:00:00.123456").getNanos();
    int nanos = Timestamp.valueOf("2024-01-02 00:00:00.123456789").getNanos();
    int storedMicros = Timestamp.valueOf("2024-01-01 10:00:00.500999").getNanos();
    List<String[]> cases = List.of(new String[]{
        "FIRST_VALUE(CAST(s AS TIMESTAMP(6))) OVER (ORDER BY id)", "1", Integer.toString(micros)
    }, new String[]{
        "LAG(CAST(s AS TIMESTAMP(6))) OVER (ORDER BY id)", "2", Integer.toString(micros)
    }, new String[]{
        "LEAD(CAST(s AS TIMESTAMP(6))) OVER (ORDER BY id)", "1", Integer.toString(micros)
    }, new String[]{
        "LAST_VALUE(CAST(s AS TIMESTAMP(6))) OVER (ORDER BY id)", "2", Integer.toString(micros)
    }, new String[]{
        "NTH_VALUE(CAST(s AS TIMESTAMP(6)), 1) OVER (ORDER BY id)", "1", Integer.toString(micros)
    }, new String[]{
        "MIN(CAST(s AS TIMESTAMP(6))) OVER ()", "2", Integer.toString(micros)
    }, new String[]{
        "MAX(CAST(s AS TIMESTAMP(6))) OVER ()", "2", Integer.toString(micros)
    }, new String[]{
        "LEAD(CAST(s AS TIMESTAMP(9))) OVER (ORDER BY id)", "1", Integer.toString(nanos)
    }, new String[]{
        "MAX(CAST(s AS TIMESTAMP(9))) OVER ()", "2", Integer.toString(nanos)
    }, new String[]{
        "FIRST_VALUE(ts) OVER (ORDER BY id)", "1", Integer.toString(storedMicros)
    }, new String[]{
        "LAG(ts) OVER (ORDER BY id)", "2", Integer.toString(storedMicros)
    }, new String[]{
        "CAST(ts AS TIMESTAMP(9))", "1", Integer.toString(storedMicros)
    });
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String[] sample : cases) {
        String expression = sample[0];
        int id = Integer.parseInt(sample[1]);
        int expectedNanos = Integer.parseInt(sample[2]);
        String inner = "id, " + expression + " AS x FROM dated";
        String where = " WHERE id = " + id;
        assertTimestamps(statement, "SELECT x FROM (SELECT " + inner + ") q" + where, expectedNanos, 1);
        assertTimestamps(statement, "WITH c AS (SELECT " + inner + ") SELECT x FROM c" + where, expectedNanos, 1);
        assertTimestamps(statement, "SELECT x FROM (SELECT " + inner + " UNION ALL SELECT " + inner + ") q" + where,
            expectedNanos, 2);
        assertTimestamps(statement,
            "WITH c AS (SELECT " + inner + " UNION ALL SELECT " + inner + ") SELECT x FROM c" + where, expectedNanos,
            2);
      }
    }
  }

  /**
   * LATERAL projections and windows over LATERAL timestamp casts retain their
   * declared fractional-second precision (ISO/IEC 9075-2 7.7 SR 5, 6.13 SR 2).
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void lateralTimestampPrecisionSurvivesMaterialization() throws Exception {
    int nanos = Timestamp.valueOf("2024-01-02 00:00:00.123456789").getNanos();
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      assertTimestamps(statement, "SELECT w.x FROM (SELECT d.id, q.v AS x FROM dated d"
          + " CROSS JOIN LATERAL (SELECT CAST(d.s AS TIMESTAMP(9)) AS v FROM (VALUES (1)) seed(k)) q) w WHERE w.id = 2",
          nanos, 1);
      assertTimestamps(statement, "SELECT w.x FROM (SELECT d.id, MAX(q.v) OVER () AS x FROM dated d"
          + " CROSS JOIN LATERAL (SELECT CAST(d.s AS TIMESTAMP(9)) AS v FROM (VALUES (1)) seed(k)) q) w WHERE w.id = 1",
          nanos, 1);
      assertTimestamps(statement,
          "SELECT x FROM (VALUES (1)) seed(k) CROSS JOIN LATERAL"
              + " (SELECT FIRST_VALUE(CAST(s AS TIMESTAMP(9))) OVER (ORDER BY id) AS x FROM dated WHERE id = 2) w",
          nanos, 1);
    }
  }

  /**
   * Empty and all-NULL window results retain their declared timestamp type and
   * fractional precision when materialized.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void emptyAndNullWindowTimestampsKeepDeclaredType() throws Exception {
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      String window = "FIRST_VALUE(CAST(s AS TIMESTAMP(6))) OVER (ORDER BY id) AS x FROM dated WHERE id > 5";
      for (String sql : List.of("SELECT x FROM (SELECT " + window + ") q",
          "WITH c AS (SELECT " + window + ") SELECT x FROM c")) {
        try (var result = statement.executeQuery(sql)) {
          assertEquals(Types.TIMESTAMP, result.getMetaData().getColumnType(1), sql);
          assertFalse(result.next(), sql);
        }
      }
      String nullSql = "WITH c AS (SELECT FIRST_VALUE(CAST(NULL AS TIMESTAMP(6))) OVER (ORDER BY id) AS x "
          + "FROM dated WHERE id = 1) SELECT x FROM c";
      try (var result = statement.executeQuery(nullSql)) {
        assertEquals(Types.TIMESTAMP, result.getMetaData().getColumnType(1), nullSql);
        assertTrue(result.next(), nullSql);
        assertNull(result.getObject(1), nullSql);
        assertFalse(result.next(), nullSql);
      }
    }
  }

  /**
   * Materializes timestamps across the SQL standard year range (0001 through
   * 9999, ISO/IEC 9075-2 6.1 SR 6 and Table 9), both at the default precision and
   * at TIMESTAMP(9), through VALUES, derived tables, windows, arithmetic, scalar
   * subqueries, and set operations.
   *
   * @throws Exception
   *           if a query fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "0001-01-01 00:00:00", "1600-01-01 00:00:00", "2300-01-01 00:00:00", "9999-12-31 23:59:59"
  })
  void fullRangeTimestampsSurviveMaterialization(String dateTime) throws Exception {
    String literal = "TIMESTAMP '" + dateTime + "'";
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      assertTimestampValues(statement, "SELECT t FROM (VALUES (" + literal + ")) v(t)", dateTime, 1);
      assertTimestampValues(statement, "SELECT t FROM (VALUES (TIMESTAMP '" + dateTime + ".123456789')) v(t)",
          dateTime + ".123456789", 1);
      assertTimestampValues(statement, "SELECT MAX(t) FROM (SELECT t FROM (VALUES (" + literal + ")) v(t)) d", dateTime,
          1);
      assertTimestampValues(statement, "SELECT x FROM (SELECT CASE WHEN TRUE THEN " + literal + " END AS x) d",
          dateTime, 1);
      assertTimestampValues(statement, "SELECT x FROM (SELECT COALESCE(" + literal + ", NULL) AS x) d", dateTime, 1);
      assertTimestampValues(statement, "SELECT (SELECT MAX(t) FROM (VALUES (" + literal + ")) v(t))", dateTime, 1);
      assertTimestampValues(statement,
          "SELECT x FROM (SELECT " + literal + " AS x UNION ALL SELECT " + literal + ") d ORDER BY x", dateTime, 2);
      assertTimestampValues(statement, "SELECT x FROM (SELECT " + literal + " AS x UNION SELECT " + literal + ") d",
          dateTime, 1);
      assertTimestampValues(statement, "SELECT x FROM (SELECT MAX(" + literal + ") OVER () AS x) d WHERE x IS NOT NULL",
          dateTime, 1);
      assertTimestampValues(statement,
          "SELECT l.x FROM (SELECT 1 a) o CROSS JOIN LATERAL (SELECT " + literal + " AS x) l", dateTime, 1);
    }
  }

  /**
   * Retains fractional digits 7 through 9 across the full year range when
   * materializing TIMESTAMP(7..9) values (ISO/IEC 9075-2 6.1 SR 34, 6.13 SR 2).
   *
   * @param dateTime
   *          timestamp literal text without trailing fractional digits
   * @throws Exception
   *           if a query fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "0001-01-01 00:00:00", "1600-01-01 00:00:00", "2300-01-01 00:00:00", "9999-12-31 23:59:59"
  })
  void highPrecisionTimestampsSurviveMaterialization(String dateTime) throws Exception {
    String source = dateTime + ".123456789";
    String literal = "TIMESTAMP '" + source + "'";
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (int digits = 7; digits <= 9; digits++) {
        String cast = "CAST(" + literal + " AS TIMESTAMP(" + digits + "))";
        String expected = dateTime + "." + "123456789".substring(0, digits);
        assertTimestampValues(statement, "SELECT x FROM (SELECT " + cast + " AS x) d", expected, 1);
        assertTimestampValues(statement, "SELECT x FROM (SELECT " + cast + " AS x UNION ALL SELECT " + cast + ") d",
            expected, 2);
        assertTimestampValues(statement, "SELECT x FROM (SELECT MAX(" + cast + ") OVER () AS x) d", expected, 1);
        assertTimestampValues(statement,
            "SELECT x FROM (SELECT " + literal + " + INTERVAL '0.000000001' SECOND AS x) d", dateTime + ".123456790",
            1);
        assertTimestampValues(statement,
            "SELECT CAST(x AS TIMESTAMP(9)) FROM (SELECT CAST(" + literal + " AS TIMESTAMP(" + digits + ")) AS x) d",
            expected, 1);
      }
    }
  }

  /**
   * Retains INTERVAL declarations in a LATERAL projection that also exposes a
   * TIMESTAMP column, so subsequent interval arithmetic remains valid.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void lateralTimestampDoesNotEraseFollowingIntervalType() throws Exception {
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      String sql = "SELECT l.iv, l.iv + INTERVAL '1' DAY FROM (SELECT 1 a) o"
          + " CROSS JOIN LATERAL (SELECT TIMESTAMP '2000-01-01 00:00:00' ts, INTERVAL '1' DAY iv) l";
      try (var result = statement.executeQuery(sql)) {
        assertTrue(result.next());
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1));
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(2));
        TemporalInterval interval = assertInstanceOf(TemporalInterval.class, result.getObject(1));
        TemporalInterval sum = assertInstanceOf(TemporalInterval.class, result.getObject(2));
        assertEquals(1, interval.period().getDays());
        assertEquals(2, sum.period().getDays());
        assertFalse(result.next());
      }
    }
  }

  /**
   * Nanosecond-backed timestamp expressions stay lossless and cover the SQL
   * standard year range (0001 through 9999, ISO/IEC 9075-2 6.1 SR 6 and Table 9)
   * when materialized: 64-bit epoch nanoseconds overflow after 2262, so the
   * lossless UTC timestamp storage carries computed values past that limit.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void nanosTimestampArithmeticSurvivesPast2262() throws Exception {
    String expected = "2324-01-01 10:00:00.123456789";
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT x FROM (SELECT tn + INTERVAL '300' YEAR AS x FROM precision WHERE id = 1) d",
          "WITH c AS (SELECT tn + INTERVAL '300' YEAR AS x FROM precision WHERE id = 1) SELECT x FROM c",
          "SELECT x FROM (SELECT LAG(tn + INTERVAL '300' YEAR) OVER (ORDER BY id) AS x FROM precision) d"
              + " WHERE x IS NOT NULL")) {
        assertTimestampValues(statement, sql, expected, 1);
      }
      for (String sql : List.of("SELECT x FROM (SELECT tn AS x FROM precision WHERE id = 1) d",
          "WITH c AS (SELECT tn AS x FROM precision WHERE id = 1) SELECT x FROM c")) {
        assertTimestampValues(statement, sql, "2024-01-01 10:00:00.123456789", 1);
      }
      assertTimestampValues(statement, "SELECT x FROM (SELECT lt AS x FROM precision WHERE id = 1) d",
          "2024-01-01 10:00:00.123456", 1);
    }
  }

  /**
   * Interval arithmetic widening beyond the source storage keeps every fractional
   * digit when materialized: per ISO/IEC 9075-2 6.31 SR 5b the result precision
   * is the greater of the operands' precisions, so a millis-backed timestamp plus
   * a microsecond interval must not lose the microsecond digit.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void intervalArithmeticWidensCoarserStorage() throws Exception {
    String arithmetic = "tm + INTERVAL '0.000001' SECOND";
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT " + arithmetic + " AS x FROM precision WHERE id = 1",
          "SELECT x FROM (SELECT " + arithmetic + " AS x FROM precision WHERE id = 1) d",
          "WITH c AS (SELECT " + arithmetic + " AS x FROM precision WHERE id = 1) SELECT x FROM c")) {
        assertTimestampValues(statement, sql, "2024-01-01 10:00:00.123001", 1);
      }
    }
  }

  /**
   * A window default whose digits fit the value expression's declared
   * TIMESTAMP(9) precision survives materialization: the declared precision
   * exceeds the micros storage default, so the storage is lossless and every
   * digit of the default is kept. ISO/IEC 9075-2 6.10 SR 7j makes the LAG result
   * the value expression's type.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void subMicrosecondWindowDefaultsSurviveMaterialization() throws Exception {
    String window = "LAG(CAST(tm AS TIMESTAMP(9)), 1, TIMESTAMP '2000-01-01 00:00:00.123456789') "
        + "OVER (ORDER BY id) AS x FROM precision";
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT x FROM (SELECT " + window + ") d",
          "WITH c AS (SELECT " + window + ") SELECT x FROM c")) {
        List<Integer> nanos = new ArrayList<>();
        try (var result = statement.executeQuery(sql)) {
          while (result.next()) {
            nanos.add(result.getTimestamp(1).getNanos());
          }
        }
        assertEquals(2, nanos.size(), sql);
        assertTrue(nanos.contains(123456789), sql);
        assertTrue(nanos.contains(123000000), sql);
      }
    }
  }

  /**
   * A window default carrying more fractional digits than the materialized
   * storage can hold is truncated to the storage units when materialized, not to
   * the declared precision itself: storage defaults to the micros unit (ISO/IEC
   * 9075-2 6.1 SR 34's implicit six-digit precision), which for the TIMESTAMP(6)
   * value expression coincides with its declared precision, so the default keeps
   * six digits (6.10 SR 7j v makes the LAG result the value expression's type).
   * The local-timestamp expression widens to microsecond storage under the same
   * rule, keeping the UTC and local materialization consistent. Casting the
   * default at evaluation is tracked in #729.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void windowDefaultBeyondDeclaredPrecisionTruncatesWhenMaterialized() throws Exception {
    List<String> windows = List.of("LAG(tu, 1, TIMESTAMP '2000-01-01 00:00:00.123456789')",
        "LAG(tu + INTERVAL '0' SECOND, 1, TIMESTAMP '2000-01-01 00:00:00.123456789')",
        "LAG(tm + INTERVAL '0' SECOND, 1, TIMESTAMP '2000-01-01 00:00:00.123456789')",
        "LAG(lm + INTERVAL '0' SECOND, 1, TIMESTAMP '2000-01-01 00:00:00.123456789')");
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String window : windows) {
        String select = window + " OVER (ORDER BY id) AS x FROM precision";
        for (String sql : List.of("SELECT x FROM (SELECT " + select + ") d",
            "WITH c AS (SELECT " + select + ") SELECT x FROM c")) {
          List<Timestamp> values = new ArrayList<>();
          try (var result = statement.executeQuery(sql)) {
            while (result.next()) {
              values.add(result.getTimestamp(1));
            }
          }
          assertEquals(2, values.size(), sql);
          assertEquals(Timestamp.valueOf("2000-01-01 00:00:00.123456"), values.get(0), sql);
          // The second row keeps the source column's stored digits: the micros
          // column keeps six, the millis columns three.
          assertEquals(
              Timestamp.valueOf(window.contains("(tu") ? "2024-01-01 10:00:00.123456" : "2024-01-01 10:00:00.123"),
              values.get(1), sql);
        }
      }
    }
  }

  /**
   * A window default over a TIMESTAMP(3) value expression keeps only three
   * fractional digits per ISO/IEC 9075-2 6.10 SR 7j v, which makes the LAG result
   * the value expression's type. Materialization truncates only to the storage
   * units (micros by default), so the default must be cast at evaluation; that
   * cast is tracked in #729 and the query currently returns .123456 instead of
   * .123.
   *
   * @throws Exception
   *           if a query fails
   */
  @Disabled("#729: the window default must be cast to the value expression's TIMESTAMP(3) type at evaluation")
  @Test
  void windowDefaultBeyondMillisPrecisionTruncatesToDeclaredPrecision() throws Exception {
    String window = "LAG(tm, 1, TIMESTAMP '2000-01-01 00:00:00.123456789') OVER (ORDER BY id) AS x FROM precision";
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT x FROM (SELECT " + window + ") d",
          "WITH c AS (SELECT " + window + ") SELECT x FROM c")) {
        List<Timestamp> values = new ArrayList<>();
        try (var result = statement.executeQuery(sql)) {
          while (result.next()) {
            values.add(result.getTimestamp(1));
          }
        }
        assertEquals(2, values.size(), sql);
        assertEquals(Timestamp.valueOf("2000-01-01 00:00:00.123"), values.get(0), sql);
        assertEquals(Timestamp.valueOf("2024-01-01 10:00:00.123"), values.get(1), sql);
      }
    }
  }

  /**
   * Datetime plus interval arithmetic declares the greater operand precision
   * (ISO/IEC 9075-2 6.31 SR 5b), so the microsecond digit of lm + INTERVAL
   * '0.000001' SECOND survives window materialization: the local-timestamp
   * declaration widens to microsecond storage, keeping the wall-clock value exact
   * at the declared precision.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void localTimestampWindowArithmeticDigitsSurviveMaterialization() throws Exception {
    List<String> windows = List.of("LAG(lm + INTERVAL '0.000001' SECOND) OVER (ORDER BY id) AS x FROM precision",
        "FIRST_VALUE(lm + INTERVAL '0.000001' SECOND) OVER (ORDER BY id) AS x FROM precision");
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String window : windows) {
        for (String sql : List.of("SELECT x FROM (SELECT " + window + ") d",
            "WITH c AS (SELECT " + window + ") SELECT x FROM c")) {
          List<Timestamp> values = new ArrayList<>();
          try (var result = statement.executeQuery(sql)) {
            while (result.next()) {
              values.add(result.getTimestamp(1));
            }
          }
          assertEquals(2, values.size(), sql);
          if (window.startsWith("LAG")) {
            assertNull(values.get(0), sql);
          } else {
            assertEquals(Timestamp.valueOf("2024-01-01 10:00:00.123001"), values.get(0), sql);
          }
          assertEquals(Timestamp.valueOf("2024-01-01 10:00:00.123001"), values.get(1), sql);
        }
      }
    }
  }

  /**
   * Datetime plus interval arithmetic declares the greater operand precision
   * (ISO/IEC 9075-2 6.31 SR 5b), so nanosecond sources keep all nine digits in
   * serialized output.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void intervalArithmeticDeclaresMaxOperandPrecision() throws Exception {
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      // The nanosecond source declares all nine digits for the result
      // (ISO/IEC 9075-2 6.31 SR 5b), visible in the interval it forms.
      for (String sql : List.of(
          "SELECT x - TIMESTAMP '2324-01-01 10:00:00' AS iv"
              + " FROM (SELECT tn + INTERVAL '300' YEAR AS x FROM precision WHERE id = 1) d",
          "WITH c AS (SELECT tn + INTERVAL '300' YEAR AS x FROM precision WHERE id = 1) "
              + "SELECT x - TIMESTAMP '2324-01-01 10:00:00' AS iv FROM c")) {
        try (var result = statement.executeQuery(sql)) {
          assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1), sql);
          assertTrue(result.next(), sql);
          TemporalInterval interval = assertInstanceOf(TemporalInterval.class, result.getObject(1), sql);
          assertEquals(123456789, interval.duration().getNano(), sql);
          assertEquals(9, interval.fractionalPrecision(), sql);
        }
      }
      for (String sql : List.of(
          "SELECT x - TIMESTAMP '2024-01-01 10:00:00' AS iv"
              + " FROM (SELECT tm + INTERVAL '0.000001' SECOND AS x FROM precision WHERE id = 1) d",
          "WITH c AS (SELECT tm + INTERVAL '0.000001' SECOND AS x FROM precision WHERE id = 1) "
              + "SELECT x - TIMESTAMP '2024-01-01 10:00:00' AS iv FROM c")) {
        try (var result = statement.executeQuery(sql)) {
          assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1), sql);
          assertTrue(result.next(), sql);
          TemporalInterval interval = assertInstanceOf(TemporalInterval.class, result.getObject(1), sql);
          assertEquals(Timestamp.valueOf("2024-01-01 10:00:00.123001").getNanos(), interval.duration().getNano(), sql);
          assertEquals(6, interval.fractionalPrecision(), sql);
        }
      }
    }
  }

  /**
   * JSON serialization of materialized interval arithmetic matches the direct
   * query, both for nanosecond sources stored losslessly and for millis storage
   * widened to microseconds.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void materializedIntervalArithmeticJsonMatchesDirectQuery() throws Exception {
    try (var connection = connection(true, true); var statement = connection.createStatement()) {
      for (String[] sample : new String[][]{
          {
              "tn + INTERVAL '300' YEAR", "precision WHERE id = 1"
          }, {
              "tm + INTERVAL '0.000001' SECOND", "precision WHERE id = 1"
          }
      }) {
        String reference;
        try (var result = statement.executeQuery("SELECT JSON_ARRAY(" + sample[0] + ") FROM " + sample[1])) {
          assertTrue(result.next());
          reference = result.getString(1);
          assertFalse(result.next());
        }
        for (String sql : List.of("SELECT JSON_ARRAY(x) FROM (SELECT " + sample[0] + " AS x FROM " + sample[1] + ") d",
            "WITH c AS (SELECT " + sample[0] + " AS x FROM " + sample[1] + ") SELECT JSON_ARRAY(x) FROM c")) {
          try (var result = statement.executeQuery(sql)) {
            assertTrue(result.next(), sql);
            assertEquals(reference, result.getString(1), sql);
            assertFalse(result.next(), sql);
          }
        }
      }
    }
  }

  /**
   * Asserts that a materialized timestamp column returns the expected number of
   * JDBC Timestamp rows with local fields and fractional nanoseconds matching the
   * supplied literal.
   *
   * @param statement
   *          statement executing the query
   * @param sql
   *          query returning a single timestamp column
   * @param expectedText
   *          expected local timestamp text
   * @param expectedRows
   *          expected number of rows
   * @throws Exception
   *           if the query fails
   */
  private static void assertTimestampValues(java.sql.Statement statement, String sql, String expectedText,
      int expectedRows) throws Exception {
    try (var result = statement.executeQuery(sql)) {
      assertEquals(Types.TIMESTAMP, result.getMetaData().getColumnType(1), sql);
      Timestamp expected = Timestamp.valueOf(expectedText);
      for (int row = 0; row < expectedRows; row++) {
        assertTrue(result.next(), sql);
        Timestamp actual = result.getTimestamp(1);
        assertNotNull(actual, sql);
        assertEquals(expected.toLocalDateTime(), actual.toLocalDateTime(), sql);
        assertEquals(expected.getNanos(), actual.getNanos(), sql);
      }
      assertFalse(result.next(), sql);
    }
  }

  /**
   * Asserts the fractional nanoseconds and value class of every timestamp row.
   *
   * @param statement
   *          statement executing the query
   * @param sql
   *          query returning timestamp rows
   * @param expectedNanos
   *          expected fractional nanoseconds
   * @param expectedRows
   *          expected row count
   * @throws Exception
   *           if the query fails
   */
  private static void assertTimestamps(java.sql.Statement statement, String sql, int expectedNanos, int expectedRows)
      throws Exception {
    try (var result = statement.executeQuery(sql)) {
      for (int row = 0; row < expectedRows; row++) {
        assertTrue(result.next(), sql);
        Timestamp timestamp = result.getTimestamp(1);
        assertNotNull(timestamp, sql);
        assertEquals(expectedNanos, timestamp.getNanos(), sql);
        assertEquals(expectedNanos, assertInstanceOf(Timestamp.class, result.getObject(1), sql).getNanos(), sql);
      }
      assertFalse(result.next(), sql);
    }
  }

  /**
   * Collects query IDs in their returned order.
   *
   * @param connection
   *          test connection
   * @param sql
   *          query to execute
   * @return returned IDs
   * @throws Exception
   *           if the query fails
   */
  private List<Integer> ids(Connection connection, String sql) throws Exception {
    List<Integer> ids = new ArrayList<>();
    try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
      while (result.next()) {
        ids.add(result.getInt(1));
      }
    }
    return ids;
  }

  /**
   * Writes fixture values without logical conversions.
   *
   * @param table
   *          fixture table
   * @param schema
   *          declared Avro schema
   * @param rows
   *          stored field values
   * @throws Exception
   *           if writing fails
   */
  private void write(String table, Schema schema, List<? extends List<?>> rows) throws Exception {
    var path = new org.apache.hadoop.fs.Path(directory.resolve(table + ".parquet").toUri());
    try (
        var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(path, new Configuration(false)))
            .withSchema(schema).withConf(new Configuration(false)).build()) {
      for (List<?> values : rows) {
        var row = new GenericData.Record(schema);
        for (int i = 0; i < values.size(); i++) {
          row.put(i, values.get(i));
        }
        writer.write(row);
      }
    }
  }

  /**
   * Opens a test connection with explicit pushdown settings.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @return the test connection
   * @throws Exception
   *           if opening fails
   */
  private Connection connection(boolean predicate, boolean projection) throws Exception {
    return DriverManager.getConnection(
        "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection);
  }
}
