package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import se.alipsa.jparq.helper.TemporalInterval;

/**
 * Verifies that SUM and AVG over INTERVAL values, including temporal
 * differences, return intervals instead of failing with an unclassified error
 * (#365).
 */
class IntervalAggregateTest {

  @TempDir
  Path directory;

  /**
   * Writes timestamp columns whose differences supply interval aggregates,
   * including a NULL difference and a grouping column.
   *
   * @throws Exception
   *           if the fixture cannot be written
   */
  @BeforeEach
  void writeDifferences() throws Exception {
    Schema timestamp = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
    Schema schema = SchemaBuilder.record("differences").fields().requiredInt("id").name("ts1").type().unionOf()
        .nullType().and().type(timestamp).endUnion().nullDefault().name("ts2").type().unionOf().nullType().and()
        .type(timestamp).endUnion().nullDefault().requiredInt("grp").endRecord();
    Configuration configuration = new Configuration(false);
    var output = HadoopOutputFile.fromPath(new org.apache.hadoop.fs.Path(directory.resolve("small.parquet").toUri()),
        configuration);
    String[][] samples = {
        {
            "2024-01-01 00:00:00", "2024-01-02 00:00:00", "0"
        }, {
            "2024-01-01 00:00:00", "2024-01-03 00:00:00", "1"
        }, {
            "2024-01-01 00:00:00", "2024-01-01 00:00:00.001", "0"
        }, {
            "2024-01-01 00:00:00", null, "1"
        },
    };
    try (var writer = AvroParquetWriter.<GenericRecord>builder(output).withSchema(schema).withConf(configuration)
        .build()) {
      for (int id = 0; id < samples.length; id++) {
        var record = new GenericData.Record(schema);
        record.put("id", id);
        record.put("ts1", Timestamp.valueOf(samples[id][0]).getTime());
        record.put("ts2", samples[id][1] == null ? null : Timestamp.valueOf(samples[id][1]).getTime());
        record.put("grp", Integer.parseInt(samples[id][2]));
        writer.write(record);
      }
    }
  }

  /**
   * Sums and averages interval literals, reproducing the reported queries and
   * keeping the interval metadata contract.
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture lookup or JDBC setup fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void sumsAndAveragesIntervalLiterals(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    try (var connection = openMtcars(predicatePushdown, projectionPushdown);
        var statement = connection.createStatement()) {
      assertInterval(statement, "SELECT SUM(INTERVAL '1' DAY) FROM mtcars", Duration.ofDays(32), "32");
      assertInterval(statement, "SELECT AVG(INTERVAL '1' DAY) FROM mtcars", Duration.ofDays(1), "1");
      assertInterval(statement, "SELECT AVG(INTERVAL '2' DAY) FROM mtcars", Duration.ofDays(2), "2");
      assertInterval(statement,
          "SELECT SUM(TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00') FROM mtcars",
          Duration.ofDays(32), "32 00:00:00");
      assertInterval(statement, "SELECT SUM(INTERVAL '1 02:00:00' DAY TO SECOND) FROM mtcars", Duration.ofHours(832),
          "34 16:00:00");
      assertInterval(statement, "SELECT SUM(INTERVAL '1' DAY) + SUM(INTERVAL '2' DAY) FROM mtcars", Duration.ofDays(96),
          "96");
      try (var result = statement.executeQuery("SELECT SUM(INTERVAL '1' DAY) FROM mtcars WHERE cyl > 100")) {
        assertEquals(Types.OTHER, result.getMetaData().getColumnType(1));
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1));
        assertEquals(TemporalInterval.class.getName(), result.getMetaData().getColumnClassName(1));
        assertTrue(result.next());
        assertNull(result.getObject(1));
        assertFalse(result.next());
      }
      try (var result = statement
          .executeQuery("SELECT SUM(INTERVAL '1' DAY) FROM mtcars WHERE cyl > 100 GROUP BY cyl")) {
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1));
        assertFalse(result.next());
      }
      var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
        try (var rows = statement.executeQuery("SELECT SUM(cyl) + SUM(INTERVAL '1' DAY) FROM mtcars")) {
          assertTrue(rows.next());
          rows.getObject(1);
        }
      });
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains("INTERVAL"), failure::getMessage);
    }
  }

  /**
   * Sums temporal differences and averages them at the operand precision,
   * including grouped results.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void sumsAndAveragesTemporalDifferences() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      assertInterval(statement, "SELECT SUM(ts2 - ts1) FROM small", Duration.ofDays(3).plusMillis(1), "3 00:00:00.001");
      assertInterval(statement, "SELECT AVG(ts2 - ts1) FROM small", Duration.ofDays(1), "1 00:00:00.000");
      try (var result = statement
          .executeQuery("SELECT grp, SUM(ts2 - ts1) AS s, AVG(ts2 - ts1) AS a FROM small GROUP BY grp ORDER BY grp")) {
        assertTrue(result.next());
        assertEquals(0, result.getInt(1));
        assertEquals("1 00:00:00.001", result.getString(2));
        assertEquals("0 12:00:00.000", result.getString(3));
        assertTrue(result.next());
        assertEquals(1, result.getInt(1));
        assertEquals("2 00:00:00.000", result.getString(2));
        assertEquals("2 00:00:00.000", result.getString(3));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Averages calendar intervals by truncating fractional months toward zero, and
   * keeps NULL-only and empty results NULL with interval metadata.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void averagesCalendarIntervalsWithTruncation() throws Exception {
    String calendar = "CASE WHEN id = 0 THEN INTERVAL '1' YEAR ELSE INTERVAL '13' MONTH END";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT SUM(" + calendar + ") FROM small")) {
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1));
        assertTrue(result.next());
        assertEquals(51, result.getObject(1, TemporalInterval.class).period().toTotalMonths());
        assertEquals("4-03", result.getString(1));
      }
      try (var result = statement.executeQuery("SELECT AVG(" + calendar + ") FROM small")) {
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1));
        assertTrue(result.next());
        TemporalInterval average = result.getObject(1, TemporalInterval.class);
        assertEquals(12, average.period().toTotalMonths());
        assertEquals("1-00", result.getString(1));
      }
      try (var result = statement.executeQuery("SELECT SUM(ts2 - ts1), AVG(ts2 - ts1) FROM small WHERE id = 3")) {
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1));
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(2));
        assertTrue(result.next());
        assertNull(result.getObject(1));
        assertNull(result.getObject(2));
      }
      try (var result = statement.executeQuery("SELECT SUM(ts2 - ts1), AVG(ts2 - ts1) FROM small WHERE id > 99")) {
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1));
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(2));
        assertTrue(result.next());
        assertNull(result.getObject(1));
        assertNull(result.getObject(2));
        assertFalse(result.next());
      }
      try (var result = statement.executeQuery("SELECT SUM(ts2 - ts1) FROM small WHERE id > 99 GROUP BY id")) {
        assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Filters groups by an interval HAVING comparison and orders interval sums.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void filtersAndOrdersIntervalAggregates() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT grp FROM small GROUP BY grp"
          + " HAVING SUM(ts2 - ts1) > INTERVAL '1 12:00:00' DAY TO SECOND ORDER BY grp")) {
        assertTrue(result.next());
        assertEquals(1, result.getInt(1));
        assertFalse(result.next());
      }
      try (var result = statement
          .executeQuery("SELECT grp, SUM(ts2 - ts1) AS s FROM small GROUP BY grp ORDER BY s DESC")) {
        assertTrue(result.next());
        assertEquals(1, result.getInt(1));
        assertTrue(result.next());
        assertEquals(0, result.getInt(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Reports window SUM and AVG over INTERVAL values as an unsupported feature
   * rather than an unclassified error; full window support is tracked in #676.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void reportsWindowIntervalAggregatesAsUnsupported() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT SUM(INTERVAL '1' DAY) OVER () FROM small",
          "SELECT AVG(ts2 - ts1) OVER () FROM small")) {
        var failure = assertThrows(SQLFeatureNotSupportedException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            assertTrue(result.next(), sql);
            result.getObject(1);
          }
        }, sql);
        assertEquals("0A000", failure.getSQLState(), sql);
        assertTrue(failure.getMessage().contains("INTERVAL"), failure::getMessage);
      }
    }
  }

  /**
   * Rejects SUM and AVG arguments that mix interval and non-interval operands
   * with a classified syntax error.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void rejectsMixedIntervalAndNumericOperands() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT SUM(CASE WHEN id = 0 THEN 1 ELSE INTERVAL '1' DAY END) FROM small",
          "SELECT AVG(CASE WHEN id = 0 THEN INTERVAL '1' DAY ELSE 1 END) FROM small")) {
        var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            assertTrue(result.next(), sql);
            result.getObject(1);
          }
        }, sql);
        assertEquals("42000", failure.getSQLState(), sql);
        assertTrue(failure.getMessage().contains("cannot mix INTERVAL"), failure::getMessage);
      }
    }
  }

  /**
   * Classifies final sums that exceed the calendar or duration component range as
   * numeric range failures (#365).
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void classifiesIntervalFoldOverflow() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT SUM(INTERVAL '2147483647' YEAR) FROM small",
          "SELECT SUM(INTERVAL '2500000000000000' HOUR) FROM small")) {
        var failure = assertThrows(SQLDataException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            assertTrue(result.next(), sql);
            result.getObject(1);
          }
        }, sql);
        assertEquals("22003", failure.getSQLState(), sql);
        assertTrue(failure.getMessage().contains("overflows the interval range"), failure::getMessage);
      }
    }
  }

  /**
   * Checks that uneven averages contain only fields their declaration can show.
   *
   * @param unit
   *          the interval qualifier
   * @param first
   *          first literal value
   * @param second
   *          second literal value
   * @param expected
   *          truncated average text
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource({
      "DAY,1,2,1", "HOUR,1,2,1", "MINUTE,1,2,1", "YEAR,1,2,1", "DAY,-1,0,0", "DAY TO HOUR,0 01,0 02,0 01",
      "HOUR TO MINUTE,0:01,0:02,0:01", "'SECOND(2,3)',0.001,0.000,0.000", "'SECOND(2,3)',-0.001,0.000,0.000"
  })
  void truncatesUnevenAverages(String unit, String first, String second, String expected) throws Exception {
    String average = "AVG(x)";
    String from = " FROM (VALUES (INTERVAL '" + first + "' " + unit + "), (INTERVAL '" + second + "' " + unit
        + ")) t(x)";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT " + average + ", " + average + " = INTERVAL '" + expected + "' " + unit + from)) {
      assertTrue(result.next());
      TemporalInterval value = result.getObject(1, TemporalInterval.class);
      TemporalInterval literal = TemporalInterval.parse(expected, unit.startsWith("SECOND") ? "SECOND" : unit,
          unit.startsWith("SECOND") ? 3 : null);
      assertEquals(literal.period().toTotalMonths(), value.period().toTotalMonths());
      assertEquals(literal.toDuration(), value.toDuration());
      assertEquals(expected, result.getString(1));
      assertTrue(result.getBoolean(2));
      assertEquals(literal.fractionalPrecision(), value.fractionalPrecision());
      assertEquals(literal.qualifier(), value.qualifier());
      assertFalse(result.next());
    }
  }

  /**
   * Retains interval metadata for the AVG alias even when no rows contribute.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void retainsEmptyAverageAliasMetadata() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String suffix : List.of(" WHERE id > 99", " WHERE id > 99 GROUP BY grp", " WHERE id = 3")) {
        try (var result = statement.executeQuery("SELECT AVERAGE(ts2 - ts1) FROM small" + suffix)) {
          assertEquals(Types.OTHER, result.getMetaData().getColumnType(1));
          assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1));
          assertEquals(TemporalInterval.class.getName(), result.getMetaData().getColumnClassName(1));
          if (!suffix.contains("GROUP BY")) {
            assertTrue(result.next());
            assertNull(result.getObject(1));
          }
          assertFalse(result.next());
        }
      }
    }
  }

  /**
   * Uses exact totals so cancellation and large averages succeed in either order.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void accumulatesIntervalsWithoutIntermediateOverflow() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String unit : List.of("DAY", "YEAR", "HOUR")) {
        String amount = switch (unit) {
          case "HOUR" -> "8000000000000";
          case "YEAR" -> "900000000";
          default -> "1500000000";
        };
        for (String middle : List.of(amount, "-" + amount)) {
          String last = middle.startsWith("-") ? amount : "-" + amount;
          String from = " FROM (VALUES (INTERVAL '" + amount + "' " + unit + "), (INTERVAL '" + middle + "' " + unit
              + "), (INTERVAL '" + last + "' " + unit + ")) t(x)";
          try (var result = statement.executeQuery("SELECT SUM(x), AVG(x)" + from)) {
            assertTrue(result.next());
            assertEquals(amount, result.getString(1));
            assertEquals(new java.math.BigInteger(amount).divide(java.math.BigInteger.valueOf(3)).toString(),
                result.getString(2));
            assertFalse(result.next());
          }
        }
        try (var result = statement.executeQuery("SELECT AVG(INTERVAL '" + amount + "' " + unit + ") FROM small")) {
          assertTrue(result.next());
          assertEquals(amount, result.getString(1));
          assertFalse(result.next());
        }
      }
    }
  }

  /**
   * Keeps day-leading aggregate components and extraction consistent with
   * literals.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void retainsCalendarDaysInAggregateResults() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String aggregate : List.of("SUM", "AVG")) {
        String literal = "INTERVAL '1' DAY + INTERVAL '12' HOUR";
        String source = "SUM".equals(aggregate)
            ? "(VALUES (INTERVAL '1' DAY), (INTERVAL '12' HOUR)) t(x)"
            : "(VALUES (INTERVAL '1 00' DAY TO HOUR), (INTERVAL '2 00' DAY TO HOUR)) t(x)";
        String sql = "SELECT " + aggregate + "(x), EXTRACT(HOUR FROM " + aggregate + "(x)), EXTRACT(HOUR FROM "
            + literal + ") FROM " + source;
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next());
          TemporalInterval expected = TemporalInterval.parse("1", "DAY").plus(TemporalInterval.parse("12", "HOUR"));
          TemporalInterval actual = result.getObject(1, TemporalInterval.class);
          assertEquals(expected.period(), actual.period());
          assertEquals(expected.duration(), actual.duration());
          assertEquals("1 12", result.getString(1));
          assertEquals(12, result.getInt(2));
          assertEquals(result.getInt(3), result.getInt(2));
          assertFalse(result.next());
        }
      }
      try (var result = statement.executeQuery("SELECT SUM(INTERVAL '1' DAY),"
          + " EXTRACT(HOUR FROM SUM(INTERVAL '1' DAY)), EXTRACT(HOUR FROM INTERVAL '4' DAY) FROM small")) {
        assertTrue(result.next());
        assertEquals(java.time.Period.ofDays(4), result.getObject(1, TemporalInterval.class).period());
        assertEquals(0, result.getInt(2));
        assertEquals(result.getInt(3), result.getInt(2));
      }
    }
  }

  /**
   * Rejects results outside the epoch comparison range before SELECT or HAVING
   * can turn a failed comparison into NULL or a missing group.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void rejectsAggregateResultsOutsideComparisonRange() throws Exception {
    try (var connection = openMtcars(true, true); var statement = connection.createStatement()) {
      for (String sql : List.of(
          "SELECT SUM(INTERVAL '999999999' DAY) > INTERVAL '1' DAY FROM mtcars a CROSS JOIN mtcars b",
          "SELECT 1 FROM mtcars a CROSS JOIN mtcars b HAVING SUM(INTERVAL '999999999' DAY) > INTERVAL '1' DAY",
          "SELECT SUM(INTERVAL '-999999999' DAY) FROM mtcars a CROSS JOIN mtcars b",
          "SELECT AVG(INTERVAL '2500000000000000' HOUR) FROM mtcars")) {
        var failure = assertThrows(SQLDataException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            assertTrue(result.next(), sql);
            result.getObject(1);
          }
        }, sql);
        assertEquals("22003", failure.getSQLState(), sql);
        assertTrue(failure.getMessage().contains("overflows the interval range"), failure::getMessage);
      }
      try (var result = statement.executeQuery("SELECT SUM(INTERVAL '999999999' DAY) > INTERVAL '1' DAY FROM mtcars")) {
        assertTrue(result.next());
        assertTrue(result.getBoolean(1));
        assertFalse(result.wasNull());
      }
    }
  }

  /**
   * Asserts one interval aggregate result with its metadata contract.
   *
   * @param statement
   *          the JDBC statement
   * @param sql
   *          the aggregate query
   * @param expected
   *          the expected value at the epoch comparison anchor
   * @param expectedText
   *          the expected formatted value text
   * @throws SQLException
   *           if the query fails
   */
  private void assertInterval(Statement statement, String sql, Duration expected, String expectedText)
      throws SQLException {
    try (var result = statement.executeQuery(sql)) {
      assertEquals(Types.OTHER, result.getMetaData().getColumnType(1), sql);
      assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1), sql);
      assertEquals(TemporalInterval.class.getName(), result.getMetaData().getColumnClassName(1), sql);
      assertTrue(result.next(), sql);
      assertEquals(expected, result.getObject(1, TemporalInterval.class).toDuration(), sql);
      assertEquals(expectedText, result.getString(1), sql);
      assertFalse(result.next(), sql);
    }
  }

  /**
   * Opens a connection to the shared fixture with the given pushdown settings.
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @return a new JDBC connection
   * @throws Exception
   *           if fixture lookup or connection setup fails
   */
  private Connection openMtcars(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    Path mtcars = Path.of(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    return DriverManager.getConnection("jdbc:jparq:" + mtcars + "?predicatePushdown=" + predicatePushdown
        + "&projectionPushdown=" + projectionPushdown);
  }
}