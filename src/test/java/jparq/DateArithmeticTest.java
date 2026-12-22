package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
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
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.engine.ArrayExpressionSchemas;
import se.alipsa.jparq.helper.IntervalQualifier;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalInterval;
import se.alipsa.jparq.helper.TemporalValueType;

/** JDBC regressions for date arithmetic and materialized day counts. */
class DateArithmeticTest {

  @TempDir
  Path directory;

  /**
   * Rejects DATE arithmetic with time-field intervals even when the interval is
   * zero or a whole number of days, while TIMESTAMP accepts the same intervals
   * (ISO/IEC 9075-2:2011 §6.31 SR 5a).
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void dateTimeFieldIntervalsRaiseSyntaxError() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String interval : List.of("INTERVAL '0' HOUR", "INTERVAL '24' HOUR",
          "TIMESTAMP '2024-02-01 12:00:00' - TIMESTAMP '2024-02-01 12:00:00'")) {
        String expression = "DATE '2024-01-01' + (" + interval + ")";
        for (String sql : List.of("SELECT " + expression, "SELECT " + expression + " FROM small WHERE id = 99",
            "SELECT x FROM (SELECT " + expression + " AS x) d",
            "WITH c AS (SELECT " + expression + " AS x) SELECT x FROM c",
            "SELECT x FROM UNNEST(ARRAY[" + expression + "]) AS u(x)")) {
          var failure = assertThrows(SQLException.class, () -> {
            try (var result = statement.executeQuery(sql)) {
              result.next();
              result.getObject(1);
            }
          }, sql);
          assertEquals("42000", failure.getSQLState(), sql);
        }
      }
      try (var result = statement.executeQuery("SELECT TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '24' HOUR")) {
        assertTrue(result.next());
        assertEquals(Timestamp.valueOf("2024-01-02 00:00:00"), result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Writes physical DATE, decimal, and VARCHAR columns, including a NULL date.
   *
   * @throws Exception
   *           if the fixture cannot be written
   */
  @BeforeEach
  void writeDates() throws Exception {
    Schema date = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
    Schema decimal = LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema timestamp = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
    Schema schema = SchemaBuilder.record("dates").fields().requiredInt("id").name("d").type().unionOf().nullType().and()
        .type(date).endUnion().nullDefault().name("amt").type(decimal).noDefault().requiredString("s")
        .requiredString("timestamp_text").name("ts1").type(timestamp).noDefault().name("ts2").type(timestamp)
        .noDefault().endRecord();
    Configuration configuration = new Configuration(false);
    var output = HadoopOutputFile.fromPath(new org.apache.hadoop.fs.Path(directory.resolve("small.parquet").toUri()),
        configuration);
    try (var writer = AvroParquetWriter.<GenericRecord>builder(output).withSchema(schema).withConf(configuration)
        .build()) {
      for (int id = 0; id < 2; id++) {
        var record = new GenericData.Record(schema);
        record.put("id", id);
        record.put("ts1", java.sql.Timestamp.valueOf("2024-01-01 00:00:00").getTime());
        record.put("ts2", java.sql.Timestamp.valueOf("2024-01-02 00:00:00").getTime());
        record.put("timestamp_text", id == 0 ? "2024-01-02 00:00:00.123456" : "2024-01-02 00:00:00.123456789");
        record.put("amt", ByteBuffer.wrap(new BigDecimal("123.45").unscaledValue().toByteArray()));
        record.put("d", id == 0 ? (int) LocalDate.of(2024, 3, 1).toEpochDay() : null);
        record.put("s", id == 0 ? "TemporalInterval[period=P0D, duration=PT24H]" : "A");
        writer.write(record);
      }
    }
  }

  /**
   * Rejects unsupported operands at JDBC boundaries with a classified error.
   *
   * @param expression
   *          unsupported arithmetic to execute
   * @throws Exception
   *           if opening the connection fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "d + 1", "DATE '2024-01-01' + 1", "1 + d", "d - 1", "1 - d", "d * 2", "d / 2", "d + d",
      "(d - d) + INTERVAL '1 day'", "INTERVAL '1 day' + (d - d)", "(d - d) - INTERVAL '1 day'", "d - '2024-01-01'"
  })
  void unsupportedArithmeticRaisesSqlException(String expression) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT " + expression + " AS x FROM small WHERE id = 0",
          "SELECT t.x FROM (SELECT " + expression + " AS x FROM small WHERE id = 0) t",
          "SELECT id FROM small WHERE id = 0 AND " + expression + " IS NOT NULL")) {
        var failure = assertThrows(SQLException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            result.next();
            result.getObject(1);
          }
        }, sql);
        assertEquals("42000", failure.getSQLState(), sql);
        assertTrue(failure.getMessage().contains("Unsupported temporal arithmetic"), failure::getMessage);
      }
    }
  }

  /**
   * Classifies subtraction between TIME and a date-bearing value as unsupported
   * arithmetic, including predicates evaluated while reading physical rows.
   *
   * @param expression
   *          mixed TIME subtraction to execute
   * @throws Exception
   *           if opening the connection fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "DATE '2024-01-02' - TIME '10:00:00'", "TIME '10:00:00' - DATE '2024-01-02'",
      "TIMESTAMP '2024-01-02 00:00:00' - TIME '10:00:00'", "TIME '10:00:00' - TIMESTAMP '2024-01-02 00:00:00'"
  })
  void mixedTimeDifferencesRaiseSyntaxErrors(String expression) throws Exception {
    String projection = "SELECT " + expression + " AS x FROM small WHERE id = 0";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT " + expression, projection, "SELECT * FROM (" + projection + ") t",
          "WITH t AS (" + projection + ") SELECT * FROM t",
          "SELECT id FROM small WHERE " + expression + " > INTERVAL '1' HOUR")) {
        var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            result.next();
            result.getObject(1);
          }
        }, sql);
        assertEquals("42000", failure.getSQLState(), sql);
        assertTrue(failure.getMessage().contains("Unsupported temporal arithmetic - between"), failure::getMessage);
        assertTrue(failure.getMessage().contains("TIME"), failure::getMessage);
        assertFalse(failure.getMessage().contains("java.time"), failure::getMessage);
      }
    }
  }

  /**
   * Classifies subtraction between datetime values with different primary
   * datetime fields as unsupported arithmetic. Items of datetime type are
   * comparable only if they have the same fields (ISO/IEC 9075-2:2011 4.6.2), and
   * the 6.31 grammar offers no datetime difference at all, so DATE paired with
   * TIMESTAMP has no supported result.
   *
   * @param expression
   *          mixed-field subtraction to execute
   * @throws Exception
   *           if opening the connection fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "DATE '2024-01-02' - TIMESTAMP '2024-01-01 12:00:00'", "TIMESTAMP '2024-01-02 12:00:00' - DATE '2024-01-01'",
      "d - ts1", "ts1 - d"
  })
  void mixedFieldDifferencesRaiseSyntaxErrors(String expression) throws Exception {
    String projection = "SELECT " + expression + " AS x FROM small WHERE id = 0";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT " + expression + " FROM small", projection,
          "SELECT * FROM (" + projection + ") t", "WITH t AS (" + projection + ") SELECT * FROM t",
          "SELECT id FROM small WHERE " + expression + " > INTERVAL '1' HOUR")) {
        var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            result.next();
            result.getObject(1);
          }
        }, sql);
        assertEquals("42000", failure.getSQLState(), sql);
        assertTrue(failure.getMessage().contains("Unsupported temporal arithmetic - between"), failure::getMessage);
        assertTrue(failure.getMessage().contains("DATE"), failure::getMessage);
        assertTrue(failure.getMessage().contains("TIMESTAMP"), failure::getMessage);
        assertFalse(failure.getMessage().contains("java.time"), failure::getMessage);
      }
    }
  }

  /**
   * Preserves non-DATE temporal differences as interval values across JDBC and
   * materialization boundaries, including nested UNNEST arrays.
   *
   * @param expression
   *          temporal difference expression
   * @throws Exception
   *           if opening the connection fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "CAST('2024-01-02 00:00:00' AS TIMESTAMP) - CAST('2024-01-01 00:00:00' AS TIMESTAMP)",
      "TIME '12:00:00' - TIME '10:00:00'", "CURRENT_TIMESTAMP - CURRENT_TIMESTAMP", "CURRENT_TIME - CURRENT_TIME",
      "-(TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00')",
      "INTERVAL '1' HOUR + (TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00')",
      "ARRAY[TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00']", "INTERVAL '1' DAY",
      "INTERVAL '1' DAY - INTERVAL '1' HOUR", "INTERVAL '1' DAY + INTERVAL '1' HOUR", "INTERVAL '14' MONTH"
  })
  void intervalOutputRetainsIntervals(String expression) throws Exception {
    String projection = "SELECT " + expression + " AS x FROM small WHERE id = 0";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT " + expression, projection, "SELECT * FROM (" + projection + ") t",
          "WITH t AS (" + projection + ") SELECT * FROM t", "SELECT * FROM (VALUES (" + expression + ")) t(x)",
          "SELECT * FROM UNNEST(ARRAY[" + expression + "]) AS u(x)",
          "SELECT * FROM UNNEST(ARRAY[ARRAY[" + expression + "]]) AS u(x)")) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next(), sql);
          Object value = result.getObject(1);
          while (value instanceof Object[] array) {
            assertEquals(1, array.length, sql);
            value = array[0];
          }
          assertInstanceOf(TemporalInterval.class, value, sql);
          assertFalse(result.getString(1).contains("TemporalInterval["), sql);
          assertFalse(result.next(), sql);
        }
      }
    }
  }

  /**
   * Preserves interval arrays while allowing COUNT and ordinality-only output.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void unnestPreservesMixedDifferencesAndOrdinalityOnlyOutput() throws Exception {
    String difference = "TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00'";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      try (var result = statement
          .executeQuery("SELECT * FROM UNNEST(ARRAY[INTERVAL '1' DAY, " + difference + "]) AS u(x)")) {
        for (int row = 0; row < 2; row++) {
          assertTrue(result.next());
          TemporalInterval interval = assertInstanceOf(TemporalInterval.class, result.getObject(1));
          assertEquals(Duration.ofDays(1), interval.toDuration());
          assertEquals("1 00:00:00", result.getString(1));
        }
        assertFalse(result.next());
      }
      for (String sql : List.of("SELECT COUNT(*) FROM UNNEST(ARRAY[" + difference + "]) AS u(x)",
          "SELECT n FROM UNNEST(ARRAY[" + difference + "]) WITH ORDINALITY AS u(x, n)")) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next(), sql);
          assertEquals(1, result.getInt(1), sql);
          assertFalse(result.next(), sql);
        }
      }
    }
  }

  /**
   * Preserves comparisons, filtering, extraction, and sorting of internal
   * differences while exposing only ordinary JDBC values.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void temporalDifferencesRemainUsableInsideEngine() throws Exception {
    String difference = "(TIMESTAMP '2024-01-03 00:00:00' - TIMESTAMP '2024-01-01 00:00:00')";
    String projection = "SELECT " + difference + " > INTERVAL '1' HOUR AS longer, " + "EXTRACT(DAY FROM " + difference
        + ") AS days, " + "EXTRACT(HOUR FROM TIME '12:00:00' - TIME '10:00:00') AS hours " + "FROM small WHERE "
        + difference + " > INTERVAL '1' HOUR ORDER BY " + difference;
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of(projection, "SELECT * FROM (" + projection + ") t",
          "WITH t AS (" + projection + ") SELECT * FROM t")) {
        try (var result = statement.executeQuery(sql)) {
          for (int row = 0; row < 2; row++) {
            assertTrue(result.next(), sql);
            assertEquals(true, result.getObject(1), sql);
            assertEquals(2L, result.getObject(2), sql);
            assertEquals(2L, result.getObject(3), sql);
          }
          assertFalse(result.next(), sql);
        }
      }
    }
  }

  /**
   * Preserves interval values through getters, materialization, and predicate
   * subqueries without exposing diagnostic text.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void temporalDifferenceOutputSurvivesMaterialization() throws Exception {
    String difference = "TIMESTAMP '2024-01-03 00:00:00' - TIMESTAMP '2024-01-01 00:00:00'";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT " + difference, "SELECT MAX(" + difference + ") FROM small",
          "SELECT x FROM (SELECT " + difference + " AS x) t",
          "WITH t AS (SELECT " + difference + " AS x) SELECT x FROM t")) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next(), sql);
          assertEquals(Duration.ofDays(2), assertInstanceOf(TemporalInterval.class, result.getObject(1)).toDuration());
          assertEquals("2 00:00:00", result.getString(1), sql);
        }
      }
      for (String sql : List.of("SELECT EXTRACT(DAY FROM x) FROM (SELECT " + difference + " AS x) t",
          "WITH t AS (SELECT " + difference + " AS x) SELECT EXTRACT(DAY FROM x) FROM t",
          "SELECT EXTRACT(DAY FROM x) FROM (VALUES (" + difference + ")) t(x)",
          "SELECT EXTRACT(DAY FROM x) FROM UNNEST(ARRAY[" + difference + "]) u(x)")) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next(), sql);
          assertEquals(2, result.getInt(1), sql);
        }
      }
      for (String sql : List.of("WITH t AS (SELECT " + difference + " AS x) SELECT x > INTERVAL '1' HOUR FROM t",
          "SELECT " + difference + " IN (SELECT " + difference + " FROM small)",
          "SELECT (SELECT MAX(" + difference + ") FROM small) > INTERVAL '1' HOUR")) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next(), sql);
          assertTrue(result.getBoolean(1), sql);
        }
      }
    }
  }

  /**
   * Reports stable interval metadata and typed getters for physical temporal
   * arithmetic, including empty materialized queries and LATERAL inputs.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void intervalMetadataAndTypedGetters() throws Exception {
    String projection = "SELECT ts2 - ts1 AS x FROM small WHERE id = 0";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of(projection, "SELECT x FROM (" + projection + ") t",
          "WITH t AS (" + projection + ") SELECT x FROM t", projection + " UNION ALL " + projection,
          "SELECT x FROM small s CROSS JOIN LATERAL "
              + "(SELECT q.ts2 - q.ts1 AS x FROM small q WHERE q.id = s.id) t WHERE s.id = 0")) {
        try (var result = statement.executeQuery(sql)) {
          assertEquals(Types.OTHER, result.getMetaData().getColumnType(1), sql);
          assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1), sql);
          assertEquals(TemporalInterval.class.getName(), result.getMetaData().getColumnClassName(1), sql);
          assertTrue(result.next(), sql);
          assertEquals(Duration.ofDays(1), result.getObject(1, TemporalInterval.class).toDuration(), sql);
          assertEquals(result.getObject(1), result.getObject("x", TemporalInterval.class), sql);
          assertEquals("1 00:00:00.000", result.getObject("x", String.class), sql);
        }
      }
      for (String sql : List.of("SELECT ts2 - ts1 AS x FROM small WHERE id = 99",
          "SELECT x FROM (SELECT ts2 - ts1 AS x FROM small WHERE id = 99) t")) {
        try (var result = statement.executeQuery(sql)) {
          assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1), sql);
          assertEquals(TemporalInterval.class.getName(), result.getMetaData().getColumnClassName(1), sql);
          assertFalse(result.next(), sql);
        }
      }
      try (var result = statement.executeQuery("SELECT INTERVAL '14' MONTH AS x")) {
        assertTrue(result.next());
        assertEquals("14", result.getString(1));
        assertEquals(TemporalInterval.class.getName(), result.getMetaData().getColumnClassName(1));
      }
    }
  }

  /**
   * Applies SQL default cast precision before interval output and
   * materialization.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void characterTimestampCastsUseDefaultPrecision() throws Exception {
    String expression = "CAST(timestamp_text AS TIMESTAMP) - ts1";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT " + expression + " AS x FROM small",
          "SELECT x FROM (SELECT " + expression + " AS x FROM small) q",
          "SELECT LAG(" + expression + ") OVER (ORDER BY id) AS x FROM small",
          "SELECT " + expression + " AS x FROM small UNION ALL SELECT ts2 - ts1 FROM small",
          "SELECT CAST(timestamp_text AS TIMESTAMP) - TIMESTAMP '2024-01-01 00:00:00' AS x FROM small",
          "SELECT COALESCE(CAST(timestamp_text AS TIMESTAMP), ts2) - ts1 AS x FROM small",
          "SELECT (SELECT MAX(CAST(timestamp_text AS TIMESTAMP)) FROM small) - ts1 AS x FROM small")) {
        try (var result = statement.executeQuery(sql)) {
          assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1), sql);
          while (result.next()) {
            Object value = result.getObject(1);
            if (value != null) {
              TemporalInterval interval = assertInstanceOf(TemporalInterval.class, value, sql);
              assertTrue(interval.duration().getNano() == 123456000 || interval.duration().getNano() == 0, sql);
              assertTrue(List.of("1 00:00:00.123456", "1 00:00:00.000000").contains(result.getString(1)), sql);
            }
          }
        }
      }
      try (var result = statement
          .executeQuery("SELECT CAST(timestamp_text AS TIMESTAMP), " + "CAST('12:34:56.789' AS TIME) FROM small")) {
        assertTrue(result.next());
        assertEquals(123456000, result.getTimestamp(1).getNanos());
        assertEquals(0, result.getObject(2, java.time.LocalTime.class).getNano());
      }
    }
  }

  /**
   * Preserves narrow numeric metadata for grouped expressions, even without rows.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void groupedNarrowNumericTypesKeepTheirDeclaration() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String type : List.of("SMALLINT", "TINYINT")) {
        int jdbcType = "SMALLINT".equals(type) ? Types.SMALLINT : Types.TINYINT;
        Class<?> javaType = "SMALLINT".equals(type) ? Short.class : Byte.class;
        for (String predicate : List.of("id >= 0", "id > 5")) {
          String expression = "CAST(id AS " + type + ")";
          try (var result = statement.executeQuery(
              "SELECT " + expression + " AS g, COUNT(*) FROM small WHERE " + predicate + " GROUP BY " + expression)) {
            assertEquals(jdbcType, result.getMetaData().getColumnType(1));
            assertEquals(type, result.getMetaData().getColumnTypeName(1));
            assertEquals(javaType.getName(), result.getMetaData().getColumnClassName(1));
            while (result.next()) {
              assertInstanceOf(javaType, result.getObject(1));
            }
          }
        }
      }
    }
  }

  /**
   * Classifies invalid interval literals independently of input cardinality.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void invalidIntervalLiteralHasSyntaxStateOverEmptyInput() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String predicate : List.of("id > 5", "id >= 0")) {
        SQLException failure = assertThrows(SQLException.class, () -> {
          try (var result = statement.executeQuery("SELECT INTERVAL '1.5' DAY AS x FROM small WHERE " + predicate)) {
            result.getMetaData().getColumnType(1);
            while (result.next()) {
              result.getString(1);
            }
          }
        });
        assertTrue(failure.getSQLState().startsWith("42"), failure.toString());
      }
    }
  }

  /**
   * Preserves interval declarations independently of row values and cardinality.
   *
   * @param expression
   *          interval expression whose metadata must remain stable
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "(ts2 - ts1)", "(((ts2 - ts1)))", "CASE WHEN id = 0 THEN ts2 - ts1 END", "COALESCE(NULL, ts2 - ts1)",
      "NULLIF(ts2 - ts1, INTERVAL '1' DAY)", "NULLIF(NULL, ts2 - ts1)", "MIN(ts2 - ts1)", "MAX(ts2 - ts1)",
      "MIN(ts2 - ts1) OVER ()", "MAX(ts2 - ts1) OVER ()", "NTH_VALUE(ts2 - ts1, 1) OVER (ORDER BY id)",
      "LAG(ts2 - ts1) OVER (ORDER BY id)", "LEAD(ts2 - ts1) OVER (ORDER BY id)",
      "FIRST_VALUE(ts2 - ts1) OVER (ORDER BY id)", "LAST_VALUE(ts2 - ts1) OVER (ORDER BY id)",
      "(SELECT MAX(b.ts2 - b.ts1) FROM small b)", "COALESCE(ts2, ts1) - ts1",
      "CASE WHEN id = 0 THEN ts2 ELSE ts1 END - ts1", "NULLIF(ts2, ts1) - ts1",
      "(SELECT MAX(b.ts2) FROM small b) - ts1", "LAG(ts2) OVER (ORDER BY id) - ts1"
  })
  void intervalExpressionMetadataDoesNotDependOnRows(String expression) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String predicate : List.of("id > 5", "id = 1", "id >= 0")) {
        String projection = "SELECT " + expression + " AS x FROM small WHERE " + predicate;
        for (String sql : List.of(projection, "SELECT DISTINCT x FROM (" + projection + ") q",
            "WITH q AS (" + projection + ") SELECT x FROM q")) {
          try (var result = statement.executeQuery(sql)) {
            assertEquals(Types.OTHER, result.getMetaData().getColumnType(1), sql);
            assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1), sql);
            assertEquals(TemporalInterval.class.getName(), result.getMetaData().getColumnClassName(1), sql);
            while (result.next()) {
              Object value = result.getObject(1);
              if (value != null) {
                assertInstanceOf(TemporalInterval.class, value, sql);
              }
            }
          }
        }
      }
    }
  }

  /**
   * Uses one common field range for conditional, VALUES, and set-operation
   * columns.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void intervalColumnsUseCommonFieldsAndPrecision() throws Exception {
    String choice = "CASE WHEN id = 0 THEN INTERVAL '1' DAY ELSE INTERVAL '36' HOUR END";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String source : List.of("SELECT " + choice + " AS x FROM small",
          "SELECT COALESCE(CASE WHEN id = 0 THEN INTERVAL '1' DAY END, INTERVAL '36' HOUR) AS x FROM small",
          "SELECT INTERVAL '1' DAY AS x UNION ALL SELECT INTERVAL '36' HOUR",
          "SELECT INTERVAL '36' HOUR AS x UNION ALL SELECT INTERVAL '1' DAY",
          "SELECT x FROM (VALUES (INTERVAL '1' DAY), (INTERVAL '36' HOUR)) v(x)")) {
        for (String sql : List.of("SELECT x FROM (" + source + ") q ORDER BY x",
            "WITH q AS (" + source + ") SELECT x FROM q ORDER BY x")) {
          try (var result = statement.executeQuery(sql)) {
            for (String expected : List.of("1 00", "1 12")) {
              assertTrue(result.next(), sql);
              assertEquals(expected, result.getString(1), sql);
              assertEquals(se.alipsa.jparq.helper.IntervalQualifier.DAY_TO_HOUR,
                  result.getObject(1, TemporalInterval.class).qualifier(), sql);
            }
            assertFalse(result.next(), sql);
          }
        }
      }
      for (String source : List.of("SELECT " + choice + " AS x FROM small WHERE id = 0",
          "SELECT INTERVAL '1' DAY AS x UNION ALL SELECT INTERVAL '36' HOUR FROM small WHERE id > 5")) {
        try (var result = statement.executeQuery("SELECT x FROM (" + source + ") q")) {
          assertTrue(result.next(), source);
          assertEquals("1 00", result.getString(1), source);
          assertFalse(result.next(), source);
        }
      }
      for (String source : List.of("SELECT INTERVAL '24' HOUR AS x UNION SELECT INTERVAL '1' DAY",
          "SELECT INTERVAL '1' DAY AS x UNION SELECT INTERVAL '24' HOUR")) {
        try (var result = statement.executeQuery("SELECT x FROM (" + source + ") q")) {
          assertTrue(result.next(), source);
          assertEquals("1 00", result.getString(1), source);
          assertFalse(result.next(), source);
        }
      }
      try (var result = statement.executeQuery("SELECT CAST(" + choice + " AS VARCHAR) FROM small ORDER BY id")) {
        assertTrue(result.next());
        assertEquals("1 00", result.getString(1));
        assertTrue(result.next());
        assertEquals("1 12", result.getString(1));
      }
      try (var result = statement.executeQuery("SELECT ARRAY[INTERVAL '1' DAY, INTERVAL '36' HOUR]")) {
        assertTrue(result.next());
        assertEquals("[1 00, 1 12]", result.getString(1));
      }
      try (var result = statement.executeQuery("SELECT CAST(b AS TIMESTAMP) - CAST(a AS TIMESTAMP) "
          + "FROM (VALUES (TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-02 00:00:00.5')) q(a, b)")) {
        assertTrue(result.next());
        assertEquals("1 00:00:00.500000", result.getString(1));
      }
      try (var result = statement.executeQuery(
          "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00.5' AS TIMESTAMP(0)) - TIMESTAMP '2024-01-01 00:00:00'")) {
        assertTrue(result.next());
        assertEquals("0 00:00:00", result.getString(1));
      }
      try (var result = statement.executeQuery("SELECT CAST(TIME '12:00:00.5' AS TIME(0)) - TIME '12:00:00'")) {
        assertTrue(result.next());
        assertEquals("0:00:00", result.getString(1));
      }
      String fractional = "TIMESTAMP '2024-01-02 00:00:00.5' - TIMESTAMP '2024-01-01 00:00:00'";
      String whole = "TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00'";
      for (String source : List.of("SELECT x FROM (VALUES (" + fractional + "), (" + whole + ")) v(x)",
          "SELECT " + fractional + " AS x UNION ALL SELECT " + whole,
          "SELECT CASE WHEN id = 0 THEN " + fractional + " ELSE " + whole + " END AS x FROM small")) {
        try (var result = statement.executeQuery("SELECT x FROM (" + source + ") q ORDER BY x")) {
          for (String expected : List.of("1 00:00:00.0", "1 00:00:00.5")) {
            assertTrue(result.next(), source);
            assertEquals(expected, result.getString(1), source);
            assertEquals(1, result.getObject(1, TemporalInterval.class).fractionalPrecision(), source);
          }
          assertFalse(result.next(), source);
        }
      }
    }
  }

  /**
   * Retains interval declarations for empty top-level and nested set operations.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void emptyIntervalSetOperationsKeepMetadata() throws Exception {
    String branch = "SELECT ts2 - ts1 AS x FROM small WHERE id > 5";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String operation : List.of("UNION", "UNION ALL", "INTERSECT", "EXCEPT")) {
        String set = branch + " " + operation + " " + branch;
        for (String sql : List.of(set, "SELECT x FROM (" + set + ") q", "WITH q AS (" + set + ") SELECT x FROM q",
            "SELECT (" + set + ") AS x")) {
          try (var result = statement.executeQuery(sql)) {
            assertEquals(Types.OTHER, result.getMetaData().getColumnType(1), sql);
            assertEquals("INTERVAL", result.getMetaData().getColumnTypeName(1), sql);
            assertEquals(TemporalInterval.class.getName(), result.getMetaData().getColumnClassName(1), sql);
            while (result.next()) {
              assertNull(result.getObject(1), sql);
            }
          }
        }
      }
      try (var result = statement.executeQuery("SELECT id, COUNT(*) FROM small WHERE id > 5 GROUP BY id")) {
        assertEquals(Types.INTEGER, result.getMetaData().getColumnType(1));
        assertEquals(Integer.class.getName(), result.getMetaData().getColumnClassName(1));
        assertEquals(Types.BIGINT, result.getMetaData().getColumnType(2));
        assertEquals(Long.class.getName(), result.getMetaData().getColumnClassName(2));
        assertFalse(result.next());
      }
      try (var result = statement.executeQuery("SELECT id > 0 AS id, COUNT(*) FROM small WHERE id > 5 GROUP BY id")) {
        assertEquals(Types.BOOLEAN, result.getMetaData().getColumnType(1));
        assertEquals(Boolean.class.getName(), result.getMetaData().getColumnClassName(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Uses interval values for set keys and ORDER BY expressions instead of text.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void intervalSetKeysAndOrderingRetainTypes() throws Exception {
    String difference = "TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00'";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      try (var result = statement
          .executeQuery("SELECT COUNT(*) FROM (SELECT " + difference + " AS x UNION SELECT INTERVAL '1' DAY AS x) t")) {
        assertTrue(result.next());
        assertEquals(1, result.getInt(1));
      }
      try (var result = statement.executeQuery(
          "SELECT INTERVAL '2' DAY AS x UNION ALL SELECT " + difference + " AS x ORDER BY EXTRACT(DAY FROM x)")) {
        assertTrue(result.next());
        assertEquals("1 00:00:00", result.getString(1));
        assertTrue(result.next());
        assertEquals("2 00:00:00", result.getString(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Exposes intervals through JDBC text and explicit character casts.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void intervalCharacterCastsUseSqlText() throws Exception {
    String difference = "TIMESTAMP '2024-01-02 00:00:00.123456789' - TIMESTAMP '2024-01-01 00:00:00'";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String type : List.of("VARCHAR", "CLOB")) {
        try (var result = statement.executeQuery("SELECT CAST((" + difference + ") AS " + type + ")")) {
          assertTrue(result.next());
          assertEquals("1 00:00:00.123456789", result.getString(1));
        }
      }
      var failure = assertThrows(java.sql.SQLDataException.class, () -> {
        try (var result = statement.executeQuery("SELECT CAST((" + difference + ") AS VARCHAR(5))")) {
          assertTrue(result.next());
          result.getObject(1);
        }
      });
      assertEquals("22001", failure.getSQLState());
    }
  }

  /**
   * Retains source interval units and fractional precision through
   * materialization.
   *
   * @param expression
   *          interval literal or arithmetic expression
   * @param expected
   *          expected value text
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "INTERVAL '90' MINUTE|90", "INTERVAL '-90' MINUTE|-90", "INTERVAL '25' HOUR|25", "INTERVAL '27' MONTH|27",
      "INTERVAL '2' YEAR|2", "INTERVAL '0' MONTH|0", "INTERVAL '1.2300' SECOND|1.2300",
      "INTERVAL '1.2' SECOND(2,3)|1.200", "INTERVAL '1 02:03:04.500' DAY TO SECOND|1 02:03:04.500",
      "INTERVAL '-1 02:03:04.500' DAY TO SECOND|-1 02:03:04.500", "INTERVAL '1' DAY - INTERVAL '1' HOUR|0 23"
  })
  void intervalTextRetainsSourceFields(String expression, String expected) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      String projection = "SELECT " + expression + " AS x";
      for (String sql : List.of(projection, "SELECT x FROM (" + projection + ") q",
          "WITH q AS (" + projection + ") SELECT x FROM q", "SELECT x FROM UNNEST(ARRAY[" + expression + "]) u(x)",
          "SELECT CAST(x AS VARCHAR) FROM (" + projection + ") q")) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next(), sql);
          assertEquals(expected, result.getString(1), sql);
        }
      }
    }
  }

  /**
   * Rejects lossy numeric, datetime, and interval character casts with 22001.
   *
   * @param expression
   *          source whose text exceeds one character
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "INTERVAL '90' MINUTE", "12345", "12.34", "DATE '2024-01-02'", "TIME '12:34:56'",
      "TIMESTAMP '2024-01-02 12:34:56'"
  })
  void nonCharacterCastsCannotTruncate(String expression) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String type : List.of("VARCHAR(1)", "CHAR(1)", "CHAR")) {
        String projection = "SELECT CAST(" + expression + " AS " + type + ") AS x";
        for (String sql : List.of(projection, "SELECT x FROM (" + projection + ") q",
            "WITH q AS (" + projection + ") SELECT x FROM q")) {
          var failure = assertThrows(java.sql.SQLDataException.class, () -> {
            try (var result = statement.executeQuery(sql)) {
              assertTrue(result.next());
              result.getString(1);
            }
          }, sql);
          assertEquals("22001", failure.getSQLState(), sql);
        }
      }
    }
  }

  /**
   * Uses SQL interval text in JSON values, including nested arrays.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void intervalJsonValuesUseSqlText() throws Exception {
    String difference = "TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00'";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT JSON_OBJECT('a' VALUE (" + difference + "))")) {
        assertTrue(result.next());
        assertEquals("{\"a\":\"1 00:00:00\"}", result.getString(1));
      }
      for (String sql : List.of("SELECT JSON_ARRAY(ARRAY[" + difference + "])",
          "SELECT JSON_ARRAY(x) FROM (SELECT ARRAY[" + difference + "] AS x) t")) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next());
          assertEquals("[[\"1 00:00:00\"]]", result.getString(1));
        }
      }
    }
  }

  /**
   * Rejects implicit interval operands in string operations with a SQL type
   * error.
   *
   * @param template
   *          text-consuming SQL expression with one difference placeholder
   * @throws Exception
   *           if opening the connection fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "%s || ''", "'' || %s", "CONCAT('x', %s)", "UPPER(%s)", "LOWER(%s)", "LENGTH(%s)", "OCTET_LENGTH(%s)",
      "ASCII(%s)", "STRING_AGG(%s, ',')", "%s LIKE 'Temporal%%'"
  })
  void temporalDifferencesCannotBeConvertedToText(String template) throws Exception {
    String difference = "(TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00')";
    String projection = "SELECT " + template.formatted(difference) + " AS x FROM small";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of(projection, "SELECT * FROM (" + projection + ") t",
          "WITH t AS (" + projection + ") SELECT * FROM t")) {
        var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            result.next();
            result.getObject(1);
          }
        }, sql);
        assertEquals("42000", failure.getSQLState(), sql);
        assertTrue(failure.getMessage().contains("INTERVAL requires"), failure::getMessage);
      }
    }
  }

  /**
   * Rejects comparisons that would coerce a difference to diagnostic text,
   * including reversed operands and comparisons inside predicates and HAVING.
   *
   * @param operator
   *          comparison operator to exercise
   * @throws Exception
   *           if opening the connection fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "=", "<>", "!=", "<", ">", "<=", ">="
  })
  void temporalDifferencesCannotBeComparedWithText(String operator) throws Exception {
    String difference = "(TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00')";
    String text = "'TemporalInterval[period=P0D, duration=PT24H]'";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String comparison : List.of(difference + " " + operator + " " + text,
          text + " " + operator + " " + difference, "ARRAY[" + difference + "] " + operator + " ARRAY[" + text + "]")) {
        String projection = "SELECT " + comparison + " AS x FROM small";
        for (String sql : List.of(projection, "SELECT * FROM (" + projection + ") t",
            "WITH t AS (" + projection + ") SELECT * FROM t", "SELECT id FROM small WHERE " + comparison,
            "SELECT id FROM small GROUP BY id HAVING " + comparison)) {
          var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
            try (var result = statement.executeQuery(sql)) {
              while (result.next()) {
                result.getObject(1);
              }
            }
          }, sql);
          assertEquals("42000", failure.getSQLState(), sql);
          assertTrue(failure.getMessage().contains("INTERVAL requires"), failure::getMessage);
        }
      }
    }
  }

  /**
   * Rejects schema-driven coercion of a difference to a VARCHAR column before
   * predicate and join comparisons can consume its internal text.
   *
   * @param operator
   *          comparison operator to exercise
   * @throws Exception
   *           if opening the connection fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "=", "<>", "!=", "<", ">", "<=", ">="
  })
  void temporalDifferencesCannotBeComparedWithVarcharColumns(String operator) throws Exception {
    String difference = "(TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00')";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String comparison : List.of(difference + " " + operator + " b.s", "b.s " + operator + " " + difference)) {
        for (String sql : List.of("SELECT COUNT(*) FROM small b WHERE " + comparison,
            "SELECT COUNT(*) FROM small a JOIN (SELECT s FROM small WHERE id = 0) b ON " + comparison,
            "SELECT COUNT(*) FROM small a, (SELECT s FROM small WHERE id = 0) b WHERE " + comparison)) {
          var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
            try (var result = statement.executeQuery(sql)) {
              result.next();
              result.getObject(1);
            }
          }, sql);
          assertEquals("42000", failure.getSQLState(), sql);
          assertTrue(failure.getMessage().contains("INTERVAL requires"), failure::getMessage);
        }
      }
    }
  }

  /**
   * Applies the same text-conversion restriction to window ordering over mixed
   * temporal-difference and text values.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void windowOrderingCannotCompareTemporalDifferenceText() throws Exception {
    String difference = "TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00'";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String expression : List.of("CASE WHEN id = 0 THEN " + difference + " ELSE 'A' END",
          "CASE WHEN id = 0 THEN 'A' ELSE " + difference + " END")) {
        String sql = "SELECT ROW_NUMBER() OVER (ORDER BY " + expression + ") FROM small";
        var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            result.next();
            result.getObject(1);
          }
        }, sql);
        assertEquals("42000", failure.getSQLState(), sql);
      }
    }
  }

  /**
   * Checks row existence without reading unused temporal difference projections,
   * including correlated predicates and HAVING.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void existsDoesNotReadTemporalDifferenceOutput() throws Exception {
    String difference = "TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00'";
    String subquery = "SELECT " + difference + " FROM small t";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT id FROM small WHERE EXISTS (" + subquery + ") ORDER BY id",
          "SELECT id FROM small s WHERE EXISTS (" + subquery + " WHERE t.id = s.id) ORDER BY id",
          "SELECT id FROM small WHERE NOT EXISTS (" + subquery + " WHERE id = 99) ORDER BY id",
          "SELECT id FROM small GROUP BY id HAVING EXISTS (" + subquery + ") ORDER BY id")) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next(), sql);
          assertEquals(0, result.getInt(1), sql);
          assertTrue(result.next(), sql);
          assertEquals(1, result.getInt(1), sql);
          assertFalse(result.next(), sql);
        }
      }
      try (var result = statement.executeQuery("SELECT id FROM small WHERE EXISTS (" + subquery + " WHERE id = 99)")) {
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks SQL row existence for set operations containing interval values.
   *
   * @param operation
   *          set operator joining the branches
   * @throws Exception
   *           if opening the connection fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNION", "UNION ALL", "INTERSECT", "EXCEPT"
  })
  void existsSetOperationsPreserveTemporalDifferenceOutput(String operation) throws Exception {
    String difference = "TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00'";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String predicate : List.of("", " WHERE t.id = s.id")) {
        String branch = "SELECT " + difference + " FROM small t" + predicate;
        String sql = "SELECT id FROM small s WHERE EXISTS (" + branch + " " + operation + " " + branch
            + ") ORDER BY id";
        try (var result = statement.executeQuery(sql)) {
          if ("EXCEPT".equals(operation)) {
            assertFalse(result.next(), sql);
          } else {
            assertTrue(result.next(), sql);
            assertEquals(0, result.getInt(1), sql);
            assertTrue(result.next(), sql);
            assertEquals(1, result.getInt(1), sql);
            assertFalse(result.next(), sql);
          }
        }
      }
    }
  }

  /**
   * Preserves interval output when an interval literal ties for MIN/MAX,
   * regardless of input order, in grouped aggregates and window frames.
   *
   * @param function
   *          aggregate function to evaluate
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "MIN", "MAX"
  })
  void temporalDifferenceExtremumTiesRetainProvenance(String function) throws Exception {
    String difference = "TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00'";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (int differenceId : List.of(0, 1)) {
        String argument = "CASE WHEN id = " + differenceId + " THEN " + difference + " ELSE INTERVAL '1' DAY END";
        for (String window : List.of("", " OVER ()",
            " OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)")) {
          String expression = function + "(" + argument + ")" + window;
          String sql = "SELECT " + expression + " FROM small";
          try (var result = statement.executeQuery(sql)) {
            assertTrue(result.next(), sql);
            assertEquals(Duration.ofDays(1),
                assertInstanceOf(TemporalInterval.class, result.getObject(1)).toDuration());
            assertEquals("1 00:00:00", result.getString(1), sql);
          }
          try (var result = statement.executeQuery("SELECT EXTRACT(DAY FROM " + expression + ") FROM small")) {
            assertTrue(result.next());
            assertEquals(1, result.getInt(1));
          }
        }
      }
      try (var result = statement
          .executeQuery("SELECT EXTRACT(DAY FROM " + function + "(INTERVAL '1' DAY)) FROM small")) {
        assertTrue(result.next());
        assertEquals(1, result.getInt(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Retains NULL propagation for non-DATE temporal subtraction.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void nullTemporalDifferencesRemainNull() throws Exception {
    String projection = "SELECT CAST(NULL AS TIMESTAMP) - TIMESTAMP '2024-01-01 00:00:00' AS a, "
        + "TIME '12:00:00' - CAST(NULL AS TIME) AS b";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of(projection, "SELECT * FROM (" + projection + ") t",
          "WITH t AS (" + projection + ") SELECT * FROM t")) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next());
          assertNull(result.getObject(1));
          assertTrue(result.wasNull());
          assertNull(result.getObject(2));
          assertTrue(result.wasNull());
          assertFalse(result.next());
        }
      }
    }
  }

  /**
   * Preserves signed calendar-day counts through derived tables and CTEs.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void dateDifferencesRemainNumeric() throws Exception {
    String projection = "SELECT d - DATE '2024-02-28' AS forward_days, "
        + "DATE '2024-02-28' - d AS backward_days, d - d AS zero_days FROM small";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of(projection, "SELECT * FROM (" + projection + ") t",
          "WITH t AS (" + projection + ") SELECT * FROM t")) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next());
          assertEquals(2L, result.getObject(1));
          assertEquals(-2L, result.getObject(2));
          assertEquals(0L, result.getObject(3));
          assertEquals(Types.BIGINT, result.getMetaData().getColumnType(1));
          assertTrue(result.next());
          assertNull(result.getObject(1));
          assertTrue(result.wasNull());
          assertNull(result.getObject(2));
          assertNull(result.getObject(3));
          assertFalse(result.next());
        }
      }
    }
  }

  /**
   * Reports day-count metadata before reading rows, including empty results and
   * aliases that shadow a source date.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void dayCountMetadataDoesNotDependOnRows() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT d - d AS d FROM small WHERE id = 99",
          "SELECT (d) - CAST('2024-03-01' AS DATE) AS d FROM small WHERE id = 99",
          "SELECT * FROM (SELECT d - d AS d FROM small WHERE id = 99) t",
          "SELECT DATE '2024-03-01' - DATE '2024-02-28' AS d")) {
        try (var result = statement.executeQuery(sql)) {
          assertEquals(Types.BIGINT, result.getMetaData().getColumnType(1), sql);
          assertEquals(Long.class.getName(), result.getMetaData().getColumnClassName(1), sql);
          if (result.next()) {
            assertEquals(2L, result.getObject(1));
          }
        }
      }
    }
  }

  /**
   * Rejects interval comparisons with numeric day counts in either operand order.
   *
   * @param operator
   *          comparison operator
   * @throws Exception
   *           if opening the connection fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      ">", "<", "=", "<>", ">=", "<="
  })
  void dayCountsCannotBeComparedWithIntervals(String operator) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String comparison : List.of("d - DATE '2024-02-01' " + operator + " INTERVAL '7 days'",
          "INTERVAL '7 days' " + operator + " (d - DATE '2024-02-01')")) {
        for (String sql : List.of("SELECT id FROM small WHERE id = 0 AND " + comparison,
            "SELECT " + comparison + " FROM small WHERE id = 0",
            "SELECT CASE d - DATE '2024-02-01' WHEN INTERVAL '29 days' THEN 'y' ELSE 'n' END "
                + "FROM small WHERE id = 0",
            "SELECT CASE INTERVAL '29 days' WHEN d - DATE '2024-02-01' THEN 'y' ELSE 'n' END "
                + "FROM small WHERE id = 0")) {
          var failure = assertThrows(SQLException.class, () -> {
            try (var result = statement.executeQuery(sql)) {
              result.next();
              result.getObject(1);
            }
          }, sql);
          assertEquals("42000", failure.getSQLState(), sql);
          assertTrue(failure.getMessage().contains("compare"), failure::getMessage);
        }
      }
      try (var result = statement.executeQuery("SELECT id FROM small WHERE d - DATE '2024-02-01' > 7")) {
        assertTrue(result.next());
        assertEquals(0, result.getInt(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Preserves metadata and values for parenthesized, current-date, and bound-date
   * differences through materialization and shadowed aliases.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void dayCountShapesPreserveTypes() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String expression : List.of("(d - DATE '2024-02-28')", "((d - DATE '2024-02-28'))", "CURRENT_DATE - d",
          "CURRENT_DATE() - d", "? - d")) {
        for (String filter : List.of("id = 0", "id = 99")) {
          String inner = "SELECT " + expression + " AS d FROM small WHERE " + filter;
          for (String sql : List.of(inner, "SELECT * FROM (" + inner + ") t",
              "WITH t AS (" + inner + ") SELECT * FROM t")) {
            try (var statement = connection.prepareStatement(sql)) {
              if (expression.contains("?")) {
                statement.setDate(1, Date.valueOf("2024-03-03"));
              }
              LocalDate before = LocalDate.now();
              try (var result = statement.executeQuery()) {
                assertEquals(Types.BIGINT, result.getMetaData().getColumnType(1), sql);
                assertEquals(Long.class.getName(), result.getMetaData().getColumnClassName(1), sql);
                if (filter.equals("id = 0")) {
                  assertTrue(result.next(), sql);
                  Object actual = result.getObject(1);
                  if (expression.contains("CURRENT_DATE")) {
                    LocalDate after = LocalDate.now();
                    long beforeDays = java.time.temporal.ChronoUnit.DAYS.between(LocalDate.of(2024, 3, 1), before);
                    long afterDays = java.time.temporal.ChronoUnit.DAYS.between(LocalDate.of(2024, 3, 1), after);
                    assertTrue(Long.valueOf(beforeDays).equals(actual) || Long.valueOf(afterDays).equals(actual), sql);
                  } else {
                    assertEquals(2L, actual, sql);
                  }
                }
                assertFalse(result.next(), sql);
              }
            }
          }
        }
      }
    }
  }

  /**
   * Reports arithmetic types independently of matching source aliases, even for
   * empty inputs and materialization boundaries.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void numericSubtractionUsesExpressionMetadata() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String field : List.of("amt", "id")) {
        for (String expression : List.of(field + " - 1", "(" + field + " - 1)")) {
          for (String filter : List.of("id = 0", "id = 99")) {
            String inner = "SELECT " + expression + " AS " + field + " FROM small WHERE " + filter;
            for (String sql : List.of(inner, "SELECT * FROM (" + inner + ") t",
                "WITH t AS (" + inner + ") SELECT * FROM t")) {
              try (var result = statement.executeQuery(sql)) {
                var metadata = result.getMetaData();
                assertEquals(field.equals("amt") ? Types.DECIMAL : Types.BIGINT, metadata.getColumnType(1), sql);
                if (field.equals("amt")) {
                  assertEquals(11, metadata.getPrecision(1), sql);
                  assertEquals(2, metadata.getScale(1), sql);
                }
                if (sql.equals(inner)) {
                  assertEquals(java.sql.ResultSetMetaData.columnNullableUnknown, metadata.isNullable(1), sql);
                }
                if (filter.equals("id = 0")) {
                  assertTrue(result.next(), sql);
                  if (field.equals("amt")) {
                    assertEquals(new BigDecimal("122.45"), result.getBigDecimal(1), sql);
                  } else {
                    assertEquals(-1, result.getInt(1), sql);
                  }
                }
                assertFalse(result.next(), sql);
              }
            }
          }
        }
      }
    }
  }

  /**
   * Preserves the documented DATE behavior of both JDBC date binding APIs.
   *
   * @param localDate
   *          whether to bind LocalDate using setObject
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      false, true
  })
  void dateParametersRetainDateValues(boolean localDate) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.prepareStatement("SELECT ?, ? + INTERVAL '1 day', EXTRACT(YEAR FROM ?)")) {
      for (int parameter = 1; parameter <= 3; parameter++) {
        if (localDate) {
          statement.setObject(parameter, LocalDate.of(2024, 3, 1));
        } else {
          statement.setDate(parameter, Date.valueOf("2024-03-01"));
        }
      }
      try (var result = statement.executeQuery()) {
        assertTrue(result.next());
        assertEquals(Date.valueOf("2024-03-01"), result.getObject(1));
        assertEquals(Date.valueOf("2024-03-02"), result.getObject(2));
        assertEquals(2024, result.getInt(3));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Reports the datetime operand's JDBC type and Java class for datetime/interval
   * arithmetic before reading rows, including empty inputs, nested arithmetic,
   * interval expressions, and empty scalar subqueries.
   *
   * @param expression
   *          datetime and interval arithmetic expression
   * @param expected
   *          expected ISO value text, or NULL for a typed NULL
   * @param jdbcType
   *          expected JDBC type
   * @param className
   *          expected Java value class
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "ts1 + INTERVAL '1' DAY | 2024-01-02T00:00 | 93 | java.sql.Timestamp",
      "ts1 - INTERVAL '2' HOUR | 2023-12-31T22:00 | 93 | java.sql.Timestamp",
      "INTERVAL '1' DAY + ts1 | 2024-01-02T00:00 | 93 | java.sql.Timestamp",
      "d + INTERVAL '1' DAY | 2024-03-02 | 91 | java.sql.Date",
      "d + INTERVAL '1 day' | 2024-03-02 | 91 | java.sql.Date",
      "d - INTERVAL '2' DAY | 2024-02-28 | 91 | java.sql.Date",
      "(SELECT MAX(d) FROM small WHERE id = 99) + INTERVAL '1' DAY | NULL | 91 | java.sql.Date",
      "TIME '10:00:00' + INTERVAL '1' HOUR | 11:00 | 92 | java.sql.Time",
      "CAST(NULL AS TIMESTAMP) + INTERVAL '1' DAY | NULL | 93 | java.sql.Timestamp",
      "CAST(NULL AS DATE) - INTERVAL '1' DAY | NULL | 91 | java.sql.Date"
  })
  void datetimeIntervalArithmeticReportsDatetimeMetadata(String expression, String expected, int jdbcType,
      String className) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String filter : List.of("id = 0", "id = 99")) {
        String projection = "SELECT " + expression + " AS x FROM small WHERE " + filter;
        for (String sql : List.of(projection, "SELECT * FROM (" + projection + ") q",
            "WITH q AS (" + projection + ") SELECT * FROM q")) {
          try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
            assertEquals(jdbcType, result.getMetaData().getColumnType(1), sql);
            assertEquals(className, result.getMetaData().getColumnClassName(1), sql);
            if (filter.equals("id = 99")) {
              assertFalse(result.next(), sql);
            } else {
              assertTrue(result.next(), sql);
              Object value = result.getObject(1);
              if ("NULL".equals(expected)) {
                assertNull(value, sql);
              } else {
                assertEquals(className, value.getClass().getName(), sql);
                switch (jdbcType) {
                  case Types.DATE -> assertEquals(Date.valueOf(LocalDate.parse(expected)), value, sql);
                  case Types.TIME -> assertEquals(Time.valueOf(expected + ":00"), value, sql);
                  default -> assertEquals(Timestamp.valueOf(LocalDateTime.parse(expected)), value, sql);
                }
              }
              assertFalse(result.next(), sql);
            }
          }
        }
      }
    }
  }

  /**
   * Rejects datetime/interval arithmetic whose interval uses fields absent from
   * the datetime operand, even for empty inputs and typed NULLs (ISO/IEC
   * 9075-2:2011 §6.31 SR 5a).
   *
   * @param expression
   *          datetime and interval arithmetic with incompatible fields
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "d + INTERVAL '24' HOUR", "d + INTERVAL '1 hour'", "d - INTERVAL '1' MINUTE",
      "d + INTERVAL '1' DAY + INTERVAL '1' HOUR", "d + (ts2 - ts1)", "INTERVAL '1 00:00:00' DAY TO SECOND + d",
      "CAST(NULL AS DATE) - INTERVAL '1' SECOND", "TIME '10:00:00' + INTERVAL '1' YEAR",
      "TIME '10:00:00' - INTERVAL '1' DAY", "LOCALTIME + INTERVAL '1' YEAR", "LOCALTIME - INTERVAL '1' DAY",
      "CURRENT_TIME + INTERVAL '1' DAY"
  })
  void arithmeticWithFieldsOutsideDatetimeRaisesSyntaxError(String expression) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String filter : List.of("id = 0", "id = 99")) {
        String projection = "SELECT " + expression + " AS x FROM small WHERE " + filter;
        for (String sql : List.of(projection, "SELECT * FROM (" + projection + ") q",
            "WITH q AS (" + projection + ") SELECT * FROM q")) {
          var failure = assertThrows(SQLException.class, () -> {
            try (var result = statement.executeQuery(sql)) {
              result.next();
              result.getObject(1);
            }
          }, sql);
          assertEquals("42000", failure.getSQLState(), sql);
        }
      }
    }
  }

  /**
   * Treats an unqualified TIME difference as HOUR TO SECOND so it can be added
   * back to a TIME or subtracted from LOCALTIME without introducing DAY fields
   * (ISO/IEC 9075-2:2011 §4.6).
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void timeDifferenceAddedToTimeWrapsClock() throws Exception {
    String projection = "SELECT tm + (TIME '12:00:00' - TIME '10:00:00') AS direct, "
        + "LOCALTIME - (LOCALTIME - TIME '00:00:00') AS echoed, "
        + "(TIME '12:00:00' - TIME '10:00:00') AS diff FROM (SELECT TIME '10:00:00' AS tm FROM small WHERE id = 0) t";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of(projection, "SELECT * FROM (" + projection + ") q",
          "WITH q AS (" + projection + ") SELECT * FROM q")) {
        try (var result = statement.executeQuery(sql)) {
          assertEquals(TemporalInterval.class.getName(), result.getMetaData().getColumnClassName(3), sql);
          assertTrue(result.next(), sql);
          assertEquals(Time.valueOf("12:00:00"), result.getObject(1), sql);
          assertEquals(LocalTime.MIDNIGHT, result.getObject(2), sql);
          TemporalInterval diff = assertInstanceOf(TemporalInterval.class, result.getObject(3), sql);
          assertEquals(IntervalQualifier.HOUR_TO_SECOND, diff.qualifier(), sql);
          assertFalse(result.next(), sql);
        }
      }
    }
  }

  /**
   * Keeps native java.time value classes and fractional seconds for datetime
   * value functions offset by intervals, including through derived tables.
   *
   * @param expression
   *          native datetime and interval arithmetic expression
   * @param clock
   *          sibling clock column projected in the same statement
   * @param offsetMinutes
   *          expected minute offset from the sibling clock
   * @param jdbcType
   *          expected JDBC type
   * @param className
   *          expected Java value class
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "LOCALTIMESTAMP - INTERVAL '1' HOUR | local_ts | -60 | 93 | java.time.LocalDateTime",
      "INTERVAL '1' HOUR + LOCALTIMESTAMP | local_ts | 60 | 93 | java.time.LocalDateTime",
      "LOCALTIMESTAMP + INTERVAL '1' DAY - INTERVAL '1' HOUR | local_ts | 1380 | 93 | java.time.LocalDateTime",
      "LOCALTIME + INTERVAL '1' HOUR | local_t | 60 | 92 | java.time.LocalTime",
      "CURRENT_TIMESTAMP - INTERVAL '1' DAY | current_ts | -1440 | 2014 | java.time.OffsetDateTime",
      "INTERVAL '1' DAY + CURRENT_TIMESTAMP | current_ts | 1440 | 2014 | java.time.OffsetDateTime",
      "CAST(ts1 AS TIMESTAMP WITH TIME ZONE) + INTERVAL '1' DAY | tz_ts | 1440 | 2014 | java.time.OffsetDateTime",
      "CAST(ts1 AS TIMESTAMP WITH TIME ZONE) - INTERVAL '1' HOUR | tz_ts | -60 | 2014 | java.time.OffsetDateTime"
  })
  void nativeDatetimeArithmeticRetainsClassAndPrecision(String expression, String clock, long offsetMinutes,
      int jdbcType, String className) throws Exception {
    String projection = "SELECT " + expression + " AS x, LOCALTIMESTAMP AS local_ts, LOCALTIME AS local_t, "
        + "CURRENT_TIMESTAMP AS current_ts, CAST(ts1 AS TIMESTAMP WITH TIME ZONE) AS tz_ts FROM small WHERE id = 0";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String sql : List.of(projection, "SELECT * FROM (" + projection + ") q",
          "WITH q AS (" + projection + ") SELECT * FROM q")) {
        try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
          assertEquals(jdbcType, result.getMetaData().getColumnType(1), sql);
          assertEquals(className, result.getMetaData().getColumnClassName(1), sql);
          assertTrue(result.next(), sql);
          Object value = result.getObject(1);
          Object base = result.getObject(clock);
          assertEquals(className, value.getClass().getName(), sql);
          Object expected = switch (jdbcType) {
            case Types.TIME -> ((LocalTime) base).plusMinutes(offsetMinutes);
            case Types.TIMESTAMP -> ((LocalDateTime) base).plusMinutes(offsetMinutes);
            default -> ((OffsetDateTime) base).plusMinutes(offsetMinutes);
          };
          assertEquals(expected, value, sql);
          assertFalse(result.next(), sql);
        }
      }
    }
  }

  /**
   * Reports the native descriptor of a derived MIN/MAX operand inside
   * datetime/interval arithmetic, independently of input cardinality.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void derivedExtremumOperandInIntervalArithmeticRetainsNativeClass() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String filter : List.of("id >= 0", "id = 99")) {
        String inner = "SELECT MAX(lt) + INTERVAL '1' HOUR AS x, MAX(lt) AS base FROM "
            + "(SELECT LOCALTIMESTAMP AS lt FROM small WHERE " + filter + ") q";
        for (String sql : List.of(inner, "SELECT * FROM (" + inner + ") r")) {
          try (var result = statement.executeQuery(sql)) {
            assertEquals(Types.TIMESTAMP, result.getMetaData().getColumnType(1), sql);
            assertEquals(LocalDateTime.class.getName(), result.getMetaData().getColumnClassName(1), sql);
            assertTrue(result.next(), sql);
            if (filter.equals("id = 99")) {
              assertNull(result.getObject(1), sql);
            } else {
              LocalDateTime value = assertInstanceOf(LocalDateTime.class, result.getObject(1), sql);
              LocalDateTime base = assertInstanceOf(LocalDateTime.class, result.getObject(2), sql);
              assertEquals(base.plusHours(1), value, sql);
            }
            assertFalse(result.next(), sql);
          }
        }
      }
    }
  }

  /**
   * Types NULLIF datetime operands from their first argument, since NULLIF(V1,
   * V2) yields either NULL or V1 (ISO/IEC 9075-2:2011 §6.12 SR c).
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void nullIfFirstArgumentDeterminesDatetimeArithmeticType() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery(
            "SELECT NULLIF(ts1, ts2) + INTERVAL '1' HOUR AS shifted, NULLIF(CAST(NULL AS TIMESTAMP), ts1) "
                + "+ INTERVAL '1' HOUR AS empty FROM small WHERE id = 0")) {
      assertEquals(Types.TIMESTAMP, result.getMetaData().getColumnType(1));
      assertEquals(Types.TIMESTAMP, result.getMetaData().getColumnType(2));
      assertTrue(result.next());
      assertEquals(Timestamp.valueOf("2024-01-01 01:00:00"), result.getObject(1));
      assertNull(result.getObject(2));
      assertFalse(result.next());
    }
  }

  /**
   * Widens datetime/interval arithmetic declarations to the greater fractional
   * precision of the two operands (ISO/IEC 9075-2:2011 §6.31 SR 5b), including
   * through derived tables, so fixing derived-table truncation (#373) cannot
   * truncate the result to the datetime operand's original precision.
   *
   * @throws Exception
   *           if parsing or query execution fails
   */
  @Test
  void intervalArithmeticWidensDeclaredFractionalPrecision() throws Exception {
    Schema millis = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
    Map<String, Schema> columns = Map.of("ts", millis, "lt", TemporalValueType.LOCAL_TIMESTAMP.schema());
    for (String expression : List.of("ts + INTERVAL '0.123456' SECOND", "INTERVAL '0.123456' SECOND + ts")) {
      Schema resolved = resolveSchema(expression, columns);
      assertEquals(Types.TIMESTAMP, JdbcTypeMapper.mapSchemaToJdbcType(resolved), expression);
      assertEquals("6", resolved.getProp("jparq.temporal.precision"), expression);
      assertEquals(LogicalTypes.timestampMillis(), resolved.getLogicalType(), expression);
    }
    Schema nanos = resolveSchema("ts + INTERVAL '0.123456789' SECOND", columns);
    assertEquals("9", nanos.getProp("jparq.temporal.precision"));
    Schema nativeResult = resolveSchema("INTERVAL '0.123456' SECOND + lt", columns);
    assertEquals(TemporalValueType.LOCAL_TIMESTAMP.name(), nativeResult.getProp("jparq.temporalType"));
    assertEquals("6", nativeResult.getProp("jparq.temporal.precision"));
    Schema unchanged = resolveSchema("ts + INTERVAL '1' DAY", columns);
    assertEquals(millis, unchanged);

    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT ts1 + INTERVAL '0.123456' SECOND AS x FROM small WHERE id = 0",
          "SELECT x FROM (SELECT ts1 + INTERVAL '0.123456' SECOND AS x FROM small WHERE id = 0) q")) {
        try (var result = statement.executeQuery(sql)) {
          assertEquals(Types.TIMESTAMP, result.getMetaData().getColumnType(1), sql);
          assertEquals(Timestamp.class.getName(), result.getMetaData().getColumnClassName(1), sql);
          assertTrue(result.next(), sql);
          assertInstanceOf(Timestamp.class, result.getObject(1), sql);
          assertFalse(result.next(), sql);
        }
      }
    }
  }

  /**
   * Resolves a test expression's declaration against named column schemas.
   *
   * @param sql
   *          SQL expression referencing the supplied columns
   * @param columns
   *          column schemas visible to the expression
   * @return resolved declaration
   * @throws Exception
   *           if the expression cannot be parsed
   */
  private static Schema resolveSchema(String sql, Map<String, Schema> columns) throws Exception {
    Expression expression = CCJSqlParserUtil.parseExpression(sql);
    return ArrayExpressionSchemas.resolve(expression, column -> columns.get(column.getColumnName()));
  }

  /**
   * Keeps datetime/interval arithmetic types when aliases shadow source columns,
   * in set operations with plain datetime columns, and in grouped aggregates.
   *
   * @param expression
   *          datetime and interval arithmetic expression
   * @param plain
   *          plain datetime column used as the set-operation partner
   * @param shadow
   *          source column name shadowed by the projection alias
   * @param jdbcType
   *          expected JDBC type
   * @param className
   *          expected Java value class
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "ts1 + INTERVAL '1' DAY | ts1 | d | 93 | java.sql.Timestamp",
      "d + INTERVAL '1' DAY | d | ts1 | 91 | java.sql.Date"
  })
  void datetimeIntervalArithmeticPreservesDerivedShapes(String expression, String plain, String shadow, int jdbcType,
      String className) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      String shadowed = "SELECT " + expression + " AS " + shadow + " FROM small WHERE id = 0";
      try (var result = statement.executeQuery(shadowed)) {
        assertEquals(jdbcType, result.getMetaData().getColumnType(1), shadowed);
        assertEquals(className, result.getMetaData().getColumnClassName(1), shadowed);
      }
      String set = "SELECT " + expression + " AS x FROM small WHERE id = 0 UNION ALL SELECT " + plain
          + " FROM small WHERE id = 0";
      try (var result = statement.executeQuery(set)) {
        assertEquals(jdbcType, result.getMetaData().getColumnType(1), set);
        assertEquals(className, result.getMetaData().getColumnClassName(1), set);
        assertTrue(result.next(), set);
        assertTrue(result.next(), set);
        assertFalse(result.next(), set);
      }
      try (var result = statement.executeQuery("SELECT MAX(" + expression + ") FROM small WHERE id >= 0")) {
        assertEquals(jdbcType, result.getMetaData().getColumnType(1), expression);
        assertEquals(className, result.getMetaData().getColumnClassName(1), expression);
        assertTrue(result.next(), expression);
        assertEquals(className, result.getObject(1).getClass().getName(), expression);
      }
    }
  }

  /**
   * Uses SQL operators and type names with an appropriate conversion hint.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void arithmeticDiagnosticsUseSqlTypes() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String expression : List.of("d + 1", "d - '2024-01-01'")) {
        var failure = assertThrows(SQLException.class, () -> {
          try (var result = statement.executeQuery("SELECT " + expression + " FROM small WHERE id = 0")) {
            result.next();
            result.getObject(1);
          }
        });
        assertTrue(
            failure.getMessage()
                .contains(expression.contains("+") ? "+ between DATE and INTEGER" : "- between DATE and VARCHAR"),
            failure::getMessage);
        if (expression.contains("'")) {
          assertTrue(failure.getMessage().contains("CAST(... AS DATE)"), failure::getMessage);
        }
      }
    }
  }

  /**
   * Preserves explicit interval offsets and NULL propagation.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void intervalOffsetsAndNullsStillWork() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT d + INTERVAL '1 day', d - INTERVAL '1 day', "
            + "INTERVAL '1 day' + d, d + NULL, d + 1 FROM small WHERE id = 1")) {
      assertTrue(result.next());
      for (int column = 1; column <= 5; column++) {
        assertNull(result.getObject(column));
      }
    }
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery(
            "SELECT d + INTERVAL '1 day', d - INTERVAL '1 day', " + "INTERVAL '1 day' + d FROM small WHERE id = 0")) {
      assertTrue(result.next());
      assertEquals(Date.valueOf("2024-03-02"), result.getObject(1));
      assertEquals(Date.valueOf("2024-02-29"), result.getObject(2));
      assertEquals(Date.valueOf("2024-03-02"), result.getObject(3));
    }
  }
}
