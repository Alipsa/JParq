package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.List;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.engine.JSqlParserSupport;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.helper.LiteralConverter;

/**
 * Verifies that SQL datetime casts reject numeric operands without epoch
 * conversion.
 */
class TemporalCastBehaviorTest {

  /**
   * Known numeric sources fail preparation, even with no rows or skipped
   * branches.
   *
   * @param target
   *          datetime target declaration
   * @throws Exception
   *           if connection creation fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "DATE", "TIME", "TIME(3)", "TIME WITHOUT TIME ZONE", "TIME WITH TIME ZONE", "TIMESTAMP", "TIMESTAMP(3)",
      "TIMESTAMP WITHOUT TIME ZONE", "TIMESTAMP WITH TIME ZONE", "DATETIME"
  })
  void rejectsKnownNumericSources(String target) throws Exception {
    try (var connection = DriverManager.getConnection(url())) {
      for (String source : List.of("5", "-5", "5.25", "5e2", "CAST(5 AS BIGINT)", "CAST(5 AS REAL)",
          "CAST(5 AS DOUBLE)", "CAST(NULL AS INTEGER)", "CAST(NULL AS DECIMAL)", "cyl", "mpg", "cyl + 1",
          "CONVERT(INTEGER, cyl)", "CONVERT(cyl, INTEGER)", "CONVERT(DECIMAL, cyl)")) {
        String cast = "CAST(" + source + " AS " + target + ")";
        for (String sql : List.of("SELECT " + cast + " FROM mtcars", "SELECT " + cast + " FROM mtcars WHERE 1=0",
            "SELECT CASE WHEN 1=1 THEN NULL ELSE " + cast + " END FROM mtcars")) {
          SQLException error = assertThrows(SQLException.class, () -> connection.prepareStatement(sql), sql);
          assertEquals("42000", error.getSQLState(), sql);
        }
      }
      for (String sql : List.of("SELECT CAST(x AS " + target + ") FROM (SELECT 5 AS x) d",
          "WITH c AS (SELECT 5 AS x) SELECT CAST(x AS " + target + ") FROM c", "SELECT CONVERT(" + target + ", 5)")) {
        assertEquals("42000",
            assertThrows(SQLException.class, () -> connection.prepareStatement(sql), sql).getSQLState(), sql);
      }
    }
  }

  /**
   * Bound numeric parameters fail with a syntax error instead of becoming epoch
   * values.
   *
   * @param target
   *          datetime target declaration
   * @throws Exception
   *           if connection creation or preparation fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "DATE", "TIME", "TIMESTAMP", "TIME WITHOUT TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE", "TIME WITH TIME ZONE",
      "TIMESTAMP WITH TIME ZONE", "DATETIME"
  })
  void rejectsNumericParameters(String target) throws Exception {
    try (var connection = DriverManager.getConnection(url());
        var query = connection.prepareStatement("SELECT CAST(? AS " + target + ")")) {
      for (Number value : List.of(5, 5L, 5.25f, 5.25d, new BigDecimal("5.25"))) {
        query.setObject(1, value);
        SQLException error = assertThrows(SQLException.class, () -> {
          try (var result = query.executeQuery()) {
            while (result.next()) {
              result.getObject(1);
            }
          }
        });
        assertEquals("42000", error.getSQLState(), target + ": " + value.getClass());
      }
    }
  }

  /**
   * Literal folding enforces the same rule as row evaluation.
   *
   * @param target
   *          datetime target declaration
   * @throws Exception
   *           if expression parsing fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "DATE", "TIME", "TIMESTAMP"
  })
  void rejectsNumericLiteralFolding(String target) throws Exception {
    var expression = JSqlParserSupport.parseExpression("CAST(5 AS " + target + ")");
    var error = assertThrows(IllegalArgumentException.class, () -> LiteralConverter.toLiteral(expression));
    assertEquals("42000", SqlExceptions.findSqlStateFailure(error).getSQLState());
  }

  /**
   * Character and datetime sources, untyped NULLs, and typed datetime NULLs still
   * convert.
   *
   * @param source
   *          valid source expression
   * @param target
   *          target declaration
   * @param expected
   *          expected textual result
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
      "'2024-02-29' | DATE | 2024-02-29", "'12:34:56' | TIME | 12:34:56",
      "'2024-02-29 12:34:56' | TIMESTAMP | 2024-02-29 12:34:56.0",
      "TIMESTAMP '2024-02-29 12:34:56' | DATE | 2024-02-29", "TIMESTAMP '2024-02-29 12:34:56' | TIME | 12:34:56",
      "DATE '2024-02-29' | TIMESTAMP | 2024-02-29 00:00:00.0"
  })
  void preservesValidConversions(String source, String target, String expected) throws Exception {
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT CAST(" + source + " AS " + target + ")")) {
        assertTrue(result.next());
        assertEquals(expected, result.getString(1));
      }
      for (String operand : List.of("NULL", "CAST(NULL AS " + target + ")")) {
        try (var result = statement.executeQuery("SELECT CAST(" + operand + " AS " + target + ")")) {
          assertTrue(result.next());
          assertNull(result.getObject(1));
          assertTrue(result.wasNull());
        }
      }
      try (var query = connection.prepareStatement("SELECT CAST(? AS " + target + ")")) {
        query.setNull(1, Types.NULL);
        try (var result = query.executeQuery()) {
          assertTrue(result.next());
          assertNull(result.getObject(1));
        }
      }
    }
  }

  /**
   * DATE differences are numeric even when no rows or branches are evaluated.
   *
   * @param target
   *          datetime target declaration
   * @param directory
   *          temporary fixture directory
   * @throws Exception
   *           if fixture creation or connection creation fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "DATE", "TIME", "TIMESTAMP"
  })
  void rejectsDateDifferencesDuringPreparation(String target, @TempDir Path directory) throws Exception {
    writeTemporalFixture(directory);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String source : List.of("d - d", "d - DATE '2020-01-01'", "DATE '2020-01-01' - d", "(d - d) + 1",
          "COALESCE(d - d, 0)", "CONVERT(INTEGER, d - d)")) {
        String cast = "CAST(" + source + " AS " + target + ")";
        for (String sql : List.of("SELECT " + cast + " FROM temporal", "SELECT " + cast + " FROM temporal WHERE 1=0",
            "SELECT CASE WHEN 1=1 THEN NULL ELSE " + cast + " END FROM temporal",
            "SELECT CAST(x AS " + target + ") FROM (SELECT " + source + " AS x FROM temporal) t WHERE 1=0",
            "SELECT CAST((SELECT " + source + " FROM temporal WHERE id=1) AS " + target + ")")) {
          assertEquals("42000",
              assertThrows(SQLException.class, () -> connection.prepareStatement(sql), sql).getSQLState(), sql);
        }
      }
    }
  }

  /**
   * Physical DATE and timestamp columns retain temporal decoding through CAST.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @param directory
   *          temporary fixture directory
   * @throws Exception
   *           if fixture creation or query execution fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void castsStoredTemporalColumns(boolean predicate, boolean projection, @TempDir Path directory) throws Exception {
    writeTemporalFixture(directory);
    String database = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown="
        + projection;
    try (var connection = DriverManager.getConnection(database);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT CAST(d AS TIMESTAMP), CAST(ts_millis AS DATE), "
            + "CAST(ts_micros AS DATE) FROM temporal ORDER BY id")) {
      assertTrue(result.next());
      assertEquals(Timestamp.valueOf("2024-02-29 00:00:00"), result.getObject(1));
      assertEquals(Date.valueOf("2024-02-29").toLocalDate(),
          assertInstanceOf(Date.class, result.getObject(2)).toLocalDate());
      assertEquals(Date.valueOf("2024-02-29").toLocalDate(),
          assertInstanceOf(Date.class, result.getObject(3)).toLocalDate());
      assertTrue(result.next());
      for (int column = 1; column <= 3; column++) {
        assertNull(result.getObject(column));
        assertTrue(result.wasNull());
      }
      assertFalse(result.next());
    }
  }

  /**
   * Writes temporal logical types using their physical integer representations,
   * followed by a row containing SQL NULLs.
   *
   * @param directory
   *          temporary fixture directory
   * @throws Exception
   *           if the fixture cannot be written
   */
  private static void writeTemporalFixture(Path directory) throws Exception {
    Schema nil = Schema.create(Schema.Type.NULL);
    Schema schema = SchemaBuilder.record("temporal").fields().requiredInt("id").name("d")
        .type(Schema.createUnion(nil, LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT)))).noDefault()
        .name("ts_millis")
        .type(Schema.createUnion(nil, LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG))))
        .noDefault().name("ts_micros")
        .type(Schema.createUnion(nil, LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG))))
        .noDefault().endRecord();
    var file = new org.apache.hadoop.fs.Path(directory.resolve("temporal.parquet").toUri());
    var configuration = new Configuration(false);
    try (var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(file, configuration))
        .withSchema(schema).withConf(configuration).build()) {
      var row = new GenericData.Record(schema);
      row.put("id", 1);
      row.put("d", (int) Date.valueOf("2024-02-29").toLocalDate().toEpochDay());
      var timestamp = Timestamp.valueOf("2024-02-29 12:34:56.123456").toInstant();
      row.put("ts_millis", timestamp.toEpochMilli());
      row.put("ts_micros", timestamp.getEpochSecond() * 1_000_000 + timestamp.getNano() / 1000);
      writer.write(row);
      var nulls = new GenericData.Record(schema);
      nulls.put("id", 2);
      writer.write(nulls);
    }
  }

  /**
   * Returns the fixture database URL.
   *
   * @return JDBC connection URL
   */
  private static String url() {
    return "jdbc:jparq:" + Path.of("src/test/resources").toAbsolutePath();
  }
}
