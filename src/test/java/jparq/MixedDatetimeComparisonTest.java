package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLSyntaxErrorException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalTime;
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

/**
 * JDBC regressions for datetime operands with different primary datetime fields
 * (issue 375). Items of datetime type are comparable only if they have the same
 * fields (ISO/IEC 9075-2:2011, 4.6.2), so DATE paired with TIME or TIMESTAMP,
 * and TIME paired with TIMESTAMP, raise SQLState 42000 instead of being
 * compared after implicit conversion.
 */
class MixedDatetimeComparisonTest {

  @TempDir
  Path directory;

  /**
   * Writes physical DATE, TIMESTAMP, and TIME columns with one populated row and
   * one fully NULL row.
   *
   * @throws Exception
   *           if the fixture cannot be written
   */
  @BeforeEach
  void writeRows() throws Exception {
    Schema date = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
    Schema timestamp = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
    Schema time = LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT));
    Schema schema = SchemaBuilder.record("mixed").fields().requiredInt("id").name("d").type().unionOf().nullType().and()
        .type(date).endUnion().nullDefault().name("ts").type().unionOf().nullType().and().type(timestamp).endUnion()
        .nullDefault().name("t").type().unionOf().nullType().and().type(time).endUnion().nullDefault().endRecord();
    Configuration configuration = new Configuration(false);
    var output = HadoopOutputFile.fromPath(new org.apache.hadoop.fs.Path(directory.resolve("mixed.parquet").toUri()),
        configuration);
    try (var writer = AvroParquetWriter.<GenericRecord>builder(output).withSchema(schema).withConf(configuration)
        .build()) {
      for (int id = 0; id < 2; id++) {
        var record = new GenericData.Record(schema);
        record.put("id", id);
        record.put("d", id == 0 ? (int) LocalDate.of(2024, 1, 2).toEpochDay() : null);
        record.put("ts", id == 0 ? Timestamp.valueOf("2024-01-02 10:30:00").getTime() : null);
        record.put("t", id == 0 ? (int) (LocalTime.of(10, 30).toNanoOfDay() / 1_000_000L) : null);
        writer.write(record);
      }
    }
  }

  /**
   * Rejects comparisons between datetime values with different primary datetime
   * fields, including predicates, CASE operands, NULLIF, IN, BETWEEN, literals,
   * derived tables, and CTEs.
   *
   * @param sql
   *          query comparing datetime values with different fields
   * @throws Exception
   *           if opening the connection fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT d > ts AS c FROM mixed", "SELECT ts > d AS c FROM mixed", "SELECT COUNT(*) FROM mixed WHERE d > ts",
      "SELECT COUNT(*) FROM mixed WHERE ts >= d", "SELECT COUNT(*) FROM mixed WHERE d = ts",
      "SELECT COUNT(*) FROM mixed WHERE d <> ts", "SELECT COUNT(*) FROM mixed WHERE d < ts AND ts > d",
      "SELECT COUNT(*) FROM mixed WHERE NOT (d > ts)",
      "SELECT COUNT(*) FROM mixed WHERE CASE WHEN d > ts THEN 1 ELSE 0 END = 1",
      "SELECT COUNT(*) FROM mixed WHERE CASE d WHEN ts THEN 1 ELSE 0 END = 1",
      "SELECT COUNT(*) FROM mixed WHERE NULLIF(d, ts) IS NOT NULL",
      "SELECT COUNT(*) FROM mixed WHERE d IN (TIMESTAMP '2024-01-02 10:30:00')",
      "SELECT COUNT(*) FROM mixed WHERE d IN (SELECT ts FROM mixed)",
      "SELECT COUNT(*) FROM mixed WHERE d BETWEEN TIMESTAMP '2024-01-01 00:00:00'"
          + " AND TIMESTAMP '2024-01-03 00:00:00'",
      "SELECT COUNT(*) FROM mixed WHERE t > d", "SELECT COUNT(*) FROM mixed WHERE d > t",
      "SELECT COUNT(*) FROM mixed WHERE t > ts", "SELECT COUNT(*) FROM mixed WHERE ts < t",
      "SELECT DATE '2024-01-02' > TIMESTAMP '2024-01-02 12:00:00' AS c",
      "SELECT TIMESTAMP '2024-01-02 12:00:00' < DATE '2024-01-02' AS c",
      "SELECT TIME '10:00:00' > TIMESTAMP '2024-01-02 12:00:00' AS c",
      "SELECT COUNT(*) FROM mixed WHERE d > CAST(ts AS TIMESTAMP WITH TIME ZONE)",
      "SELECT c FROM (SELECT d > ts AS c FROM mixed) s", "WITH c AS (SELECT d > ts AS c FROM mixed) SELECT c FROM c"
  })
  void mixedFieldComparisonsRaiseSyntaxError(String sql) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
        try (var result = statement.executeQuery(sql)) {
          while (result.next()) {
            result.getObject(1);
          }
        }
      }, sql);
      assertEquals("42000", failure.getSQLState(), sql);
      assertTrue(failure.getMessage().contains("Cannot compare"), failure::getMessage);
    }
  }

  /**
   * Keeps comparisons between datetime values with the same fields working,
   * including explicit casts that align the fields and time-zone promotion
   * between TIMESTAMP and TIMESTAMP WITH TIME ZONE.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void sameFieldComparisonsStillWork() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE d > DATE '2024-01-01'", 1);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE d = DATE '2024-01-02'", 1);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE ts > TIMESTAMP '2024-01-01 00:00:00'", 1);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE t > TIME '09:00:00'", 1);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE CAST(d AS TIMESTAMP) > TIMESTAMP '2024-01-01 12:00:00'",
          1);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE CAST(ts AS TIMESTAMP WITH TIME ZONE) >= "
          + "CAST(ts AS TIMESTAMP WITH TIME ZONE)", 1);
    }
  }

  /**
   * Keeps NULL operands UNKNOWN instead of raising the mixed-field failure.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void nullOperandsRemainUnknown() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE d > NULL", 0);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE ts > NULL AND t > NULL", 0);
    }
  }

  /**
   * Keeps datetime operands paired with non-datetime values executable: the
   * mixed-field rejection applies only when both operands are datetime values
   * (ISO/IEC 9075-2:2011, 4.6.2), in either operand order. The VARCHAR cases keep
   * the engine's existing literal-coercion behavior.
   *
   * <p>
   * The numeric, boolean, and interval row sets below are known deviations from
   * the standard, tracked in #535: 8.2 SR 3 requires comparable declared types,
   * 4.6.2 datetimes with the same primary fields, 4.6.3 intervals of the same
   * class, and 4.5.2 booleans with booleans. Those comparisons must raise 42000
   * once #535 lands, at which point the marked assertions have to change to
   * expect the failure. This test only pins that the #375 mixed-field check does
   * not fire for non-datetime operands.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void nonDatetimeOperandsAreNotRejected() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE ts > CAST('2024-01-01' AS VARCHAR(30))", 1);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE CAST('2024-01-01' AS VARCHAR(30)) < ts", 1);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE t > CAST('10:00:00' AS VARCHAR(8))", 1);
      // Known deviations from ISO/IEC 9075-2 tracked in #535: these must raise
      // 42000 once #535 lands; update the assertions to assertThrows at that
      // point.
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE d > 5", 0);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE 5 < d", 0);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE d > INTERVAL '1' DAY", 1);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE INTERVAL '1' DAY < d", 1);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE d = TRUE", 0);
      assertCount(statement, "SELECT COUNT(*) FROM mixed WHERE TRUE = d", 0);
    }
  }

  /**
   * Executes a single-column query and asserts the first column value.
   *
   * @param statement
   *          open statement for the query
   * @param sql
   *          query returning one row with one numeric column
   * @param expected
   *          expected value of the first column
   * @throws Exception
   *           if the query fails or returns an unexpected value
   */
  private static void assertCount(Statement statement, String sql, int expected) throws Exception {
    try (var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), sql);
      assertEquals(expected, result.getInt(1), sql);
    }
  }
}