package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Types;
import java.time.Duration;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.helper.TemporalInterval;

/** JDBC regressions for interval families, numeric scaling, and CAST (#367). */
class IntervalExpressionsTest {
  @TempDir
  Path directory;

  /**
   * Rejects incompatible declared families even when rows or values are absent.
   *
   * @param expression
   *          the incompatible interval expression
   * @throws Exception
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "INTERVAL '1' MONTH > INTERVAL '30' DAY", "INTERVAL '1' MONTH = INTERVAL '30' DAY",
      "INTERVAL '0' MONTH = INTERVAL '0' DAY", "INTERVAL '1' MONTH + INTERVAL '1' DAY",
      "INTERVAL '1' DAY - INTERVAL '1' YEAR", "INTERVAL '1' MONTH IN (INTERVAL '30' DAY)",
      "INTERVAL '1' MONTH BETWEEN INTERVAL '1' DAY AND INTERVAL '2' DAY",
      "INTERVAL '1' MONTH IS DISTINCT FROM INTERVAL '30' DAY", "NULLIF(INTERVAL '1' YEAR, INTERVAL '365' DAY)",
      "CASE INTERVAL '1' YEAR WHEN INTERVAL '365' DAY THEN 1 ELSE 0 END",
      "CAST(NULL AS INTERVAL MONTH) = CAST(NULL AS INTERVAL DAY)",
      "CAST(NULL AS INTERVAL MONTH) + CAST(NULL AS INTERVAL DAY)",
      "INTERVAL '1' MONTH = ANY (SELECT INTERVAL '30' DAY)", "ARRAY[INTERVAL '1' MONTH, INTERVAL '1' DAY]",
      "ARRAY[CAST(NULL AS INTERVAL MONTH), CAST(NULL AS INTERVAL DAY)]"
  })
  void incompatibleFamilies(String expression) throws Exception {
    assertState("42", expression);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      SQLException failure = assertThrows(SQLException.class,
          () -> connection.prepareStatement("SELECT " + expression + " WHERE 1 = 0"));
      assertTrue(failure.getSQLState().startsWith("42"), failure.toString());
    }
  }

  /**
   * Scales signed, fractional, and compound intervals within their declared
   * fields.
   *
   * @param expression
   *          arithmetic expression
   * @param expected
   *          exact SQL character representation
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "INTERVAL '1' DAY * 2 | 2", "2 * INTERVAL '1' DAY | 2", "INTERVAL '5' DAY / 2 | 2", "INTERVAL '-5' DAY / 2 | -2",
      "INTERVAL '5' DAY / -2 | -2", "INTERVAL '3' HOUR * 1.5 | 4", "INTERVAL '1-06' YEAR TO MONTH * 0.5 | 0-09",
      "INTERVAL '3' YEAR / 2 | 1", "INTERVAL '1 12:00:00' DAY TO SECOND * 2 | 3 00:00:00",
      "INTERVAL '1.234' SECOND * 0.5 | 0.617", "INTERVAL '1.000' SECOND / 3 | 0.333",
      "INTERVAL '-1.000' SECOND / 3 | -0.333", "INTERVAL '0' MONTH * -1 | 0", "INTERVAL '10' MINUTE / 0.5 | 20",
      "(INTERVAL '1' DAY * 2) + INTERVAL '3' HOUR | 2 03", "(INTERVAL '1' DAY * 2) = INTERVAL '48' HOUR | true",
      "INTERVAL '1' YEAR = INTERVAL '12' MONTH | true",
      "(DATE '2024-01-02' - DATE '2024-01-01') * INTERVAL '2' DAY | 2",
      "INTERVAL '1' DAY - INTERVAL '12' HOUR > INTERVAL '11' HOUR | true"
  })
  void scalingAndSameFamilyOperations(String expression, String expected) throws Exception {
    assertEquals(expected, queryText(expression));
  }

  /**
   * Parses all standard qualifier forms into interval objects and preserves text.
   *
   * @param qualifier
   *          target interval qualifier
   * @param literal
   *          character input and expected output
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "YEAR | 2", "MONTH | -14", "DAY | 1", "DAY(3) | 100", "HOUR | 25", "MINUTE | 90", "SECOND(2,3) | -1.250",
      "YEAR TO MONTH | 1-02", "DAY TO HOUR | 1 02", "DAY TO MINUTE | 1 02:03", "DAY TO SECOND(3) | 1 02:03:04.500",
      "HOUR TO MINUTE | 25:30", "HOUR TO SECOND(2) | 25:30:45.50", "MINUTE TO SECOND(0) | 90:45"
  })
  void characterCast(String qualifier, String literal) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT CAST('" + literal + "' AS INTERVAL " + qualifier + ")")) {
      assertEquals(Types.OTHER, result.getMetaData().getColumnType(1));
      assertTrue(result.next());
      assertInstanceOf(TemporalInterval.class, result.getObject(1));
      assertEquals(literal, result.getString(1));
    }
  }

  /**
   * Covers invalid formats, overflow, zero divisors, and unsupported operand
   * types.
   *
   * @param state
   *          expected SQLState class
   * @param expression
   *          invalid expression
   * @throws Exception
   *           if connection setup fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "22 | CAST('oops' AS INTERVAL DAY)", "22 | CAST('1e1' AS INTERVAL DAY)", "22 | CAST('1e1' AS INTERVAL SECOND)",
      "22 | CAST('1.0' AS INTERVAL HOUR)", "22 | CAST('''1''' AS INTERVAL DAY)",
      "22 | CAST('1-12' AS INTERVAL YEAR TO MONTH)", "22 | CAST('1.5' AS INTERVAL DAY)",
      "22 | CAST('1 24:00:00' AS INTERVAL DAY TO SECOND)", "22 | CAST('100' AS INTERVAL DAY)",
      "22 | CAST('9999999999999999999999' AS INTERVAL YEAR)", "22012 | INTERVAL '1' DAY / 0",
      "22012 | INTERVAL '1' MONTH / 0.0", "22003 | INTERVAL '1' DAY * 999999999999999999999999999999",
      "42 | INTERVAL '1' DAY * INTERVAL '1' DAY", "42 | 2 / INTERVAL '1' DAY",
      "42 | INTERVAL '1' DAY / INTERVAL '1' HOUR", "42 | INTERVAL '1' DAY * '2'", "42 | INTERVAL '1' DAY % 2",
      "42 | CAST(INTERVAL '1' YEAR AS INTERVAL DAY)", "42 | CAST(NULL AS INTERVAL DAY(2,3))",
      "42 | CAST(NULL AS INTERVAL SECOND(2,12))"
  })
  void invalidExpressions(String state, String expression) throws Exception {
    assertState(state, expression);
  }

  /**
   * Rejects overflowing scaling exponents at prepare time, before any decimal
   * scaling can allocate or rescale them: the 5.3 SR 23 Syntax Rule makes the
   * overflow of an approximate numeric literal its only syntax error (NOTE 111),
   * rejected with 42000 (#607).
   *
   * @param expression
   *          arithmetic expression with an overflowing exponent
   * @throws Exception
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "INTERVAL '1' DAY / 1e100000000", "INTERVAL '1' DAY * 1e100000000"
  })
  void boundsScalingExponents(String expression) throws Exception {
    assertTimeout(Duration.ofSeconds(5), () -> assertState("42", expression));
  }

  /**
   * Keeps underflowing scaling exponents cheap: underflow is not a syntax error
   * (NOTE 111) and the literal keeps the rounded zero value (5.3 GR 5), so the
   * interval arithmetic sees a plain zero operand instead of an extreme exponent
   * — a zero interval for the products and the interval division by zero error
   * for the quotient (#607).
   *
   * @throws Exception
   *           if connection setup fails
   */
  @Test
  void underflowScalingExponentsStayCheap() throws Exception {
    assertTimeout(Duration.ofSeconds(5), () -> {
      assertEquals("0", queryText("INTERVAL '1' DAY * 1e-100000000"));
      assertEquals("0", queryText("1e-100000000 * INTERVAL '1' DAY"));
      assertState("22012", "INTERVAL '1' DAY / 1e-100000000");
    });
  }

  /**
   * Accepts full interval literals, including signs, qualifiers, and narrowing
   * casts.
   *
   * @param input
   *          character input containing a full interval literal
   * @param target
   *          target interval qualifier
   * @param expected
   *          expected SQL text
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "INTERVAL '1' DAY | DAY | 1", "  interval '2' day  | HOUR | 48", "INTERVAL - '1' DAY | DAY | -1",
      "INTERVAL + '-1' DAY | DAY | -1", "INTERVAL - '-1' DAY | DAY | 1", "INTERVAL '1-02' YEAR TO MONTH | MONTH | 14",
      "INTERVAL '1 02:03:04.567' DAY TO SECOND | DAY TO SECOND(2) | 1 02:03:04.56", "INTERVAL '49' HOUR | DAY | 2",
      "INTERVAL '100' DAY(3) | DAY(3) | 100", "INTERVAL'1'DAY | DAY | 1", "INTERVAL-'1'DAY | DAY | -1",
      "INTERVAL'1 02'DAY(3)TO HOUR | DAY TO HOUR | 1 02", "INTERVAL '1.2345' SECOND(2,3) | SECOND(2,2) | 1.23",
      "INTERVAL '1.234567890' SECOND(2,9) | SECOND(2,9) | 1.234567890"
  })
  void castsFullIntervalLiterals(String input, String target, String expected) throws Exception {
    assertEquals(expected, queryText("CAST('" + input.replace("'", "''") + "' AS INTERVAL " + target + ")"));
  }

  /**
   * Classifies malformed full literals as character conversion data errors.
   *
   * @param input
   *          invalid character interval input
   * @throws Exception
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "'1'", "INTERVAL '1' MONTH", "INTERVAL '1.5' DAY", "INTERVAL '1' WEEK", "INTERVAL '1' DAYS",
      "INTERVAL '1' DAY + INTERVAL '1' DAY", "INTERVAL '1' DAY /* comment */", "INTERVAL '1' DAY(2,3)",
      "INTERVAL '1' SECOND(2,12)", "INTERVAL '1' YEAR TO DAY", "INTERVAL '100' DAY", "INTERVAL '1' DAY(0)",
      "INTERVAL '1e-100000000' SECOND", "INTERVAL '1e100000000' SECOND"
  })
  void rejectsMalformedFullLiterals(String input) throws Exception {
    assertState("22", "CAST('" + input.replace("'", "''") + "' AS INTERVAL DAY)");
  }

  /**
   * Renders the CAST error context and its reason once at the JDBC boundary.
   *
   * @param expression
   *          invalid CAST expression
   * @param state
   *          expected data exception SQLState
   * @param reason
   *          expected diagnostic detail
   * @throws Exception
   *           if connection setup fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "CAST('oops' AS INTERVAL DAY) | 22007 | Invalid character interval format",
      "CAST(model AS INTERVAL DAY) FROM (VALUES ('oops')) t(model) | 22007 | Invalid character interval format",
      "CAST('100' AS INTERVAL DAY) | 22003 | leading field exceeds its declared precision",
      "CAST('1 24:00:00' AS INTERVAL DAY TO SECOND) | 22007 | 24:00:00",
      "CAST('INTERVAL ''1'' DAY(2,3)' AS INTERVAL DAY) | 22007 | Fractional seconds precision"
  })
  void castErrorsRenderContextOnce(String expression, String state, String reason) throws Exception {
    SQLDataException failure = assertThrows(SQLDataException.class, () -> queryText(expression));
    assertEquals(state, failure.getSQLState());
    String message = failure.getMessage();
    String context = "Invalid INTERVAL CAST value";
    assertTrue(message.contains(context), message);
    assertEquals(message.indexOf(context), message.lastIndexOf(context), message);
    assertTrue(message.contains(reason), message);
    String detail = message.substring(message.indexOf(context));
    assertEquals(detail.indexOf(reason), detail.lastIndexOf(reason), message);
  }

  /**
   * Keeps the literal parser's original failure while reporting invalid character
   * input as a data exception rather than the parser's syntax exception.
   *
   * @throws Exception
   *           if connection setup fails
   */
  @Test
  void invalidCharacterLiteralRetainsOriginalCause() throws Exception {
    SQLDataException failure = assertThrows(SQLDataException.class,
        () -> queryText("CAST('INTERVAL ''1'' DAY(2,3)' AS INTERVAL DAY)"));
    assertEquals("22007", failure.getSQLState());
    Throwable original = failure;
    while (original != null && !(original instanceof SQLSyntaxErrorException)) {
      original = original.getCause();
    }
    SQLSyntaxErrorException parserFailure = assertInstanceOf(SQLSyntaxErrorException.class, original);
    assertEquals("42000", parserFailure.getSQLState());
    assertTrue(parserFailure.getMessage().contains("only allowed on a SECOND field"));
  }

  /**
   * Reports NaN and both infinities from Parquet numeric columns as arithmetic
   * overflow.
   *
   * @param type
   *          floating-point storage type
   * @throws Exception
   *           if fixture creation or JDBC execution fails
   */
  @ParameterizedTest
  @EnumSource(value = Schema.Type.class, names = {
      "FLOAT", "DOUBLE"
  })
  void storedNonFiniteScalingOperands(Schema.Type type) throws Exception {
    Schema schema = SchemaBuilder.record("Numbers").fields().requiredInt("id").name("n").type(Schema.create(type))
        .noDefault().endRecord();
    var file = new org.apache.hadoop.fs.Path(directory.resolve("nonfinite.parquet").toUri());
    var configuration = new Configuration(false);
    try (var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(file, configuration))
        .withSchema(schema).withConf(configuration).build()) {
      double[] numbers = {
          Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY
      };
      for (int id = 0; id < numbers.length; id++) {
        GenericRecord row = new GenericData.Record(schema);
        row.put("id", id);
        if (type == Schema.Type.FLOAT) {
          row.put("n", (float) numbers[id]);
        } else {
          row.put("n", numbers[id]);
        }
        writer.write(row);
      }
    }
    for (int id = 0; id < 3; id++) {
      for (String expression : new String[]{
          "INTERVAL '1' DAY * n", "n * INTERVAL '1' DAY", "INTERVAL '1' DAY / n"
      }) {
        assertState("22003", expression + " FROM nonfinite WHERE id = " + id);
      }
    }
  }

  /**
   * Keeps interval types through NULL, prepared operands, CTEs, and empty
   * results.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void preparedAndMaterializedIntervals() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var prepared = connection.prepareStatement("SELECT CAST(? AS INTERVAL DAY TO SECOND(3)) * ?")) {
      prepared.setString(1, "1 00:00:00.500");
      prepared.setBigDecimal(2, new java.math.BigDecimal("2"));
      try (var result = prepared.executeQuery()) {
        assertTrue(result.next());
        assertInstanceOf(TemporalInterval.class, result.getObject(1));
        assertEquals("2 00:00:01.000", result.getString(1));
      }
      prepared.setNull(1, Types.VARCHAR);
      try (var result = prepared.executeQuery()) {
        assertEquals(Types.OTHER, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertNull(result.getObject(1));
      }
    }
    assertEquals("2 00:00:00.000000",
        queryText("(SELECT x * 2 FROM (SELECT CAST('1 00:00:00' AS INTERVAL DAY TO SECOND) AS x) t)"));
    assertEquals("1.234", queryText("CAST('1.234567' AS INTERVAL SECOND(2,3))"));
    assertEquals("1.234567", queryText("CAST('1.2345678901' AS INTERVAL SECOND)"));
    assertEquals("2", queryText("(SELECT x FROM UNNEST(ARRAY[CAST('1' AS INTERVAL DAY) * 2]) AS u(x))"));
    assertEquals("2", queryText("CAST(INTERVAL '49' HOUR AS INTERVAL DAY)"));
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("WITH t AS (SELECT CAST(NULL AS INTERVAL DAY) AS x) " + "SELECT x * 2 FROM t WHERE 1 = 0")) {
      assertEquals(Types.OTHER, result.getMetaData().getColumnType(1));
      assertFalse(result.next());
    }
  }

  /**
   * Executes a scalar expression and reads its JDBC text value.
   *
   * @param expression
   *          SQL expression
   * @return the result's text
   * @throws Exception
   *           if execution fails
   */
  private String queryText(String expression) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT " + expression)) {
      assertTrue(result.next());
      return result.getString(1);
    }
  }

  /**
   * Checks errors across execution, iteration, and deferred value access.
   *
   * @param state
   *          SQLState or its class prefix
   * @param expression
   *          SQL expression
   * @throws Exception
   *           if setup fails
   */
  private void assertState(String state, String expression) throws Exception {
    SQLException failure = assertThrows(SQLException.class, () -> queryText(expression));
    assertTrue(failure.getSQLState() != null && failure.getSQLState().startsWith(state), expression + ": " + failure);
  }
}
