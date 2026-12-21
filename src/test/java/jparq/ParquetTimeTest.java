package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Time;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import se.alipsa.jparq.engine.ParquetFilterBuilder;
import se.alipsa.jparq.engine.ParquetSchemas;

/**
 * Regression coverage for nullable Parquet TIME columns reported in issue 251.
 */
class ParquetTimeTest {

  /**
   * Verifies TIME metadata, decoded objects, getters, casts, and SQL NULLs.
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
  void decodesTimeColumns(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection)) {
      for (String column : List.of("t", "u")) {
        // Cast text carries the stored precision: time-millis pads the zero
        // fraction to three digits, time-micros to six (issue 374).
        String castFraction = "t".equals(column) ? ".000" : ".000000";
        try (var statement = connection.createStatement();
            var result = statement.executeQuery(
                "SELECT " + column + ", CAST(" + column + " AS VARCHAR) AS text FROM typed ORDER BY id")) {
          assertTimeMetadata(result);
          for (String clock : List.of("10:00:00", "11:00:00")) {
            assertTrue(result.next());
            Time expected = Time.valueOf(clock);
            assertEquals(expected, assertInstanceOf(Time.class, result.getObject(1)));
            assertEquals(expected, result.getObject(column));
            assertEquals(expected, result.getTime(1));
            assertEquals(expected, result.getTime(column));
            assertEquals(clock, result.getString(1));
            assertEquals(clock + castFraction, result.getString("text"));
            assertFalse(result.wasNull());
          }
          assertTrue(result.next());
          assertNull(result.getObject(1));
          assertTrue(result.wasNull());
          assertNull(result.getTime(column));
          assertTrue(result.wasNull());
          assertNull(result.getString("text"));
          assertTrue(result.wasNull());
          assertFalse(result.next());
        }
        try (var statement = connection.createStatement();
            var result = statement.executeQuery("SELECT " + column + " FROM typed WHERE id < 0")) {
          assertTimeMetadata(result);
          assertFalse(result.next());
        }
      }
    }
  }

  /**
   * Verifies TIME literal comparisons are pushed down as conservative physical
   * predicates (<a href="https://github.com/Alipsa/JParq/issues/359">issue
   * 359</a>): the expression stays in the residual so admitted rows are decoded
   * and revalidated in Java, while the physical predicate prunes pages and row
   * groups. time-millis bounds convert directly to milliseconds of day;
   * time-micros bounds widen to the enclosing millisecond so truncated
   * sub-millisecond values still compare equal. Eligible integer conjuncts
   * combine with the TIME predicate in one pushed filter.
   *
   * @param column
   *          the TIME column
   * @param condition
   *          the comparison condition
   * @param expected
   *          the expected physical predicate
   * @throws Exception
   *           if reading the fixture schema or parsing a predicate fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "t|= TIME '10:00:00'|eq(t, 36000000)", "t|> TIME '12:00:00'|gt(t, 43200000)",
      "t|< {t '10:30:00'}|lt(t, 37800000)", "t|<> TIME '10:00:00'|and(noteq(t, 36000000), noteq(t, null))",
      "t|>= TIME '10:00:00'|gteq(t, 36000000)", "t|<= TIME '10:00:00'|lteq(t, 36000000)",
      "t|BETWEEN TIME '09:00:00' AND TIME '10:30:00'|and(gteq(t, 32400000), lteq(t, 37800000))",
      "t|IN (TIME '10:00:00', TIME '12:00:00')|or(eq(t, 36000000), eq(t, 43200000))",
      "u|= TIME '10:00:00'|and(gteq(u, 36000000000), lt(u, 36000001000))", "u|> TIME '12:00:00'|gteq(u, 43200001000)",
      "u|< {t '10:30:00'}|lt(u, 37800000000)",
      "u|<> TIME '10:00:00'|and(or(lt(u, 36000000000), gteq(u, 36000001000)), noteq(u, null))",
      "u|>= TIME '10:00:00'|gteq(u, 36000000000)", "u|<= TIME '10:00:00'|lt(u, 36000001000)",
      "u|BETWEEN TIME '09:00:00' AND TIME '10:30:00'|and(gteq(u, 32400000000), lt(u, 37800001000))",
      "u|IN (TIME '10:00:00', TIME '12:00:00')"
          + "|or(and(gteq(u, 36000000000), lt(u, 36000001000)), and(gteq(u, 43200000000), lt(u, 43200001000)))"
  })
  void timeLiteralComparisonsArePushedDown(String column, String condition, String expected) throws Exception {
    var path = new org.apache.hadoop.fs.Path(ParquetTimeTest.class.getResource("/time/typed.parquet").toURI());
    var schema = ParquetSchemas.readAvroSchema(path, new Configuration(false));
    var expression = CCJSqlParserUtil.parseCondExpression(column + " " + condition);
    var split = ParquetFilterBuilder.split(schema, expression);
    assertEquals(expected, split.predicate().map(Object::toString).orElse("<empty>"), expression::toString);
    assertNotNull(split.residual(), expression::toString);
    assertEquals(expression.toString(), split.residual().toString(), expression::toString);
    var mixed = ParquetFilterBuilder.split(schema,
        CCJSqlParserUtil.parseCondExpression("id = 1 AND " + column + " " + condition));
    assertEquals("and(eq(id, 1), " + expected + ")", mixed.predicate().map(Object::toString).orElse("<empty>"),
        expression::toString);
    assertNotNull(mixed.residual(), expression::toString);
    assertEquals(expression.toString(), mixed.residual().toString(), expression::toString);
  }

  /**
   * Verifies the compound shapes of the TIME pushdown: an OR is pushed only when
   * every branch admits a conservative predicate, NOT BETWEEN is pushed through
   * its normalized OR form, and a branch without a pushable predicate keeps the
   * whole expression in the residual.
   *
   * @param condition
   *          the WHERE condition
   * @param expected
   *          the expected physical predicate, or &lt;empty&gt;
   * @throws Exception
   *           if reading the fixture schema or parsing a predicate fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "t = TIME '10:00:00' OR id = 7|or(eq(t, 36000000), eq(id, 7))",
      "t = TIME '10:00:00' OR t IS NULL|or(eq(t, 36000000), eq(t, null))",
      "t NOT BETWEEN TIME '09:00:00' AND TIME '10:30:00'|or(lt(t, 32400000), gt(t, 37800000))",
      "t = TIME '10:00:00' OR (t + 0) = TIME '10:00:00'|<empty>", "t = TIME '10:00:00' OR no_column = 1|<empty>"
  })
  void pushesOrAndNotBetweenShapes(String condition, String expected) throws Exception {
    var path = new org.apache.hadoop.fs.Path(ParquetTimeTest.class.getResource("/time/typed.parquet").toURI());
    var schema = ParquetSchemas.readAvroSchema(path, new Configuration(false));
    var expression = CCJSqlParserUtil.parseCondExpression(condition);
    var split = ParquetFilterBuilder.split(schema, expression);
    assertEquals(expected, split.predicate().map(Object::toString).orElse("<empty>"), condition);
    assertNotNull(split.residual(), condition);
  }

  /**
   * Plans a long OR chain of TIME terms within a fixed time limit. The
   * conservative predicate is computed in one bottom-up pass, so planning stays
   * linear in the number of OR terms instead of degrading quadratically (review
   * of issue 359); a reused prepared-statement plan calls this on every
   * execution.
   *
   * @throws Exception
   *           if reading the fixture schema or parsing the predicate fails
   */
  @Test
  void plansLongOrChainOfTimeTermsWithinTimeLimit() throws Exception {
    var path = new org.apache.hadoop.fs.Path(ParquetTimeTest.class.getResource("/time/typed.parquet").toURI());
    var schema = ParquetSchemas.readAvroSchema(path, new Configuration(false));
    var terms = new ArrayList<String>();
    for (int i = 0; i < 800; i++) {
      terms.add(String.format("t = TIME '%02d:%02d:%02d'", i / 3600 % 24, i / 60 % 60, i % 60));
    }
    var expression = CCJSqlParserUtil.parseCondExpression(String.join(" OR ", terms));
    var split = assertTimeout(Duration.ofSeconds(1), () -> ParquetFilterBuilder.split(schema, expression));
    assertTrue(split.predicate().isPresent(), "every TIME branch admits a predicate, so the OR is pushed");
    assertNotNull(split.residual());
  }

  /**
   * Checks the reported literal comparisons and ordering using clock semantics.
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
  void comparesAndOrdersTimeColumns(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection)) {
      for (String column : List.of("t", "u")) {
        for (String condition : List.of(" = TIME '10:00:00'", " = {t '10:00:00'}", " < TIME '10:30:00'",
            " BETWEEN TIME '09:00:00' AND TIME '10:30:00'", " IN (TIME '10:00:00', TIME '12:00:00')",
            " = TIME '10:00:00' OR id = 7")) {
          assertEquals(List.of(1), ids(connection, "SELECT id FROM typed WHERE " + column + condition));
        }
        assertEquals(List.of(), ids(connection, "SELECT id FROM typed WHERE " + column + " > TIME '12:00:00'"));
        assertEquals(List.of(2), ids(connection, "SELECT id FROM typed WHERE " + column + " <> TIME '10:00:00'"));
        assertEquals(List.of(3), ids(connection, "SELECT id FROM typed WHERE " + column + " IS NULL"));
        assertEquals(List.of(1, 2, 3), ids(connection, "SELECT id FROM typed ORDER BY " + column + " ASC NULLS LAST"));
        assertEquals(List.of(3, 2, 1),
            ids(connection, "SELECT id FROM typed ORDER BY " + column + " DESC NULLS FIRST"));
      }
    }
  }

  /**
   * Verifies metadata agrees with the decoded JDBC object class.
   *
   * @param result
   *          query result, possibly empty
   * @throws Exception
   *           if reading metadata fails
   */
  private void assertTimeMetadata(ResultSet result) throws Exception {
    var metadata = result.getMetaData();
    assertEquals(Types.TIME, metadata.getColumnType(1));
    assertEquals("TIME", metadata.getColumnTypeName(1));
    assertEquals(Time.class.getName(), metadata.getColumnClassName(1));
  }

  /**
   * Collects the IDs returned by a query in result order.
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
   * Opens the committed fixture with explicit pushdown settings.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @return test connection
   * @throws Exception
   *           if opening the connection fails
   */
  private Connection connection(boolean predicate, boolean projection) throws Exception {
    Path directory = Path.of(ParquetTimeTest.class.getResource("/time/typed.parquet").toURI()).getParent();
    return DriverManager.getConnection(
        "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection);
  }
}
