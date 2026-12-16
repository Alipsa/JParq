package jparq.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.JDBCType;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

/**
 * Conformance matrix for declared result types.
 *
 * <p>
 * Every case combines an operand type, an expression shape whose declared type
 * the SQL standard defines as the operand's type, and a query context. Each
 * case checks that:
 * <ol>
 * <li>the JDBC type is the operand's declared type and, for exact numeric
 * operands, the scale is the operand's scale. Where the type comes from §9.5
 * (CASE, COALESCE and UNION ALL), §9.5 SR 3c and 3d leave the precision
 * implementation-defined, so any exact numeric type with the same scale, or any
 * approximate numeric type, conforms;</li>
 * <li>derived tables, CTEs, LATERAL, DISTINCT and grouping keep the type the
 * expression has at top level (§7.6 SR 14 and SR 16);</li>
 * <li>{@code getColumnClassName} matches the class of every non-null
 * value;</li>
 * <li>the distinct values equal those of the same expression at top level
 * (except in the grouped context).</li>
 * </ol>
 *
 * <p>
 * Standard rules (ISO/IEC 9075-2 2011-12 working draft): MAX/MIN §10.9 SR 5f;
 * CASE and COALESCE §6.12 SR 1 and SR 5 with §9.5; ABS §6.28 SR 11; window
 * aggregates §6.10 SR 12; LAG §6.10 SR 7j v; FIRST_VALUE §6.10 SR 8c; scalar
 * subqueries §7.15 SR 5; derived tables, CTEs and LATERAL §7.6 SR 14 and SR 16;
 * UNION ALL §7.13 SR 21b with §9.5.
 *
 * <p>
 * Known deviations are listed with their issue numbers in
 * {@value #EXPECTED_FAILURES}. A listed case that starts passing fails the
 * test, so the list can only shrink. To regenerate the list of failing cases,
 * run with {@code -Dconformance.record=true}; the failures are written to
 * {@code target/type-matrix-failures.txt} and no case fails.
 */
class TypeConformanceMatrixTest {

  private static final String EXPECTED_FAILURES = "/conformance/type-matrix-expected-failures.txt";
  private static final Path RECORD_FILE = Path.of("target", "type-matrix-failures.txt");
  private static final boolean RECORD = Boolean.getBoolean("conformance.record");
  private static final Pattern ISSUE_REFERENCE = Pattern.compile("#\\d+");
  private static final Set<Integer> EXACT_NUMERIC = Set.of(Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT,
      Types.NUMERIC, Types.DECIMAL);
  private static final Set<Integer> APPROXIMATE_NUMERIC = Set.of(Types.REAL, Types.FLOAT, Types.DOUBLE);

  private static final List<Operand> OPERANDS = List.of(
      new Operand("SMALLINT", "CAST(cyl AS SMALLINT)", Types.SMALLINT, 0, true),
      new Operand("INTEGER", "cyl", Types.INTEGER, 0, true),
      new Operand("BIGINT", "CAST(cyl AS BIGINT)", Types.BIGINT, 0, true),
      new Operand("DECIMAL", "CAST(mpg AS DECIMAL(5,2))", Types.DECIMAL, 2, true),
      new Operand("REAL", "CAST(mpg AS REAL)", Types.REAL, -1, true),
      new Operand("DOUBLE", "mpg", Types.DOUBLE, -1, true), new Operand("VARCHAR", "model", Types.VARCHAR, -1, false),
      new Operand("BOOLEAN", "(cyl > 4)", Types.BOOLEAN, -1, false),
      new Operand("DATE", "CAST('2020-01-02' AS DATE)", Types.DATE, -1, false),
      new Operand("TIME", "CAST('03:04:05' AS TIME)", Types.TIME, -1, false),
      new Operand("TIMESTAMP", "CAST('2020-01-02 03:04:05.123456' AS TIMESTAMP(6))", Types.TIMESTAMP, -1, false));

  private static final List<Shape> SHAPES = List.of(new Shape("IDENTITY", "{x}", false, false, false),
      new Shape("MAX", "MAX({x})", true, false, false), new Shape("MIN", "MIN({x})", true, false, false),
      new Shape("CASE", "CASE WHEN cyl > 0 THEN {x} END", false, false, true),
      new Shape("COALESCE", "COALESCE({x}, {x})", false, false, true), new Shape("ABS", "ABS({x})", false, true, false),
      new Shape("WINDOW_MAX", "MAX({x}) OVER (PARTITION BY gear)", false, false, false),
      new Shape("FIRST_VALUE", "FIRST_VALUE({x}) OVER (ORDER BY model)", false, false, false),
      new Shape("LAG", "LAG({x}) OVER (ORDER BY model)", false, false, false),
      new Shape("SCALAR_SUBQUERY", "(SELECT MAX({x}) FROM mtcars)", false, false, false));

  private static Connection connection;
  private static Map<String, String> expectedFailures;
  private static final Map<String, QueryResult> BASELINES = new HashMap<>();
  private static final Map<String, String> RECORDED = new TreeMap<>();

  /**
   * An operand whose declared type every shape must preserve.
   *
   * @param name
   *          case identifier part
   * @param sql
   *          operand expression over {@code mtcars}
   * @param jdbcType
   *          expected JDBC type
   * @param scale
   *          expected scale for exact numeric operands, or -1 when not checked
   * @param numeric
   *          whether numeric-only shapes apply
   */
  private record Operand(String name, String sql, int jdbcType, int scale, boolean numeric) {
  }

  /**
   * An expression shape whose declared type is the operand's declared type.
   *
   * @param name
   *          case identifier part
   * @param template
   *          expression with {@code {x}} for the operand
   * @param aggregate
   *          whether the shape is an aggregate (adds the grouped context)
   * @param numericOnly
   *          whether the shape only applies to numeric operands
   * @param combination
   *          whether the declared type comes from §9.5 data type combination
   */
  private record Shape(String name, String template, boolean aggregate, boolean numericOnly, boolean combination) {
  }

  /** Query contexts the expression is evaluated in. */
  private enum Context {
    TOP, DERIVED, CTE, LATERAL, UNION_ALL, DISTINCT, GROUPED
  }

  /**
   * Opens the connection and reads the expected-failures list.
   *
   * @throws Exception
   *           if the fixture or the list cannot be read
   */
  @BeforeAll
  static void setUp() throws Exception {
    Path directory = Path.of(TypeConformanceMatrixTest.class.getResource("/mtcars.parquet").toURI()).getParent();
    connection = DriverManager.getConnection("jdbc:jparq:" + directory);
    expectedFailures = readExpectedFailures();
  }

  /**
   * Closes the connection and, in record mode, writes the failing cases.
   *
   * @throws Exception
   *           if closing or writing fails
   */
  @AfterAll
  static void tearDown() throws Exception {
    if (connection != null) {
      connection.close();
    }
    if (RECORD) {
      List<String> lines = new ArrayList<>();
      RECORDED.forEach((id, problems) -> lines.add(id + "  " + problems));
      Files.createDirectories(RECORD_FILE.getParent());
      Files.write(RECORD_FILE, lines, StandardCharsets.UTF_8);
    }
  }

  /**
   * Generates one dynamic test per operand, shape and context.
   *
   * @return the matrix cases
   */
  @TestFactory
  Stream<DynamicTest> matrix() {
    return cases().stream().map(c -> DynamicTest.dynamicTest(c.id(), () -> verify(c)));
  }

  /**
   * Verifies that every expected failure names a generated case and an issue.
   */
  @Test
  void expectedFailuresAreCurrent() {
    Set<String> ids = new HashSet<>();
    cases().forEach(c -> ids.add(c.id()));
    for (Map.Entry<String, String> entry : expectedFailures.entrySet()) {
      assertTrue(ids.contains(entry.getKey()), "Unknown case in " + EXPECTED_FAILURES + ": " + entry.getKey());
      assertTrue(ISSUE_REFERENCE.matcher(entry.getValue()).find(),
          "Expected failure without an issue reference: " + entry.getKey());
    }
  }

  /**
   * Builds every applicable matrix case.
   *
   * @return the cases in a stable order
   */
  private static List<Case> cases() {
    List<Case> cases = new ArrayList<>();
    for (Operand operand : OPERANDS) {
      for (Shape shape : SHAPES) {
        if (shape.numericOnly() && !operand.numeric()) {
          continue;
        }
        for (Context context : Context.values()) {
          if (context == Context.GROUPED && !shape.aggregate()) {
            continue;
          }
          cases.add(new Case(operand, shape, context));
        }
      }
    }
    return cases;
  }

  /**
   * Runs one case and compares the outcome with the expected-failures list.
   *
   * @param c
   *          the case
   */
  private static void verify(Case c) {
    List<String> problems = problems(c);
    String id = c.id();
    if (RECORD) {
      if (!problems.isEmpty()) {
        RECORDED.put(id, String.join("; ", problems));
      }
      return;
    }
    boolean listed = expectedFailures.containsKey(id);
    if (problems.isEmpty() && listed) {
      fail(id + " now passes; remove it from " + EXPECTED_FAILURES + " (" + expectedFailures.get(id) + ")");
    }
    if (!problems.isEmpty() && !listed) {
      fail(id + ": " + String.join("; ", problems) + "\n  SQL: " + c.sql());
    }
  }

  /**
   * Evaluates a case and lists every deviation found.
   *
   * @param c
   *          the case
   * @return the deviations, empty when the case conforms
   */
  private static List<String> problems(Case c) {
    List<String> problems = new ArrayList<>();
    Operand operand = c.operand();
    boolean combined = c.shape().combination() || c.context() == Context.UNION_ALL;
    try {
      QueryResult result = run(c.sql());
      if (!typeConforms(operand, result.jdbcType(), combined)) {
        problems.add("type " + typeName(result.jdbcType()) + ", expected " + expectedType(operand, combined));
      }
      if (operand.scale() >= 0 && EXACT_NUMERIC.contains(result.jdbcType()) && result.scale() != operand.scale()) {
        problems.add("scale " + result.scale() + ", expected " + operand.scale());
      }
      if (result.valueClassMismatch() != null) {
        problems.add(result.valueClassMismatch());
      }
      if (c.context() != Context.TOP && c.context() != Context.UNION_ALL) {
        QueryResult top = baseline(c);
        boolean topConforms = top != null && typeConforms(operand, top.jdbcType(), c.shape().combination());
        if (topConforms && top.jdbcType() != result.jdbcType()) {
          problems.add("type " + typeName(result.jdbcType()) + " differs from top level " + typeName(top.jdbcType()));
        }
        if (top != null && c.context() != Context.GROUPED && !top.values().equals(result.values())) {
          problems.add("values " + result.values() + ", top level " + top.values());
        }
      }
    } catch (SQLException e) {
      problems.add("error " + e.getSQLState() + ": " + firstLine(e.getMessage()));
    }
    return problems;
  }

  /**
   * Checks a reported type against the operand's declared type.
   *
   * @param operand
   *          the operand
   * @param jdbcType
   *          the reported JDBC type
   * @param combined
   *          whether §9.5 data type combination determines the type
   * @return true if the reported type conforms
   */
  private static boolean typeConforms(Operand operand, int jdbcType, boolean combined) {
    if (jdbcType == operand.jdbcType()) {
      return true;
    }
    if (!combined) {
      return false;
    }
    return EXACT_NUMERIC.contains(operand.jdbcType()) && EXACT_NUMERIC.contains(jdbcType)
        || APPROXIMATE_NUMERIC.contains(operand.jdbcType()) && APPROXIMATE_NUMERIC.contains(jdbcType);
  }

  /**
   * Describes the conforming types for a failure message.
   *
   * @param operand
   *          the operand
   * @param combined
   *          whether §9.5 data type combination determines the type
   * @return the description
   */
  private static String expectedType(Operand operand, boolean combined) {
    if (combined && EXACT_NUMERIC.contains(operand.jdbcType())) {
      return "exact numeric";
    }
    if (combined && APPROXIMATE_NUMERIC.contains(operand.jdbcType())) {
      return "approximate numeric";
    }
    return typeName(operand.jdbcType());
  }

  /**
   * Returns the result of the case's expression at top level.
   *
   * @param c
   *          the case
   * @return the top-level result, or null if the top-level query fails
   */
  private static QueryResult baseline(Case c) {
    Case top = new Case(c.operand(), c.shape(), Context.TOP);
    return BASELINES.computeIfAbsent(top.id(), id -> {
      try {
        return run(top.sql());
      } catch (SQLException e) {
        return null;
      }
    });
  }

  /**
   * Executes a single-column query.
   *
   * @param sql
   *          the query
   * @return metadata and normalized distinct values
   * @throws SQLException
   *           if the query fails
   */
  private static QueryResult run(String sql) throws SQLException {
    try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
      ResultSetMetaData metaData = rs.getMetaData();
      assertEquals(1, metaData.getColumnCount(), sql);
      String className = metaData.getColumnClassName(1);
      Set<Object> values = new HashSet<>();
      String mismatch = null;
      while (rs.next()) {
        Object value = rs.getObject(1);
        if (value != null && mismatch == null && !value.getClass().getName().equals(className)) {
          mismatch = "class " + className + " but value " + value.getClass().getName();
        }
        values.add(normalize(value));
      }
      return new QueryResult(metaData.getColumnType(1), metaData.getScale(1), mismatch, values);
    }
  }

  /**
   * Normalizes a value so equal SQL values compare equal regardless of their Java
   * class; type and class are checked separately.
   *
   * @param value
   *          the JDBC value
   * @return the normalized value
   */
  private static Object normalize(Object value) {
    if (value instanceof Number number) {
      return new BigDecimal(number.toString()).stripTrailingZeros();
    }
    return value;
  }

  /**
   * Names a JDBC type code.
   *
   * @param type
   *          the type code
   * @return the JDBC type name, or the code if unknown
   */
  private static String typeName(int type) {
    try {
      return JDBCType.valueOf(type).getName();
    } catch (IllegalArgumentException e) {
      return Integer.toString(type);
    }
  }

  /**
   * Returns the first line of a message.
   *
   * @param message
   *          the message, possibly null
   * @return the first line
   */
  private static String firstLine(String message) {
    if (message == null) {
      return "";
    }
    int newline = message.indexOf('\n');
    return newline < 0 ? message : message.substring(0, newline);
  }

  /**
   * Reads the expected-failures list: one case id per line followed by the issue
   * references; {@code #} starts a comment line.
   *
   * @return case id to issue references
   * @throws IOException
   *           if the list cannot be read
   */
  private static Map<String, String> readExpectedFailures() throws IOException {
    Map<String, String> failures = new HashMap<>();
    try (InputStream in = TypeConformanceMatrixTest.class.getResourceAsStream(EXPECTED_FAILURES)) {
      if (in == null) {
        return failures;
      }
      BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
      String line;
      while ((line = reader.readLine()) != null) {
        String trimmed = line.strip();
        if (trimmed.isEmpty() || trimmed.startsWith("#")) {
          continue;
        }
        String[] parts = trimmed.split("\\s+", 2);
        failures.put(parts[0], parts.length > 1 ? parts[1] : "");
      }
    }
    return failures;
  }

  /**
   * One matrix case.
   *
   * @param operand
   *          the operand
   * @param shape
   *          the expression shape
   * @param context
   *          the query context
   */
  private record Case(Operand operand, Shape shape, Context context) {

    /**
     * Returns the stable case identifier.
     *
     * @return operand/shape/context
     */
    String id() {
      return operand.name() + "/" + shape.name() + "/" + context.name();
    }

    /**
     * Builds the case's query.
     *
     * @return the SQL text
     */
    String sql() {
      String e = shape.template().replace("{x}", operand.sql());
      return switch (context) {
        case TOP -> "SELECT " + e + " AS v FROM mtcars";
        case DERIVED -> "SELECT v FROM (SELECT " + e + " AS v FROM mtcars) q";
        case CTE -> "WITH c AS (SELECT " + e + " AS v FROM mtcars) SELECT v FROM c";
        case LATERAL ->
          "SELECT l.v FROM (VALUES (1)) s(z) CROSS JOIN LATERAL (SELECT " + e + " AS v FROM mtcars WHERE s.z = 1) l";
        case UNION_ALL -> "SELECT " + e + " AS v FROM mtcars UNION ALL SELECT " + e + " AS v FROM mtcars";
        case DISTINCT -> "SELECT DISTINCT " + e + " AS v FROM mtcars";
        case GROUPED -> "SELECT " + e + " AS v FROM mtcars GROUP BY gear";
      };
    }
  }

  /**
   * Metadata and values of a single-column result.
   *
   * @param jdbcType
   *          reported JDBC type
   * @param scale
   *          reported scale
   * @param valueClassMismatch
   *          description of the first class mismatch, or null
   * @param values
   *          normalized distinct values
   */
  private record QueryResult(int jdbcType, int scale, String valueClassMismatch, Set<Object> values) {
  }
}
