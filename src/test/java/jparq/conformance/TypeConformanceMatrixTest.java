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
import java.sql.Time;
import java.sql.Types;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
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
import se.alipsa.jparq.engine.PadSpaceCollation;

/**
 * Conformance matrix for declared result types.
 *
 * <p>
 * Every case combines an operand type, an expression shape whose declared type
 * the SQL standard defines as the operand's type, and a query context. Each
 * case checks that:
 * <ol>
 * <li>the JDBC type is the operand's declared type and, for exact numeric
 * operands, the scale is the operand's scale. Where the operand declares a
 * precision, the reported precision is the declared one, the JDBC length in
 * characters of the string representation: DECIMAL(5,2) reports 5, VARCHAR(10)
 * reports 10, DATE reports 10 ({@code yyyy-mm-dd}), TIME(3) reports 12
 * ({@code hh:mm:ss.fff}) with scale 3, and TIMESTAMP(6) reports 26
 * ({@code yyyy-mm-dd hh:mm:ss.ffffff}) with scale 6, matching the lengths of
 * §6.1 SR 37. Where the type comes from §9.5 (CASE, COALESCE and UNION ALL),
 * only §9.5 SR 3c and 3d leave the precision implementation-defined, so a
 * numeric operand conforms to any exact numeric type with the same scale or to
 * any approximate numeric type and its declared precision is not checked; §9.5
 * SR 3a iii 2 defines the length of a character combination and SR 3e the
 * fractional seconds precision of a datetime combination, so VARCHAR(10), DATE,
 * TIME(3) and TIMESTAMP(6) are checked there too;</li>
 * <li>derived tables, CTEs, recursive CTEs, LATERAL, DISTINCT and grouping keep
 * the type the expression has at top level (§7.6 SR 14 and SR 16; a recursive
 * CTE's recursively referred column takes the anchor branch's declared type,
 * §7.13 SR 21 b iv 3 B, and the matrix's recursive term advances a row counter
 * once while the outer query filters to those rows, so every compared value
 * passes through the alignment);</li>
 * <li>{@code getColumnClassName} matches the class of every non-null
 * value;</li>
 * <li>the multiset of values equals that of the same expression at top level;
 * the DISTINCT context compares distinct values under the engine's PAD SPACE
 * equality (8.2 general rule 3d) and the grouped context skips this check.</li>
 * </ol>
 *
 * <p>
 * The quotient shapes ({@code SUM({x}) / COUNT(*)} and {@code {x} / 3}) are the
 * exceptions to the operand's declared type: 6.27 SR 1d leaves the precision
 * and scale of division implementation-defined, so their metadata is checked
 * against JParq's quotient policy bounds of #381 and #382 (6.27 general rule 5
 * b requires the value to be representable in the declared type), and a UNION
 * ALL combination keeps the common scale while its precision stays
 * implementation-defined (§9.5 SR 3c).
 *
 * <p>
 * Standard rules (ISO/IEC 9075-2 2011-12 working draft): MAX/MIN §10.9 SR 5f;
 * CASE and COALESCE §6.12 SR 1 and SR 5 with §9.5; division §6.27 GR 5b and SR
 * 1d; ABS §6.28 SR 11; window aggregates §6.10 SR 12; LAG §6.10 SR 7j v;
 * FIRST_VALUE §6.10 SR 8c; scalar subqueries §7.15 SR 5; derived tables, CTEs
 * and LATERAL §7.6 SR 14 and SR 16; recursive CTEs §7.13 SR 21 b iv 3 B; UNION
 * ALL §7.13 SR 21b with §9.5; datetime type lengths §6.1 SR 37.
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
      new Operand("SMALLINT", "CAST(cyl AS SMALLINT)", Types.SMALLINT, 0, -1, true),
      new Operand("INTEGER", "cyl", Types.INTEGER, 0, -1, true),
      new Operand("BIGINT", "CAST(cyl AS BIGINT)", Types.BIGINT, 0, -1, true),
      new Operand("DECIMAL", "CAST(mpg AS DECIMAL(5,2))", Types.DECIMAL, 2, 5, true),
      new Operand("REAL", "CAST(mpg AS REAL)", Types.REAL, -1, -1, true),
      new Operand("DOUBLE", "mpg", Types.DOUBLE, -1, -1, true),
      new Operand("APPROX_LITERAL", "3.5e0", Types.DOUBLE, -1, -1, true),
      new Operand("VARCHAR", "CAST(model AS VARCHAR(10))", Types.VARCHAR, -1, 10, false),
      new Operand("BOOLEAN", "(cyl > 4)", Types.BOOLEAN, -1, -1, false),
      new Operand("DATE", "CAST('2020-01-02' AS DATE)", Types.DATE, -1, 10, false),
      new Operand("TIME", "CAST('03:04:05.123' AS TIME(3))", Types.TIME, 3, 12, false),
      new Operand("TIMESTAMP", "CAST('2020-01-02 03:04:05.123456' AS TIMESTAMP(6))", Types.TIMESTAMP, 6, 26, false));

  private static final List<Shape> SHAPES = List.of(new Shape("IDENTITY", "{x}", false, false, false),
      new Shape("MAX", "MAX({x})", true, false, false), new Shape("MIN", "MIN({x})", true, false, false),
      new Shape("CASE", "CASE WHEN cyl > 0 THEN {x} END", false, false, true),
      new Shape("COALESCE", "COALESCE({x}, {x})", false, false, true), new Shape("ABS", "ABS({x})", false, true, false),
      new Shape("AGG_QUOTIENT", "SUM({x}) / COUNT(*)", true, true, false, true),
      new Shape("ROW_QUOTIENT", "{x} / 3", false, true, false, true),
      new Shape("WINDOW_MAX", "MAX({x}) OVER (PARTITION BY gear)", false, false, false),
      new Shape("FIRST_VALUE", "FIRST_VALUE({x}) OVER (ORDER BY model)", false, false, false),
      new Shape("LAG", "LAG({x}) OVER (ORDER BY model)", false, false, false),
      new Shape("SCALAR_SUBQUERY", "(SELECT MAX({x}) FROM mtcars)", false, false, false));

  private static Connection connection;
  private static Map<String, String> expectedFailures;
  private static Set<String> duplicateExpectedFailures = Set.of();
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
   *          expected scale for exact numeric operands and for the fractional
   *          seconds of TIME and TIMESTAMP operands, or -1 when not checked
   * @param precision
   *          expected precision for operands that declare one, or -1 when not
   *          checked
   * @param numeric
   *          whether numeric-only shapes apply
   */
  private record Operand(String name, String sql, int jdbcType, int scale, int precision, boolean numeric) {
  }

  /**
   * An expression shape whose declared type is the operand's declared type, or,
   * for a quotient shape, the quotient policy bounds.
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
   * @param quotient
   *          whether the declared type is the quotient policy of
   *          {@link #quotientBounds(Operand)} or
   *          {@link #rowQuotientBounds(Operand)} (#381, #382)
   */
  private record Shape(String name, String template, boolean aggregate, boolean numericOnly, boolean combination,
      boolean quotient) {

    /**
     * Declares a shape whose declared type is the operand's declared type.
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
    Shape(String name, String template, boolean aggregate, boolean numericOnly, boolean combination) {
      this(name, template, aggregate, numericOnly, combination, false);
    }
  }

  /** Query contexts the expression is evaluated in. */
  private enum Context {
    TOP, DERIVED, CTE, RECURSIVE_CTE, LATERAL, UNION_ALL, DISTINCT, GROUPED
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
   * Verifies that every expected failure names a generated case and an issue, and
   * that no case is listed twice.
   */
  @Test
  void expectedFailuresAreCurrent() {
    assertTrue(duplicateExpectedFailures.isEmpty(),
        "Duplicate case in " + EXPECTED_FAILURES + ": " + duplicateExpectedFailures);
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
    // Row predicates produce BOOLEAN in every materializing context (#388).
    for (Operand operand : List.of(new Operand("ROW_EQUAL", "(cyl, gear) = (6, 4)", Types.BOOLEAN, -1, -1, false),
        new Operand("ROW_IN", "(cyl, gear) IN ((6, 4), (4, 3))", Types.BOOLEAN, -1, -1, false),
        new Operand("ROW_ANY", "(cyl, gear) = ANY (SELECT 6, 4)", Types.BOOLEAN, -1, -1, false))) {
      for (Context context : Context.values()) {
        Shape shape = new Shape("IDENTITY", context == Context.GROUPED ? "MAX({x})" : "{x}", context == Context.GROUPED,
            false, false);
        cases.add(new Case(operand, shape, context));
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
      if (c.shape().quotient()) {
        problems.addAll(quotientProblems(c, operand, result));
      } else {
        if (!typeConforms(operand, result.jdbcType(), combined)) {
          problems.add("type " + typeName(result.jdbcType()) + ", expected " + expectedType(operand, combined));
        }
        if (precisionIsChecked(operand, combined) && result.precision() != operand.precision()) {
          problems.add("precision " + result.precision() + ", expected " + operand.precision());
        }
        if (operand.scale() >= 0 && scaleIsChecked(result) && result.scale() != operand.scale()) {
          problems.add("scale " + result.scale() + ", expected " + operand.scale());
        }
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
        if (top != null && c.context() != Context.GROUPED && !valuesEqual(c.context(), top.values(), result.values())) {
          problems.add("values " + display(result.values()) + ", top level " + display(top.values()));
        }
      }
    } catch (SQLException e) {
      problems.add("error " + e.getSQLState() + ": " + firstLine(e.getMessage()));
    } catch (RuntimeException | AssertionError e) {
      problems.add("exception " + e.getClass().getName() + ": " + firstLine(e.getMessage()));
    }
    return problems;
  }

  /**
   * Compares the metadata of a quotient case with the quotient policy bounds of
   * its operand. ISO/IEC 9075-2 6.27 SR 1d leaves the precision and scale of
   * division implementation-defined and general rule 5 b requires the quotient
   * value to be representable in the declared result type, so the bounds are
   * JParq's quotient policy of #381 and #382 and the check is a policy regression
   * check rather than a standard conformance check. A UNION ALL combination keeps
   * the common scale (§9.5 SR 3c) but leaves the precision
   * implementation-defined, like every other combination.
   *
   * @param c
   *          the case
   * @param operand
   *          the operand
   * @param result
   *          the case result
   * @return the deviations, empty when the metadata conforms to the policy
   */
  private static List<String> quotientProblems(Case c, Operand operand, QueryResult result) {
    List<String> problems = new ArrayList<>();
    QuotientBounds bounds = c.shape().name().equals("ROW_QUOTIENT")
        ? rowQuotientBounds(operand)
        : quotientBounds(operand);
    boolean combined = c.context() == Context.UNION_ALL;
    if (combined) {
      boolean exact = EXACT_NUMERIC.contains(operand.jdbcType()) && EXACT_NUMERIC.contains(result.jdbcType());
      boolean approximate = APPROXIMATE_NUMERIC.contains(operand.jdbcType())
          && APPROXIMATE_NUMERIC.contains(result.jdbcType());
      if (!exact && !approximate) {
        problems.add("type " + typeName(result.jdbcType()) + ", expected " + expectedType(operand, true));
      }
    } else if (result.jdbcType() != bounds.jdbcType()) {
      problems.add("type " + typeName(result.jdbcType()) + ", expected " + typeName(bounds.jdbcType()));
    }
    if (!combined && bounds.precision() > 0 && result.precision() != bounds.precision()) {
      problems.add("precision " + result.precision() + ", expected " + bounds.precision());
    }
    if (bounds.scale() > 0 && scaleIsChecked(result) && result.scale() != bounds.scale()) {
      problems.add("scale " + result.scale() + ", expected " + bounds.scale());
    }
    return problems;
  }

  /**
   * Reports the policy bounds of the aggregate quotient {@code SUM({x}) /
   * COUNT(*)} for an operand. The quotient policy reserves the left operand's
   * scale plus the greater of four fractional digits and the divisor's digit
   * count plus one, where COUNT(*) declares the nineteen-digit capacity of
   * BIGINT, and enough integer digits to hold the largest representable quotient.
   * SUM of an exact integer operand declares BIGINT, so the bounds are
   * DECIMAL(39,20); SUM of DECIMAL(5,2) declares DECIMAL(24,2), so the bounds are
   * DECIMAL(44,22); SUM of an approximate operand stays approximate, where no
   * exact policy applies and the division keeps its approximate inference.
   *
   * @param operand
   *          the operand
   * @return the expected bounds, with a precision or scale of 0 where the value
   *         is not checked
   */
  private static QuotientBounds quotientBounds(Operand operand) {
    return switch (operand.name()) {
      case "SMALLINT", "INTEGER", "BIGINT" -> new QuotientBounds(Types.DECIMAL, 39, 20);
      case "DECIMAL" -> new QuotientBounds(Types.DECIMAL, 44, 22);
      default -> new QuotientBounds(Types.DOUBLE, 0, 0);
    };
  }

  /**
   * Reports the policy bounds of the row-level quotient {@code {x} / 3} for an
   * operand. The quotient policy reserves the left operand's scale plus the
   * greater of four fractional digits and the divisor's digit count plus one, and
   * enough integer digits to hold the largest representable quotient; the
   * single-digit divisor 3 reserves the plain four digits, the documented
   * rounding boundary of the policy. An exact integer operand declares its JDBC
   * precision, so SMALLINT, INTEGER, and BIGINT operands report DECIMAL(9,4),
   * DECIMAL(14,4), and DECIMAL(23,4), and a DECIMAL(5,2) operand reports
   * DECIMAL(9,6). An approximate operand stays approximate, where no exact policy
   * applies.
   *
   * @param operand
   *          the operand
   * @return the expected bounds, with a precision or scale of 0 where the value
   *         is not checked
   */
  private static QuotientBounds rowQuotientBounds(Operand operand) {
    return switch (operand.name()) {
      case "SMALLINT" -> new QuotientBounds(Types.DECIMAL, 9, 4);
      case "INTEGER" -> new QuotientBounds(Types.DECIMAL, 14, 4);
      case "BIGINT" -> new QuotientBounds(Types.DECIMAL, 23, 4);
      case "DECIMAL" -> new QuotientBounds(Types.DECIMAL, 9, 6);
      default -> new QuotientBounds(Types.DOUBLE, 0, 0);
    };
  }

  /**
   * Checks whether the reported precision is compared with the operand's declared
   * precision. §9.5 SR 3c and 3d leave the precision of a numeric combination
   * implementation-defined, so a numeric operand is only checked where no
   * combination applies; §9.5 SR 3a iii 2 defines the length of a character
   * combination and SR 3e the fractional seconds precision of a datetime
   * combination, so those operands are checked everywhere.
   *
   * @param operand
   *          the operand
   * @param combined
   *          whether §9.5 data type combination determines the type
   * @return true if the precision is checked
   */
  private static boolean precisionIsChecked(Operand operand, boolean combined) {
    return operand.precision() >= 0 && (!combined
        || !(EXACT_NUMERIC.contains(operand.jdbcType()) || APPROXIMATE_NUMERIC.contains(operand.jdbcType())));
  }

  /**
   * Checks whether the reported scale is compared with the operand's scale: for
   * exact numeric results §9.5 SR 3c defines the scale of the combination and for
   * TIME and TIMESTAMP results SR 3e the fractional seconds precision, so both
   * are checked wherever the combination applies.
   *
   * @param result
   *          the case result
   * @return true if the scale is checked
   */
  private static boolean scaleIsChecked(QueryResult result) {
    return EXACT_NUMERIC.contains(result.jdbcType()) || result.jdbcType() == Types.TIMESTAMP
        || result.jdbcType() == Types.TIME;
  }

  /**
   * Compares the values of a case with the top-level values. Every context but
   * DISTINCT compares the full multiset, so a context that duplicates or drops
   * rows is caught; DISTINCT legitimately reduces duplicates and may keep either
   * of two PAD SPACE-equal values.
   *
   * @param context
   *          the query context
   * @param top
   *          the top-level values
   * @param values
   *          the case's values
   * @return true if the values correspond
   */
  private static boolean valuesEqual(Context context, List<Object> top, List<Object> values) {
    if (context == Context.DISTINCT) {
      return distinctValues(top).equals(distinctValues(values));
    }
    return valueCounts(top).equals(valueCounts(values));
  }

  /**
   * The distinct values under the engine's PAD SPACE equality: 8.2 general rule
   * 3b makes strings that differ only in trailing spaces equal and 3d lets
   * DISTINCT keep either of them, so the DISTINCT context must not tell them
   * apart. Only DISTINCT normalizes; other contexts must not hide trailing spaces
   * added or removed by the context.
   *
   * @param values
   *          the normalized values
   * @return the distinct values, without the trailing spaces of strings
   */
  private static Set<Object> distinctValues(List<Object> values) {
    Set<Object> distinct = new HashSet<>();
    values.forEach(value -> distinct.add(value instanceof String string ? PadSpaceCollation.key(string) : value));
    return distinct;
  }

  /**
   * Counts the occurrences of each value.
   *
   * @param values
   *          the normalized values
   * @return value to occurrence count
   */
  private static Map<Object, Long> valueCounts(List<Object> values) {
    Map<Object, Long> counts = new HashMap<>();
    values.forEach(value -> counts.merge(value, 1L, Long::sum));
    return counts;
  }

  /**
   * Formats values for a failure message: each value as its class name and the
   * value, sorted so the message is deterministic.
   *
   * @param values
   *          the normalized values
   * @return the formatted values, sorted
   */
  private static List<String> display(List<Object> values) {
    return values.stream().map(value -> value == null ? "null" : displayValue(value)).sorted().toList();
  }

  /**
   * Formats one value for a failure message: its class name and the value.
   * java.sql.Time's toString() and toLocalTime() both drop the fractional
   * seconds, so a Time that lost its fraction would look identical to one that
   * kept it; Time values are therefore formatted from their instant in the system
   * default zone, the same zone Time's own formatting uses, which keeps the
   * fraction visible.
   *
   * @param value
   *          the value, not null
   * @return the formatted value
   */
  private static String displayValue(Object value) {
    String prefix = value.getClass().getName() + ":";
    if (value instanceof Time time) {
      return prefix + Instant.ofEpochMilli(time.getTime()).atZone(ZoneId.systemDefault()).toLocalTime();
    }
    return prefix + value;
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
   * @return metadata and normalized values
   * @throws SQLException
   *           if the query fails
   */
  private static QueryResult run(String sql) throws SQLException {
    try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
      ResultSetMetaData metaData = rs.getMetaData();
      assertEquals(1, metaData.getColumnCount(), sql);
      String className = metaData.getColumnClassName(1);
      List<Object> values = new ArrayList<>();
      String mismatch = null;
      while (rs.next()) {
        Object value = rs.getObject(1);
        if (value != null && mismatch == null && !value.getClass().getName().equals(className)) {
          mismatch = "class " + className + " but value " + value.getClass().getName();
        }
        values.add(normalize(value));
      }
      return new QueryResult(metaData.getColumnType(1), metaData.getPrecision(1), metaData.getScale(1), mismatch,
          values);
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
   * references; {@code #} starts a comment line. Case ids that appear more than
   * once are collected in {@code duplicateExpectedFailures} for
   * {@link #expectedFailuresAreCurrent()} to reject.
   *
   * @return case id to issue references
   * @throws IOException
   *           if the list cannot be read
   */
  private static Map<String, String> readExpectedFailures() throws IOException {
    Map<String, String> failures = new HashMap<>();
    Set<String> duplicates = new LinkedHashSet<>();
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
        if (failures.put(parts[0], parts.length > 1 ? parts[1] : "") != null) {
          duplicates.add(parts[0]);
        }
      }
    }
    duplicateExpectedFailures = duplicates;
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
        case RECURSIVE_CTE -> "WITH RECURSIVE c AS (SELECT " + e + " AS v, 0 AS k FROM mtcars"
            + " UNION ALL SELECT v, k + 1 FROM c WHERE k < 1) SELECT v FROM c WHERE k = 1";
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
   * @param precision
   *          reported precision
   * @param scale
   *          reported scale
   * @param valueClassMismatch
   *          description of the first class mismatch, or null
   * @param values
   *          normalized values in reading order
   */
  private record QueryResult(int jdbcType, int precision, int scale, String valueClassMismatch, List<Object> values) {
  }

  /**
   * The expected metadata of an aggregate quotient case.
   *
   * @param jdbcType
   *          expected JDBC type
   * @param precision
   *          expected precision, or 0 where the precision is not checked
   * @param scale
   *          expected scale, or 0 where the scale is not checked
   */
  private record QuotientBounds(int jdbcType, int precision, int scale) {
  }
}
