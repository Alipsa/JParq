package jparq.helper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.helper.FunctionEscapeResolver;

/** Unit tests for {@link FunctionEscapeResolver}. */
class FunctionEscapeResolverTest {

  /**
   * Unwraps unknown function names while retaining their quoted components.
   *
   * @param name
   *          the function name, including quoted identifier text
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "\"schema\".myfn", "\"MyFn\"", "x\"y\"", "`MyFn`"
  })
  void preservesQuotedFunctionNames(String name) {
    assertEquals("SELECT " + name + "(1)",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn " + name + "(1)}"));
  }

  /**
   * Keeps malformed escapes intact instead of consuming literals as whitespace.
   *
   * @param escape
   *          an escape containing quoted text outside the arguments
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "{fn UCASE 'x'}", "{fn'abc'UCASE('a')}", "{'lit' fn UCASE('a')}", "{fn UCASE('a') 'junk'}", "{fn UCASE $$x$$}",
      "{fn UCASE('a') \"junk\"}", "{fn UCASE('a') `junk`}"
  })
  void preservesMalformedEscapesContainingQuotes(String escape) {
    String sql = "SELECT " + escape + ", {fn LCASE('B')}";
    assertEquals("SELECT " + escape + ", LOWER('B')", FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  /**
   * Leaves escape-like text inside SQL quotes unchanged.
   *
   * @param quoted
   *          a quoted literal or identifier
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "'{fn UCASE(''a'')}'", "$${fn UCASE('a')}$$", "\"{fn UCASE('a')}\"", "`{fn UCASE('a')}`", "'it''s {fn NOW()}'",
      "\"a\"\"{fn NOW()}\"", "`a``{fn NOW()}`", "$$'\"` {fn NOW()}$$"
  })
  void preservesQuotedEscapesAlongsideRealEscapes(String quoted) {
    String sql = "SELECT {fn LCASE('A')}, " + quoted + ", {fn UCASE('b')}";
    assertEquals("SELECT LOWER('A'), " + quoted + ", UPPER('b')",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  /** Keeps quoted braces and escape text inside genuine function arguments. */
  @Test
  void preservesQuotedFunctionArguments() {
    String sql = "SELECT {fn LCASE('{fn UCASE(''A'')}')}, {fn UCASE($$a}b$$)}";
    assertEquals("SELECT LOWER('{fn UCASE(''A'')}'), UPPER($$a}b$$)",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  /** Ignores punctuation in quoted arguments when finding a CONVERT separator. */
  @Test
  void convertEscapePreservesQuotedPunctuation() {
    assertEquals("SELECT CAST('a,b){}' AS VARCHAR)",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn CONVERT('a,b){}', VARCHAR)}"));
    assertEquals("SELECT CAST($$a,b){}$$ AS VARCHAR)",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn CONVERT($$a,b){}$$, VARCHAR)}"));
  }

  @Test
  void resolvesKnownNoArgFunctionsWithoutParentheses() {
    String curDate = FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn CURDATE()}").trim();
    String curTime = FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn curtime()}").trim();
    String now = FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn NOW()}").trim();
    assertEquals("CURRENT_DATE", curDate.substring("SELECT ".length()));
    assertEquals("CURRENT_TIME", curTime.substring("SELECT ".length()));
    assertEquals("CURRENT_TIMESTAMP", now.substring("SELECT ".length()));
  }

  @Test
  void resolvesKnownFunctionsWithArguments() {
    String sql = "SELECT {fn DAYOFWEEK(col)}";
    assertEquals("SELECT DAYOFWEEK(col)", FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
    String lcase = "select {fn LCASE(col)}";
    assertEquals("select LOWER(col)", FunctionEscapeResolver.resolveJdbcFunctionEscapes(lcase));
    String charFn = "SELECT {fn CHAR(65)}";
    assertEquals("SELECT CHAR(65)", FunctionEscapeResolver.resolveJdbcFunctionEscapes(charFn));
  }

  /** Resolves nested function escapes from the innermost escape outward. */
  @Test
  void resolvesNestedFunctionEscapesFromInnermostOutward() {
    assertEquals("SELECT UPPER(LOWER('Ab'))",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn UCASE({fn LCASE('Ab')})}"));
    assertEquals("SELECT TIMESTAMPADD(SQL_TSI_DAY, 1, CURRENT_TIMESTAMP)",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn TIMESTAMPADD(SQL_TSI_DAY, 1, {fn NOW()})}"));
  }

  /**
   * Resolves more than two nesting levels and unwraps unknown nested wrappers.
   */
  @Test
  void resolvesDeeplyNestedAndUnknownFunctionEscapes() {
    assertEquals("SELECT UPPER(CONCAT(LOWER('a'), 'b'))",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn UCASE({fn CONCAT({fn LCASE('a')}, 'b')})}"));
    assertEquals("SELECT MYFN(LOWER('a'))",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn MYFN({fn LCASE('a')})}"));
  }

  /** Resolves each sibling nested escape independently, ignoring case. */
  @Test
  void resolvesSiblingNestedFunctionEscapesCaseInsensitively() {
    assertEquals("select UPPER(LOWER('a')), UPPER(LOWER('b'))", FunctionEscapeResolver
        .resolveJdbcFunctionEscapes("select {fn ucase({fn lcase('a')})}, {fn UCASE({fn lcase('b')})}"));
  }

  /**
   * Rewrites the enclosing escape while keeping balanced non-function escapes for
   * the parser.
   */
  @Test
  void nonFunctionEscapesInsideArgumentsPassThrough() {
    assertEquals("SELECT YEAR({d '2024-02-29'}), UPPER(LOWER('a'))", FunctionEscapeResolver
        .resolveJdbcFunctionEscapes("SELECT {fn YEAR({d '2024-02-29'})}, {fn UCASE({fn LCASE('a')})}"));
  }

  /**
   * Rewrites CONVERT escapes whose arguments contain non-function escapes or
   * nested function escapes, so the CAST rewrite still runs.
   */
  @Test
  void convertEscapeResolvesEscapedArguments() {
    assertEquals("SELECT CAST({d '2024-02-29'} AS VARCHAR)",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn CONVERT({d '2024-02-29'}, VARCHAR)}"));
    assertEquals("SELECT CAST(CURRENT_DATE AS VARCHAR)",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn CONVERT({fn CURDATE()}, VARCHAR)}"));
    assertEquals("SELECT UPPER(CAST({ts '2024-02-29 10:00:00'} AS VARCHAR))", FunctionEscapeResolver
        .resolveJdbcFunctionEscapes("SELECT {fn UCASE({fn CONVERT({ts '2024-02-29 10:00:00'}, VARCHAR)})}"));
  }

  /**
   * Resolves many independent escapes in a single statement, as emitted by
   * generated multi-row VALUES lists. This is a correctness guard only; the pass
   * count is benchmarked rather than asserted because wall-clock timing
   * assertions are flaky.
   */
  @Test
  void resolvesManyIndependentEscapes() {
    StringBuilder input = new StringBuilder("SELECT ");
    StringBuilder expected = new StringBuilder("SELECT ");
    for (int i = 0; i < 50; i++) {
      if (i > 0) {
        input.append(", ");
        expected.append(", ");
      }
      input.append("{fn UCASE('v").append(i).append("')}");
      expected.append("UPPER('v").append(i).append("')");
    }
    assertEquals(expected.toString(), FunctionEscapeResolver.resolveJdbcFunctionEscapes(input.toString()));
  }

  /**
   * Does not treat escape-shaped text inside quoted arguments as a nested escape.
   */
  @Test
  void ignoresQuotedNestedEscapeTextInsideArguments() {
    assertEquals("SELECT UPPER('{fn NOW()}')",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes("SELECT {fn UCASE('{fn NOW()}')}"));
  }

  @Test
  void resolvesNumericFunctionsAndAliases() {
    String canonical = "SELECT {fn ABS(-10.5)}, {fn CEILING(4.2)}, {fn RAND(5)}, {fn TRUNCATE(4.567, 2)}, {fn PI()}";
    assertEquals("SELECT ABS(-10.5), CEILING(4.2), RAND(5), TRUNCATE(4.567, 2), PI()",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes(canonical));

    String aliases = "SELECT {fn ceil(1.2)}, {fn pow(2,3)}, {fn random(7)}, {fn trunc(9.99,1)}";
    assertEquals("SELECT CEILING(1.2), POWER(2,3), RAND(7), TRUNCATE(9.99,1)",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes(aliases));
  }

  @Test
  void resolvesSystemFunctions() {
    String sql = "SELECT {fn DATABASE}, {fn IFNULL(col, 'x')}, {fn USER}";
    assertEquals("SELECT DATABASE(), COALESCE(col, 'x'), USER()",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  @Test
  void leavesUnknownFunctionsIntact() {
    String sql = "SELECT {fn CUSTOM_FN(1, 2)}";
    assertEquals("SELECT CUSTOM_FN(1, 2)", FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  @Test
  void returnsInputWhenNullOrEmpty() {
    assertNull(FunctionEscapeResolver.resolveJdbcFunctionEscapes(null));
    assertEquals("", FunctionEscapeResolver.resolveJdbcFunctionEscapes(""));
  }

  @Test
  void handlesCaseInsensitivityAndMixedSpacing() {
    String sql = "select {  Fn   dayofyear( col ) }";
    assertEquals("select DAYOFYEAR( col )", FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  @Test
  void ignoresStringsWithoutEscapes() {
    String sql = "SELECT 'quoted text', \"identifier\", `name`, $$literal$$";
    assertSame(sql, FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  @Test
  void convertEscapeWithUsingClauseIsNotRewritten() {
    // CONVERT with USING clause should not be rewritten to CAST
    String sql = "SELECT {fn CONVERT('text', USING UTF8)}";
    assertEquals("SELECT CONVERT('text', USING UTF8)", FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  @Test
  void convertEscapeWithTypeCastIsRewrittenToCast() {
    // CONVERT with type (not USING) should be rewritten to CAST
    String sql = "SELECT {fn CONVERT(value, INTEGER)}";
    assertEquals("SELECT CAST(value AS INTEGER)", FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  @Test
  void convertEscapeWithNestedFunctionCall() {
    // Nested function calls with parentheses should be handled by
    // firstTopLevelComma
    String sql = "SELECT {fn CONVERT(CONCAT(a, b), VARCHAR)}";
    assertEquals("SELECT CAST(CONCAT(a, b) AS VARCHAR)", FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  @Test
  void convertEscapeWithMultipleCommasInNestedFunction() {
    // Edge case: nested function with multiple commas should find the top-level
    // comma
    String sql = "SELECT {fn CONVERT(SUBSTRING(text, 1, 5), VARCHAR)}";
    assertEquals("SELECT CAST(SUBSTRING(text, 1, 5) AS VARCHAR)",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  @Test
  void convertEscapeWithDeeplyNestedParentheses() {
    // Edge case: deeply nested parentheses
    String sql = "SELECT {fn CONVERT(COALESCE(NULL, CONCAT('a', 'b'), 'default'), VARCHAR)}";
    assertEquals("SELECT CAST(COALESCE(NULL, CONCAT('a', 'b'), 'default') AS VARCHAR)",
        FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  @Test
  void convertEscapeWithNoCommaPassesThrough() {
    // Edge case: CONVERT with no comma (malformed) should pass through unchanged
    String sql = "SELECT {fn CONVERT(value)}";
    assertEquals("SELECT CONVERT(value)", FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }

  @Test
  void convertEscapeWithEmptyArgsPassesThrough() {
    // Edge case: CONVERT with empty args
    String sql = "SELECT {fn CONVERT()}";
    assertEquals("SELECT CONVERT()", FunctionEscapeResolver.resolveJdbcFunctionEscapes(sql));
  }
}
