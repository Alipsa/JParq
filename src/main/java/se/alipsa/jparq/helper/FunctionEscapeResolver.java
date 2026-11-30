package se.alipsa.jparq.helper;

import java.util.AbstractMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import se.alipsa.jparq.JParqDatabaseMetaData.JdbcDateTimeFunction;
import se.alipsa.jparq.JParqDatabaseMetaData.JdbcNumericFunction;
import se.alipsa.jparq.JParqDatabaseMetaData.JdbcStringFunction;
import se.alipsa.jparq.JParqDatabaseMetaData.JdbcSystemFunction;

/**
 * Resolves JDBC escape syntax function calls (e.g. {@code {fn CURDATE()}}) to
 * the native SQL function names understood by the engine before parsing.
 */
public final class FunctionEscapeResolver {

  private static final Pattern FUNCTION_ESCAPE = Pattern.compile(
      "\\{\\s*fn\\s+([^\\s\\(\\}]+)\\s*(\\((?:(?!\\{\\s*fn\\s)(?:\\{[^{}]*\\}|[^{}]))*\\))?\\s*\\}",
      Pattern.CASE_INSENSITIVE);
  private static final Map<String, FnMapping> FUNCTION_LOOKUP = Stream
      .of(Stream.of(JdbcDateTimeFunction.values())
          .map(f -> new AbstractMap.SimpleEntry<>(f.jdbcName().toUpperCase(Locale.ROOT),
              new FnMapping(f.sqlName(), f.noArg(), false))),
          Stream.of(JdbcStringFunction.values())
              .map(f -> new AbstractMap.SimpleEntry<>(f.jdbcName().toUpperCase(Locale.ROOT),
                  new FnMapping(f.sqlName(), false, false))),
          Stream.of(JdbcNumericFunction.values()).flatMap(FunctionEscapeResolver::mapNumericFunction),
          Stream.of(JdbcSystemFunction.values()).map(FunctionEscapeResolver::mapSystemFunction))
      .flatMap(s -> s).collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));

  private FunctionEscapeResolver() {
  }

  /**
   * Resolve JDBC function escapes to native SQL equivalents. Nested
   * {@code {fn ...}} escapes are resolved from the innermost outward: a match
   * requires its argument region to contain no other nested {@code {fn ...}}
   * escape, so one left-to-right pass resolves every innermost escape and the
   * pass repeats until none remain; the number of passes equals the nesting
   * depth. Balanced non-function escapes such as {@code {d '...'}} that sit
   * inside function arguments are carried through the replacement and resolved by
   * the parser. Unknown functions are unwrapped (braces removed) but otherwise
   * left unchanged. Quoted literals and identifiers are preserved verbatim. SQL
   * comments must be removed and quotes validated first; text without an opening
   * brace is returned directly.
   *
   * @param sql
   *          the SQL text that may contain JDBC escape functions
   * @return SQL with escapes replaced by native function calls
   * @throws IllegalArgumentException
   *           if SQL containing an opening brace has an unterminated quoted
   *           literal or identifier
   */
  public static String resolveJdbcFunctionEscapes(String sql) {
    if (sql == null || sql.indexOf('{') < 0) {
      return sql;
    }
    String current = sql;
    String previous;
    do {
      previous = current;
      Matcher matcher = escapeMatcher(current);
      StringBuilder sb = new StringBuilder(current.length());
      int offset = 0;
      while (matcher.find()) {
        String fnName = current.substring(matcher.start(1), matcher.end(1));
        String args = matcher.start(2) < 0 ? null : current.substring(matcher.start(2), matcher.end(2));
        sb.append(current, offset, matcher.start()).append(buildReplacement(fnName, args));
        offset = matcher.end();
      }
      current = sb.append(current, offset, current.length()).toString();
    } while (!current.equals(previous));
    return current;
  }

  /**
   * Matches JDBC function escapes in comment-free SQL text.
   *
   * @param sql
   *          the SQL text that may contain JDBC escape functions
   * @return a matcher over the masked text
   * @throws IllegalArgumentException
   *           if a quoted region is unterminated
   */
  private static Matcher escapeMatcher(String sql) {
    return FUNCTION_ESCAPE.matcher(SqlTextScanner.maskQuotedRegions(sql));
  }

  /**
   * Builds the native SQL replacement for one matched function escape.
   *
   * @param fnName
   *          the matched function name
   * @param args
   *          the matched parenthesized arguments, or null when absent
   * @return the replacement text
   */
  private static String buildReplacement(String fnName, String args) {
    if ("CONVERT".equalsIgnoreCase(fnName)) {
      return rewriteConvertEscape(args);
    }
    FnMapping mapping = FUNCTION_LOOKUP.get(fnName.toUpperCase(Locale.ROOT));
    if (mapping == null) {
      return fnName + (args == null ? "" : args);
    }
    if (mapping.noArg()) {
      return mapping.sqlName();
    }
    return mapping.sqlName() + (args == null ? (mapping.appendEmptyArgs() ? "()" : "") : args);
  }

  private static Stream<Map.Entry<String, FnMapping>> mapNumericFunction(JdbcNumericFunction function) {
    return function.jdbcNames().stream().map(name -> new AbstractMap.SimpleEntry<>(name.toUpperCase(Locale.ROOT),
        new FnMapping(function.sqlName(), false, false)));
  }

  private static Map.Entry<String, FnMapping> mapSystemFunction(JdbcSystemFunction function) {
    return new AbstractMap.SimpleEntry<>(function.jdbcName().toUpperCase(Locale.ROOT),
        new FnMapping(function.sqlName(), false, function.appendEmptyArgs()));
  }

  private static String rewriteConvertEscape(String args) {
    if (args == null) {
      return "CONVERT";
    }
    String trimmed = args.trim();
    if (!trimmed.startsWith("(") || !trimmed.endsWith(")")) {
      return "CONVERT" + args;
    }
    String inner = trimmed.substring(1, trimmed.length() - 1);
    int commaIndex = firstTopLevelComma(inner);
    if (commaIndex < 0) {
      return "CONVERT" + args;
    }
    String value = inner.substring(0, commaIndex).trim();
    String type = inner.substring(commaIndex + 1).trim();
    if (type.toUpperCase(Locale.ROOT).startsWith("USING")) {
      return "CONVERT" + args;
    }
    return "CAST(" + value + " AS " + type + ")";
  }

  private static int firstTopLevelComma(String input) {
    int depth = 0;
    String masked = SqlTextScanner.maskQuotedRegions(input);
    for (int i = 0; i < masked.length(); i++) {
      char ch = masked.charAt(i);
      if (ch == '(') {
        depth++;
      } else if (ch == ')') {
        depth = Math.max(0, depth - 1);
      } else if (ch == ',' && depth == 0) {
        return i;
      }
    }
    return -1;
  }

  private record FnMapping(String sqlName, boolean noArg, boolean appendEmptyArgs) {
  }
}
