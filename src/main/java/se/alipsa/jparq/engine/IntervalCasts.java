package se.alipsa.jparq.engine;

import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.Types;
import java.time.DateTimeException;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.IntervalExpression;
import org.apache.avro.Schema;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.helper.IntervalQualifier;
import se.alipsa.jparq.helper.IntervalType;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalInterval;

/**
 * Shares interval CAST declarations, source validation, and conversion.
 */
public final class IntervalCasts {
  private static final Pattern INTEGER_FIELD = Pattern.compile("[+-]?[0-9]+");
  private static final Pattern SECOND_FIELD = Pattern.compile("[+-]?[0-9]+(\\.[0-9]*)?");
  private static final Pattern INTERVAL_LITERAL = Pattern.compile(
      "INTERVAL\\s*(?:([+-])\\s*)?'([^']*)'\\s*(YEAR|MONTH|DAY|HOUR|MINUTE|SECOND)\\b"
          + "(?:\\s*\\(\\s*([0-9]+)\\s*(?:,\\s*([0-9]+)\\s*)?\\))?"
          + "(?:\\s*TO\\s+(YEAR|MONTH|DAY|HOUR|MINUTE|SECOND)(?:\\s*\\(\\s*([0-9]+)\\s*\\))?)?",
      Pattern.CASE_INSENSITIVE);

  /** Prevents utility construction. */
  private IntervalCasts() {
  }

  /**
   * Resolves the fields and precision of an interval CAST without reading rows.
   *
   * @param cast
   *          the CAST declaration
   * @return the interval schema, or null for a different target type
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for an invalid interval qualifier
   */
  public static Schema schema(CastExpression cast) {
    Converter converter = compile(cast);
    return converter == null ? null : converter.declaration;
  }

  /**
   * Compiles the stable interval CAST rules for reuse by a row evaluator.
   *
   * @param cast
   *          the CAST declaration
   * @return the compiled converter, or null for a noninterval target
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for an invalid interval qualifier
   */
  public static Converter compile(CastExpression cast) {
    if (cast.getColDataType() == null || !"INTERVAL".equalsIgnoreCase(cast.getColDataType().getDataType())) {
      return null;
    }
    var qualifier = cast.getColDataType().getIntervalQualifier();
    if (qualifier == null) {
      throw SqlExceptions.syntaxFailure("An INTERVAL CAST requires an interval qualifier");
    }
    DateTimeFunctions.rejectFractionalQualifier(qualifier, cast);
    String fields = qualifier.getLeadingField();
    if (qualifier.getTrailingField() != null) {
      fields += " TO " + qualifier.getTrailingField();
    }
    IntervalQualifier target;
    try {
      target = IntervalQualifier.fromUnit(fields);
    } catch (IllegalArgumentException failure) {
      throw SqlExceptions.syntaxFailure("Invalid INTERVAL CAST qualifier: " + qualifier);
    }
    if (target == IntervalQualifier.MIXED) {
      throw SqlExceptions.syntaxFailure("Invalid INTERVAL CAST qualifier: " + qualifier);
    }
    int precision = target.trailing() == IntervalQualifier.SECOND.trailing()
        ? qualifier.getFractionalSecondsPrecision() == null ? 6 : qualifier.getFractionalSecondsPrecision()
        : 0;
    Integer leading = qualifier.getLeadingFieldPrecision();
    if (leading != null && leading <= 0) {
      throw SqlExceptions.syntaxFailure("INTERVAL leading precision must be positive: " + qualifier);
    }
    return new Converter(IntervalType.schema(target, precision), leading == null ? 2 : leading);
  }

  /**
   * Validates CAST source types independently of NULL values and returned rows.
   *
   * @param cast
   *          the CAST expression
   * @param sources
   *          scoped source schema resolver
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for an incompatible source type
   */
  public static void validate(CastExpression cast, Function<Expression, Schema> sources) {
    Schema target = schema(cast);
    if (target == null) {
      return;
    }
    Schema source = sources.apply(cast.getLeftExpression());
    int sourceType = JdbcTypeMapper.mapSchemaToJdbcType(source);
    if (IntervalType.matches(source)) {
      IntervalType.qualifier(target).requireCompatible(IntervalType.qualifier(source));
    } else if (source != null && sourceType != Types.NULL && sourceType != Types.OTHER
        && !JdbcTypeMapper.isCharacterType(sourceType)) {
      throw SqlExceptions.syntaxFailure("INTERVAL CAST requires character or compatible interval input");
    }
  }

  /**
   * Parses character input or converts a compatible interval to the target
   * fields.
   *
   * @param cast
   *          interval CAST declaration
   * @param value
   *          evaluated source, possibly null
   * @return interval value, or null for SQL NULL
   * @throws IllegalArgumentException
   *           carrying SQLState 22007 for invalid text, 22003 for overflow, or
   *           42000 for an incompatible source type
   */
  public static TemporalInterval convert(CastExpression cast, Object value) {
    Converter converter = compile(cast);
    if (converter == null) {
      throw SqlExceptions.syntaxFailure("An INTERVAL converter requires an INTERVAL target");
    }
    return converter.convert(value);
  }

  /** Immutable interval conversion rules, compiled once per CAST expression. */
  public static final class Converter {
    private final Schema declaration;
    private final IntervalQualifier fields;
    private final String unit;
    private final int precision;
    private final int leadingPrecision;

    /**
     * Retains a resolved target without rebuilding its schema for every row.
     *
     * @param declaration
     *          resolved interval schema
     * @param leadingPrecision
     *          maximum digits in the leading field
     */
    private Converter(Schema declaration, int leadingPrecision) {
      this.declaration = declaration;
      this.fields = IntervalType.qualifier(declaration);
      this.unit = fields.name().replace('_', ' ');
      this.precision = IntervalType.precision(declaration);
      this.leadingPrecision = leadingPrecision;
    }

    /**
     * Converts one row using the compiled interval declaration.
     *
     * @param value
     *          character or interval input, possibly null
     * @return the converted interval, or null for SQL NULL
     * @throws IllegalArgumentException
     *           carrying SQLState 22007 for invalid text, 22003 for overflow, or
     *           42000 for incompatible source types
     */
    public TemporalInterval convert(Object value) {
      if (value == null) {
        return null;
      }
      try {
        TemporalInterval result;
        if (value instanceof CharSequence text) {
          result = characterInterval(text.toString().trim());
        } else if (value instanceof TemporalInterval interval) {
          fields.requireCompatible(interval.qualifier());
          result = IntervalType.project(interval, declaration).dividedBy(1);
        } else {
          throw SqlExceptions.syntaxFailure("INTERVAL CAST requires character or compatible interval input");
        }
        checkLeadingPrecision(result, leadingPrecision);
        return result;
      } catch (ArithmeticException | DateTimeException failure) {
        String state = failure instanceof ArithmeticException ? "22003" : "22007";
        throw new IllegalArgumentException("Invalid INTERVAL CAST value",
            new SQLDataException("Invalid INTERVAL CAST value: " + failure.getMessage(), state, failure));
      } catch (IllegalArgumentException failure) {
        if (failure.getCause() instanceof SQLException) {
          throw failure;
        }
        throw new IllegalArgumentException("Invalid INTERVAL CAST value",
            new SQLDataException("Invalid INTERVAL CAST value: " + failure.getMessage(), "22007", failure));
      }
    }

    /**
     * Parses either a full interval literal or an unquoted interval string.
     *
     * @param input
     *          trimmed character input
     * @return an interval converted to the target fields and precision
     * @throws IllegalArgumentException
     *           if the source text or its interval family is invalid
     * @throws ArithmeticException
     *           if a source field exceeds the supported range
     */
    private TemporalInterval characterInterval(String input) {
      Matcher literal = INTERVAL_LITERAL.matcher(input);
      if (literal.matches()) {
        TemporalInterval parsed = parseLiteral(literal);
        if (fields.common(parsed.qualifier()) == IntervalQualifier.MIXED) {
          throw new IllegalArgumentException("Character interval literal has an incompatible interval family");
        }
        return IntervalType.project(parsed, declaration).dividedBy(1);
      }
      Pattern field = fields == IntervalQualifier.SECOND ? SECOND_FIELD : INTEGER_FIELD;
      if (input.indexOf('\'') >= 0 || fields.leading() == fields.trailing() && !field.matcher(input).matches()) {
        throw new IllegalArgumentException("Invalid character interval format");
      }
      return TemporalInterval.parse(input, unit, precision);
    }
  }

  /**
   * Interprets a standard interval literal without parsing arbitrary SQL
   * expressions.
   *
   * @param literal
   *          a matched literal with its sign, amount, and qualifier fields
   * @return the source interval value
   * @throws IllegalArgumentException
   *           if its format, qualifier, or precision is invalid
   */
  private static TemporalInterval parseLiteral(Matcher literal) {
    try {
      Pattern singleField = "SECOND".equalsIgnoreCase(literal.group(3)) ? SECOND_FIELD : INTEGER_FIELD;
      if (literal.group(6) == null && !singleField.matcher(literal.group(2)).matches()) {
        throw new IllegalArgumentException("Invalid character interval format");
      }
      Integer leading = integerGroup(literal, 4);
      Integer fractional = integerGroup(literal, literal.group(6) == null ? 5 : 7);
      if (literal.group(6) != null && literal.group(5) != null || leading != null && leading <= 0) {
        throw new IllegalArgumentException("Invalid interval literal precision");
      }
      var qualifier = new net.sf.jsqlparser.expression.IntervalQualifier(literal.group(3), leading, literal.group(6),
          fractional);
      IntervalExpression expression = new IntervalExpression();
      expression.setParameter("'" + literal.group(2) + "'");
      expression.setIntervalQualifier(qualifier);
      TemporalInterval result = DateTimeFunctions.toInterval(expression);
      checkLeadingPrecision(result, leading == null ? 2 : leading);
      return "-".equals(literal.group(1)) ? result.negate() : result;
    } catch (IllegalArgumentException failure) {
      if (failure.getCause() instanceof SQLException sql && "22003".equals(sql.getSQLState())) {
        throw failure;
      }
      throw new IllegalArgumentException("Invalid interval literal in character input: " + failure.getMessage());
    }
  }

  /**
   * Reads an optional precision field from a literal match.
   *
   * @param literal
   *          matched literal
   * @param group
   *          optional decimal precision group
   * @return its integer value, or null when absent
   * @throws NumberFormatException
   *           if the precision is outside the integer range
   */
  private static Integer integerGroup(Matcher literal, int group) {
    String value = literal.group(group);
    return value == null ? null : Integer.valueOf(value);
  }

  /**
   * Enforces a leading field's decimal digit width without compiling a regex.
   *
   * @param interval
   *          formatted interval value
   * @param precision
   *          maximum leading digits
   * @throws ArithmeticException
   *           if the leading field exceeds the declared precision
   */
  private static void checkLeadingPrecision(TemporalInterval interval, int precision) {
    String text = interval.toString();
    int start = text.charAt(0) == '-' || text.charAt(0) == '+' ? 1 : 0;
    int end = start;
    while (end < text.length() && text.charAt(end) >= '0' && text.charAt(end) <= '9') {
      end++;
    }
    if (end - start > precision) {
      throw new ArithmeticException("INTERVAL leading field exceeds its declared precision");
    }
  }
}
