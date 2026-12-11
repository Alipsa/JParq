package se.alipsa.jparq.engine;

import java.sql.SQLDataException;
import java.time.DateTimeException;
import java.util.function.Function;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.Expression;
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
    return IntervalType.schema(target, precision);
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
    if (IntervalType.matches(source)) {
      IntervalType.qualifier(target).requireCompatible(IntervalType.qualifier(source));
    } else if (source != null && JdbcTypeMapper.mapSchemaToJdbcType(source) != java.sql.Types.NULL
        && JdbcTypeMapper.mapSchemaToJdbcType(source) != java.sql.Types.OTHER
        && !JdbcTypeMapper.isCharacterType(JdbcTypeMapper.mapSchemaToJdbcType(source))) {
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
    Schema declaration = schema(cast);
    if (value == null) {
      return null;
    }
    IntervalQualifier fields = IntervalType.qualifier(declaration);
    TemporalInterval result;
    try {
      if (value instanceof CharSequence text) {
        String input = text.toString().trim();
        if (input.contains("'") || fields.leading() == fields.trailing()
            && !input.matches(fields == IntervalQualifier.SECOND ? "[+-]?[0-9]+(\\.[0-9]*)?" : "[+-]?[0-9]+")) {
          throw new IllegalArgumentException("Invalid character interval format");
        }
        result = TemporalInterval.parse(input, fields.name().replace('_', ' '), IntervalType.precision(declaration));
      } else if (value instanceof TemporalInterval interval) {
        fields.requireCompatible(interval.qualifier());
        result = IntervalType.project(interval, declaration).dividedBy(1);
      } else {
        throw SqlExceptions.syntaxFailure("INTERVAL CAST requires character or compatible interval input");
      }
      Integer leading = cast.getColDataType().getIntervalQualifier().getLeadingFieldPrecision();
      String text = result.toString().replaceFirst("^[+-]", "");
      String digits = text.split("[- :.]")[0];
      if (digits.length() > (leading == null ? 2 : leading)) {
        throw new ArithmeticException("INTERVAL leading field exceeds its declared precision");
      }
      return result;
    } catch (ArithmeticException | DateTimeException failure) {
      String state = failure instanceof ArithmeticException ? "22003" : "22007";
      throw new IllegalArgumentException("Invalid INTERVAL CAST value",
          new SQLDataException("Invalid INTERVAL CAST value: " + failure.getMessage(), state, failure));
    } catch (IllegalArgumentException failure) {
      if (failure.getCause() instanceof java.sql.SQLException) {
        throw failure;
      }
      throw new IllegalArgumentException("Invalid INTERVAL CAST value",
          new SQLDataException("Invalid INTERVAL CAST value: " + failure.getMessage(), "22007", failure));
    }
  }
}
