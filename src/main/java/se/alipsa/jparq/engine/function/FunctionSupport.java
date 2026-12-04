package se.alipsa.jparq.engine.function;

import static se.alipsa.jparq.engine.SqlExceptions.syntaxFailure;
import static se.alipsa.jparq.engine.function.NumericFunctions.toInteger;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import net.sf.jsqlparser.expression.ArrayConstructor;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.TimeKeyExpression;
import net.sf.jsqlparser.expression.TrimFunction;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.statement.select.AllColumns;
import net.sf.jsqlparser.statement.select.Select;
import org.apache.avro.generic.GenericRecord;
import se.alipsa.jparq.engine.CorrelatedBindings;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.engine.SqlText;
import se.alipsa.jparq.engine.SubqueryExecutor;
import se.alipsa.jparq.engine.TemporalOperands;
import se.alipsa.jparq.engine.TemporalOperands.Operand;
import se.alipsa.jparq.engine.window.WindowFunctions;

/**
 * Central dispatch for evaluating SQL {@link Function} expressions.
 */
public final class FunctionSupport {

  // JSON functions parse to their own node types and TRIM to TrimFunction, so
  // neither appears here: the schema resolver types those classes directly.
  private static final Set<String> CHARACTER_RESULT_FUNCTIONS = Set.of("UPPER", "UCASE", "LOWER", "LCASE", "CONCAT",
      "SUBSTRING", "LEFT", "RIGHT", "LTRIM", "RTRIM", "LPAD", "RPAD", "OVERLAY", "REPLACE", "INSERT", "REPEAT", "SPACE",
      "CHAR", "NORMALIZE", "SOUNDEX", "DATABASE", "USER", "SYSTEM_USER");

  private final SubqueryExecutor subqueryExecutor;
  private final List<String> correlationQualifiers;
  private final Set<String> correlationColumns;
  private final Map<String, Map<String, String>> correlationContext;
  private final CorrelatedValueResolver correlatedValueResolver;
  private final BiFunction<Expression, GenericRecord, Object> evaluator;
  private final BiFunction<Expression, GenericRecord, Operand> operandEvaluator;

  /**
   * Identifies functions whose value may change on each evaluation. Function
   * volatility is owned here alongside the central function dispatch.
   *
   * @param name
   *          SQL function name, matched without regard to case
   * @return true for volatile functions; false for other or unknown names
   */
  public static boolean isVolatile(String name) {
    return name != null && switch (name.toUpperCase(Locale.ROOT)) {
      case "RAND", "RANDOM" -> true;
      default -> false;
    };
  }

  /**
   * Identifies functions whose result is always a character string (or NULL), so
   * their result type is known without evaluating rows. Function result types are
   * owned here alongside the central function dispatch.
   *
   * @param name
   *          SQL function name, matched without regard to case
   * @return true for character-result functions; false for other or unknown names
   */
  public static boolean returnsCharacter(String name) {
    return name != null && CHARACTER_RESULT_FUNCTIONS.contains(name.toUpperCase(Locale.ROOT));
  }

  /**
   * Exposes the character-result function names so tests can verify every entry
   * is actually dispatched by {@link #evaluate(Function, GenericRecord)}.
   *
   * @return uppercase function names, unmodifiable
   */
  public static Set<String> characterResultFunctionNames() {
    return CHARACTER_RESULT_FUNCTIONS;
  }

  /**
   * Create a new function support instance.
   *
   * @param subqueryExecutor
   *          executor used for ARRAY subqueries (may be {@code null})
   * @param correlationQualifiers
   *          qualifiers available to correlated subqueries
   * @param correlationColumns
   *          columns available to correlated subqueries
   * @param correlationContext
   *          qualifier-aware correlation context
   * @param correlatedValueResolver
   *          resolver for correlated column lookups
   * @param evaluator
   *          evaluator used to resolve argument expressions
   */
  public FunctionSupport(SubqueryExecutor subqueryExecutor, List<String> correlationQualifiers,
      Set<String> correlationColumns, Map<String, Map<String, String>> correlationContext,
      CorrelatedValueResolver correlatedValueResolver, BiFunction<Expression, GenericRecord, Object> evaluator) {
    this(subqueryExecutor, correlationQualifiers, correlationColumns, correlationContext, correlatedValueResolver,
        evaluator, (expression, record) -> new Operand(evaluator.apply(expression, record), null));
  }

  /**
   * Creates function evaluation with source-aware temporal operands.
   *
   * @param subqueryExecutor
   *          nested query executor
   * @param correlationQualifiers
   *          visible outer qualifiers
   * @param correlationColumns
   *          visible outer columns
   * @param correlationContext
   *          qualifier-aware outer bindings
   * @param correlatedValueResolver
   *          correlated value resolver
   * @param evaluator
   *          ordinary argument evaluator
   * @param operandEvaluator
   *          evaluator retaining temporal declarations
   */
  public FunctionSupport(SubqueryExecutor subqueryExecutor, List<String> correlationQualifiers,
      Set<String> correlationColumns, Map<String, Map<String, String>> correlationContext,
      CorrelatedValueResolver correlatedValueResolver, BiFunction<Expression, GenericRecord, Object> evaluator,
      BiFunction<Expression, GenericRecord, Operand> operandEvaluator) {
    this.subqueryExecutor = subqueryExecutor;
    this.correlationQualifiers = correlationQualifiers == null ? List.of() : List.copyOf(correlationQualifiers);
    this.correlationColumns = correlationColumns == null ? Set.of() : Set.copyOf(correlationColumns);
    this.correlationContext = correlationContext == null ? Map.of() : Map.copyOf(correlationContext);
    this.correlatedValueResolver = correlatedValueResolver;
    this.evaluator = evaluator;
    this.operandEvaluator = operandEvaluator;
  }

  /**
   * Evaluate a {@link Function} expression.
   *
   * @param func
   *          the function to evaluate
   * @param record
   *          the current record
   * @return the computed value or {@code null}
   * @throws IllegalArgumentException
   *           if the function cannot be evaluated here or NULLIF has invalid
   *           arguments or modifiers; the cause carries SQLState 42000
   */
  public Object evaluate(Function func, GenericRecord record) {
    if (CorrelatedBindings.isReserved(func)) {
      return CorrelatedBindings.value(func);
    }
    String name = func.getName();
    if (name == null) {
      throw syntaxFailure("Unsupported function: " + SqlExceptions.describe(func));
    }
    String upper = name.toUpperCase(Locale.ROOT);
    FunctionArguments args = new FunctionArguments(func, record, evaluator);
    return switch (upper) {
      case "COALESCE" -> StringFunctions.coalesce(args);
      case "NULLIF" -> evaluateNullIf(func, record, args);
      case "IFNULL" -> SystemFunctions.ifNull(args.firstValue(),
          args.positionalValues().size() > 1 ? args.positionalValues().get(1) : null);
      case "DATABASE" -> SystemFunctions.database();
      case "USER" -> SystemFunctions.user();
      case "SYSTEM_USER" -> SystemFunctions.user();
      case "ASCII" -> StringFunctions.ascii(args.firstValue());
      case "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH" -> StringFunctions.charLength(args.firstValue());
      case "OCTET_LENGTH" -> StringFunctions.octetLength(args.firstValue());
      case "POSITION" -> evaluatePosition(args);
      case "LOCATE" -> evaluateLocate(args);
      case "SUBSTRING" -> evaluateSubstring(args);
      case "LEFT" -> evaluateLeftOrRight(args, true);
      case "RIGHT" -> evaluateLeftOrRight(args, false);
      case "CONCAT" -> StringFunctions.concat(args.positionalValues());
      case "UPPER", "UCASE" -> StringFunctions.upper(args.firstValue());
      case "LOWER", "LCASE" -> StringFunctions.lower(args.firstValue());
      case "LTRIM" -> evaluateTrimFunction(args, StringFunctions.TrimMode.LEADING);
      case "RTRIM" -> evaluateTrimFunction(args, StringFunctions.TrimMode.TRAILING);
      case "LPAD" -> evaluatePad(args, true);
      case "RPAD" -> evaluatePad(args, false);
      case "OVERLAY" -> evaluateOverlay(args);
      case "REPLACE" -> evaluateReplace(args);
      case "INSERT" -> evaluateInsert(args);
      case "REPEAT" -> evaluateRepeat(args);
      case "SPACE" -> StringFunctions.space(toInteger(args.firstValue()));
      case "CHAR" -> evaluateChar(args);
      case "UNICODE" -> StringFunctions.unicode(args.firstValue());
      case "NORMALIZE" -> evaluateNormalize(args);
      case "REGEXP_LIKE" -> evaluateRegexpLike(args);
      case "SOUNDEX" -> StringFunctions.soundex(args.firstValue());
      case "DIFFERENCE" -> evaluateDifference(args);
      case "JSON_VALUE" -> JsonFunctions.jsonValue(args.positionalValues());
      case "JSON_QUERY" -> JsonFunctions.jsonQuery(args.positionalValues());
      case "JSON_OBJECT" -> JsonFunctions.jsonObject(args.positionalValues());
      case "JSON_ARRAY" -> JsonFunctions.jsonArray(args.positionalValues());
      case "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP" ->
        evaluateTimeKeyword(upper);
      case "DAYOFWEEK" -> DateTimeFunctions.dayOfWeek(args.firstValue());
      case "DAYOFMONTH" -> DateTimeFunctions.dayOfMonth(args.firstValue());
      case "DAYOFYEAR" -> DateTimeFunctions.dayOfYear(args.firstValue());
      case "HOUR" -> DateTimeFunctions.hour(args.firstValue());
      case "MINUTE" -> DateTimeFunctions.minute(args.firstValue());
      case "SECOND" -> DateTimeFunctions.second(args.firstValue());
      case "MONTH" -> DateTimeFunctions.month(args.firstValue());
      case "YEAR" -> DateTimeFunctions.year(args.firstValue());
      case "QUARTER" -> DateTimeFunctions.quarter(args.firstValue());
      case "WEEK" -> DateTimeFunctions.week(args.firstValue());
      case "TIMESTAMPADD" -> DateTimeFunctions.timestampAdd(args.positionalValues());
      case "TIMESTAMPDIFF" -> DateTimeFunctions.timestampDiff(args.positionalValues());
      case "ARRAY" -> evaluateArrayFunction(func, record, args);
      // Register new volatile functions in isVolatile as well as dispatching them
      // here.
      case "ABS", "CEIL", "CEILING", "COT", "FLOOR", "ROUND", "SQRT", "TRUNC", "TRUNCATE", "MOD", "POWER", "POW", "EXP",
          "LOG", "LOG10", "PI", "RAND", "RANDOM", "SIGN", "SIN", "COS", "TAN", "ASIN", "ACOS", "ATAN", "ATAN2",
          "DEGREES", "RADIANS" ->
        NumericFunctions.evaluate(upper, args.positionalValues());
      default -> {
        if (WindowFunctions.WINDOW_ONLY_FUNCTION_NAMES.contains(upper)) {
          throw syntaxFailure("Window function " + name + " requires an OVER clause");
        }
        if (AggregateFunctions.isAggregateName(name)) {
          throw syntaxFailure("Aggregate function " + name + " requires an aggregate query context");
        }
        throw syntaxFailure("Unsupported function: " + name);
      }
    };
  }

  /**
   * Evaluate a {@link TrimFunction}.
   *
   * @param trim
   *          trim expression
   * @param record
   *          current record
   * @return trimmed value or {@code null}
   */
  public Object evaluate(TrimFunction trim, GenericRecord record) {
    TrimFunction.TrimSpecification specValue = trim.getTrimSpecification();
    StringFunctions.TrimMode mode;
    if (specValue == TrimFunction.TrimSpecification.LEADING) {
      mode = StringFunctions.TrimMode.LEADING;
    } else if (specValue == TrimFunction.TrimSpecification.TRAILING) {
      mode = StringFunctions.TrimMode.TRAILING;
    } else {
      mode = StringFunctions.TrimMode.BOTH;
    }
    String characters = null;
    String target;
    if (trim.isUsingFromKeyword()) {
      characters = toStringValue(trim.getExpression() == null ? null : evaluator.apply(trim.getExpression(), record));
      target = toStringValue(
          trim.getFromExpression() == null ? null : evaluator.apply(trim.getFromExpression(), record));
    } else {
      target = toStringValue(trim.getExpression() == null ? null : evaluator.apply(trim.getExpression(), record));
    }
    return StringFunctions.trim(target, characters, mode);
  }

  /**
   * Evaluate an {@link ArrayConstructor} expression.
   *
   * @param array
   *          ARRAY constructor
   * @param record
   *          current record
   * @return homogenized array values
   */
  public Object evaluate(ArrayConstructor array, GenericRecord record) {
    ExpressionList<? extends Expression> expressionItems = array.getExpressions();
    if (expressionItems == null || expressionItems.isEmpty()) {
      return List.of();
    }
    List<Object> values = new ArrayList<>(expressionItems.size());
    for (Expression element : expressionItems) {
      values.add(evaluator.apply(element, record));
    }
    return ArrayFunctions.homogenizeArrayValues(values);
  }

  /**
   * Returns NULL for equal arguments, or the first value for unequal or UNKNOWN
   * comparisons, using the same equality rules as SQL predicates.
   *
   * @param func
   *          the function call and its modifiers
   * @param record
   *          current input row
   * @param args
   *          arguments to evaluate
   * @return the first argument or NULL
   * @throws IllegalArgumentException
   *           if arguments or modifiers are invalid, with SQLState 42000
   */
  private Object evaluateNullIf(Function func, GenericRecord record, FunctionArguments args) {
    if (func.isDistinct() || func.isUnique() || func.isAllColumns()
        || args.positionalExpressions().stream().anyMatch(AllColumns.class::isInstance)) {
      throw syntaxFailure("NULLIF does not support DISTINCT, UNIQUE, or * modifiers");
    }
    if (args.positionalExpressions().size() != 2) {
      throw syntaxFailure("NULLIF requires exactly two arguments");
    }
    Operand first = operandEvaluator.apply(args.positionalExpressions().getFirst(), record);
    Operand second = operandEvaluator.apply(args.positionalExpressions().get(1), record);
    Integer comparison = TemporalOperands.compare(first, second);
    return comparison != null && comparison == 0 ? null : first.value();
  }

  private Object evaluateArrayFunction(Function func, GenericRecord record, FunctionArguments args) {
    List<Expression> parameterExpressions = args.positionalExpressions();
    if (parameterExpressions.isEmpty()) {
      return List.of();
    }
    Expression first = parameterExpressions.getFirst();
    if (first instanceof Select select) {
      return executeArraySubquery(select, record);
    }
    List<Object> values = new ArrayList<>(parameterExpressions.size());
    for (Expression element : parameterExpressions) {
      values.add(args.evaluate(element));
    }
    return ArrayFunctions.homogenizeArrayValues(values);
  }

  private List<Object> executeArraySubquery(Select subSelect, GenericRecord record) {
    if (subqueryExecutor == null) {
      throw new IllegalStateException("ARRAY subqueries require a subquery executor");
    }
    SubqueryExecutor.SubqueryResult result = subqueryExecutor.executeCorrelated(subSelect, correlationQualifiers,
        correlationColumns, correlationContext,
        (qualifier, column) -> correlatedValueResolver.resolve(qualifier, column, record));
    return ArrayFunctions.fromSubquery(result, subSelect);
  }

  private Object evaluatePosition(FunctionArguments args) {
    FunctionArguments.NamedArgs named = args.named();
    Object substring;
    Object source;
    if (named != null) {
      substring = named.values().isEmpty() ? null : named.values().getFirst();
      source = named.values().size() > 1 ? named.values().get(1) : null;
    } else {
      List<Object> positional = args.positionalValues();
      if (positional.size() < 2) {
        return null;
      }
      substring = positional.get(0);
      source = positional.get(1);
    }
    return StringFunctions.position(substring, source);
  }

  private Object evaluateLocate(FunctionArguments args) {
    List<Object> positional = args.positionalValues();
    if (positional.size() < 2) {
      return null;
    }
    Object substring = positional.get(0);
    Object source = positional.get(1);
    Number start = positional.size() > 2 ? toInteger(positional.get(2)) : null;
    return StringFunctions.locate(substring, source, start);
  }

  private Object evaluateSubstring(FunctionArguments args) {
    FunctionArguments.NamedArgs named = args.named();
    String input;
    Integer start = null;
    Integer length = null;
    if (named != null) {
      input = toStringValue(named.values().isEmpty() ? null : named.values().getFirst());
      List<String> names = named.names();
      List<Object> values = named.values();
      for (int i = 1; i < names.size(); i++) {
        String label = names.get(i);
        Object value = values.get(i);
        if ("FROM".equalsIgnoreCase(label)) {
          start = toInteger(value);
        } else if ("FOR".equalsIgnoreCase(label)) {
          length = toInteger(value);
        }
      }
    } else {
      List<Object> positional = args.positionalValues();
      if (positional.isEmpty()) {
        return null;
      }
      input = toStringValue(positional.get(0));
      if (positional.size() > 1) {
        start = toInteger(positional.get(1));
      }
      if (positional.size() > 2) {
        length = toInteger(positional.get(2));
      }
    }
    if (input == null || start == null) {
      return null;
    }
    return StringFunctions.substring(input, start, length);
  }

  private Object evaluateLeftOrRight(FunctionArguments args, boolean left) {
    List<Object> positional = args.positionalValues();
    if (positional.size() < 2) {
      return null;
    }
    String input = toStringValue(positional.get(0));
    Integer count = toInteger(positional.get(1));
    if (input == null || count == null) {
      return null;
    }
    return left ? StringFunctions.left(input, count) : StringFunctions.right(input, count);
  }

  private Object evaluateTrimFunction(FunctionArguments args, StringFunctions.TrimMode mode) {
    List<Object> positional = args.positionalValues();
    if (positional.isEmpty()) {
      return null;
    }
    String input = toStringValue(positional.get(0));
    String chars = positional.size() > 1 ? toStringValue(positional.get(1)) : null;
    return StringFunctions.trim(input, chars, mode);
  }

  private Object evaluatePad(FunctionArguments args, boolean left) {
    List<Object> positional = args.positionalValues();
    if (positional.size() < 2) {
      return null;
    }
    String input = toStringValue(positional.get(0));
    Integer length = toInteger(positional.get(1));
    String fill = positional.size() > 2 ? toStringValue(positional.get(2)) : null;
    if (input == null || length == null) {
      return null;
    }
    return left ? StringFunctions.lpad(input, length, fill) : StringFunctions.rpad(input, length, fill);
  }

  private Object evaluateOverlay(FunctionArguments args) {
    FunctionArguments.NamedArgs named = args.named();
    String input;
    String replacement = null;
    Integer start = null;
    Integer length = null;
    if (named != null) {
      input = toStringValue(named.values().isEmpty() ? null : named.values().getFirst());
      List<String> names = named.names();
      List<Object> values = named.values();
      for (int i = 1; i < names.size(); i++) {
        String label = names.get(i);
        Object value = values.get(i);
        if ("PLACING".equalsIgnoreCase(label)) {
          replacement = toStringValue(value);
        } else if ("FROM".equalsIgnoreCase(label)) {
          start = toInteger(value);
        } else if ("FOR".equalsIgnoreCase(label)) {
          length = toInteger(value);
        }
      }
    } else {
      List<Object> positional = args.positionalValues();
      if (positional.size() < 3) {
        return null;
      }
      input = toStringValue(positional.get(0));
      replacement = toStringValue(positional.get(1));
      start = toInteger(positional.get(2));
      if (positional.size() > 3) {
        length = toInteger(positional.get(3));
      }
    }
    if (input == null || replacement == null || start == null) {
      return null;
    }
    return StringFunctions.overlay(input, replacement, start, length);
  }

  private Object evaluateReplace(FunctionArguments args) {
    List<Object> positional = args.positionalValues();
    if (positional.size() < 3) {
      return null;
    }
    String input = toStringValue(positional.get(0));
    String search = toStringValue(positional.get(1));
    String replacement = toStringValue(positional.get(2));
    if (input == null || search == null || replacement == null) {
      return null;
    }
    return StringFunctions.replace(input, search, replacement);
  }

  private Object evaluateInsert(FunctionArguments args) {
    List<Object> positional = args.positionalValues();
    if (positional.size() < 4) {
      return null;
    }
    String input = toStringValue(positional.get(0));
    Integer start = toInteger(positional.get(1));
    Integer length = toInteger(positional.get(2));
    String replacement = toStringValue(positional.get(3));
    return StringFunctions.insert(input, start, length, replacement);
  }

  private Object evaluateRepeat(FunctionArguments args) {
    List<Object> positional = args.positionalValues();
    if (positional.size() < 2) {
      return null;
    }
    String input = toStringValue(positional.get(0));
    Integer count = toInteger(positional.get(1));
    return StringFunctions.repeat(input, count);
  }

  private Object evaluateChar(FunctionArguments args) {
    List<Object> positional = args.positionalValues();
    if (positional.isEmpty()) {
      return null;
    }
    List<Object> codes = new ArrayList<>(positional.size());
    for (Object arg : positional) {
      Integer value = toInteger(arg);
      if (value != null) {
        codes.add(value);
      }
    }
    return StringFunctions.charFromCodes(codes);
  }

  private Object evaluateNormalize(FunctionArguments args) {
    List<Object> positional = args.positionalValues();
    if (positional.isEmpty()) {
      return null;
    }
    Object value = positional.get(0);
    Object form = positional.size() > 1 ? positional.get(1) : null;
    return StringFunctions.normalize(value, form);
  }

  private Object evaluateRegexpLike(FunctionArguments args) {
    List<Object> positional = args.positionalValues();
    if (positional.size() < 2) {
      return null;
    }
    String input = toStringValue(positional.get(0));
    String pattern = toStringValue(positional.get(1));
    String options = positional.size() > 2 ? SqlText.valueOf(positional.get(2)) : null;
    return StringFunctions.regexpLike(input, pattern, options);
  }

  private Object evaluateDifference(FunctionArguments args) {
    List<Object> positional = args.positionalValues();
    if (positional.size() < 2) {
      return null;
    }
    return StringFunctions.difference(positional.get(0), positional.get(1));
  }

  private String toStringValue(Object value) {
    return value == null ? null : SqlText.valueOf(value);
  }

  private Object evaluateTimeKeyword(String keyword) {
    TimeKeyExpression tk = new TimeKeyExpression();
    tk.setStringValue(keyword);
    return DateTimeFunctions.evaluateTimeKey(tk);
  }

  /** Resolve a correlated column value. */
  @FunctionalInterface
  public interface CorrelatedValueResolver {

    /**
     * Resolve a correlated column value for the supplied qualifier and column name.
     *
     * @param qualifier
     *          table qualifier or alias
     * @param column
     *          column name to resolve
     * @param record
     *          current record providing the values
     * @return resolved value (possibly null), or an operand retaining its source
     *         declaration
     */
    Object resolve(String qualifier, String column, GenericRecord record);
  }
}
