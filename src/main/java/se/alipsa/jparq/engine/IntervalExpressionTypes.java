package se.alipsa.jparq.engine;

import java.sql.JDBCType;
import java.sql.Types;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.CaseExpression;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.DateTimeLiteralExpression;
import net.sf.jsqlparser.expression.DateValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.IntervalExpression;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.TimeKeyExpression;
import net.sf.jsqlparser.expression.TimeValue;
import net.sf.jsqlparser.expression.TimestampValue;
import net.sf.jsqlparser.expression.operators.arithmetic.Addition;
import net.sf.jsqlparser.expression.operators.arithmetic.Division;
import net.sf.jsqlparser.expression.operators.arithmetic.Multiplication;
import net.sf.jsqlparser.expression.operators.arithmetic.Subtraction;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SetOperationList;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.engine.function.StructArrayTypes;
import se.alipsa.jparq.helper.IntervalQualifier;
import se.alipsa.jparq.helper.IntervalType;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalInterval;
import se.alipsa.jparq.helper.TemporalValueType;

/**
 * Resolves interval declarations without evaluating rows or losing empty-result
 * metadata.
 */
public final class IntervalExpressionTypes {

  /** Prevents utility class instantiation. */
  private IntervalExpressionTypes() {
  }

  /** Matches an explicit precision declaration such as {@code TIME(6)}. */
  private static final Pattern DECLARED_PRECISION = Pattern.compile("\\(\\s*(\\d+)\\s*\\)");

  /** Matches a literal's fractional-second digits. */
  private static final Pattern LITERAL_FRACTION = Pattern.compile("\\.(\\d+)");

  /**
   * Fractional-second precision marker for a conditional declaration whose digit
   * count stays unknown because its branches failed to combine into a datetime
   * type. Callers keep their own storage or shortest form instead of grafting a
   * guessed digit count.
   */
  private static final int UNKNOWN_PRECISION = -1;

  /**
   * Recognizes interval literals, arithmetic, and typed input columns.
   *
   * @param expression
   *          expression to inspect
   * @param columns
   *          resolver for input column schemas
   * @return whether the expression has interval type
   */
  public static boolean isInterval(Expression expression, Function<Column, Schema> columns) {
    return isInterval(expression, columns, select -> null);
  }

  /**
   * Resolves interval types with an independent schema scope for scalar
   * subqueries.
   *
   * @param expression
   *          projected expression
   * @param columns
   *          input column schema resolver
   * @param subqueries
   *          resolver for a scalar subquery's declared output schema
   * @return whether the result has interval type, independently of returned rows
   */
  public static boolean isInterval(Expression expression, Function<Column, Schema> columns,
      Function<Select, Schema> subqueries) {
    return resolve(expression, Resolution.of(columns, subqueries)) != null;
  }

  /**
   * One top-level resolution scope: the column and scalar declaration resolvers
   * plus the per-expression memos that keep nested CASE/COALESCE resolution
   * linear in nesting depth (#736) and cut the repeated re-resolution that made
   * nested datetime-interval chains grow super-linearly (#738). Every branch of a
   * nested conditional re-enters {@code compositeTemporal} and
   * {@code resolveTemporal} through {@code temporalType},
   * {@code combinedTemporalPrecision}, {@code nativeTemporalDeclaration} and the
   * tie check, and every level of an arithmetic chain re-enters {@code resolve},
   * {@code temporalType} and {@code temporalPrecision} through the datetime
   * typing and precision paths, so without the memos each level re-resolves every
   * level below it. A memo covers one scope: an arithmetic chain still re-enters
   * resolution through public entries that open fresh scopes, so its total cost
   * stays super-linear until #738 threads one scope through those entries.
   * Entries are keyed by expression identity - a parse tree gives every
   * expression object exactly one position - and an absent key rather than a null
   * value marks "not resolved yet", so a null result caches as a resolved null.
   *
   * @param columns
   *          input column declarations
   * @param subqueries
   *          independently scoped scalar declarations
   * @param composites
   *          memoized {@code compositeTemporal} results
   * @param resolutions
   *          memoized {@code resolveTemporal} results
   * @param intervals
   *          memoized {@code resolve} results
   * @param types
   *          memoized {@code temporalType} results
   * @param precisions
   *          memoized {@code temporalPrecision} results
   */
  private record Resolution(Function<Column, Schema> columns, Function<Select, Schema> subqueries,
      Map<Expression, Schema> composites, Map<Expression, Schema> resolutions, Map<Expression, Schema> intervals,
      Map<Expression, Integer> types, Map<Expression, Integer> precisions) {

    /**
     * Opens a fresh resolution scope with empty memos.
     *
     * @param columns
     *          input column declarations
     * @param subqueries
     *          independently scoped scalar declarations
     * @return the new scope
     */
    static Resolution of(Function<Column, Schema> columns, Function<Select, Schema> subqueries) {
      return new Resolution(columns, subqueries, new IdentityHashMap<>(), new IdentityHashMap<>(),
          new IdentityHashMap<>(), new IdentityHashMap<>(), new IdentityHashMap<>());
    }
  }

  /**
   * Resolves a common interval field range and precision without evaluating rows.
   * SUM, AVG, and AVERAGE retain their argument's field range and precision.
   *
   * @param expression
   *          expression to inspect
   * @param columns
   *          input column declarations
   * @param subqueries
   *          independently scoped scalar declarations
   * @return interval schema, or null for noninterval or unknown expressions
   */
  public static Schema resolve(Expression expression, Function<Column, Schema> columns,
      Function<Select, Schema> subqueries) {
    return resolve(expression, Resolution.of(columns, subqueries));
  }

  /**
   * Resolves an interval declaration within one open scope, memoizing per
   * expression so the scope resolves each level of a nested datetime-interval
   * chain once; the memo cuts the repeated re-resolution, but the chain total
   * stays super-linear because public entries open fresh scopes (#738).
   *
   * @param expression
   *          expression to inspect
   * @param resolution
   *          the open resolution scope
   * @return interval schema, or null for noninterval or unknown expressions
   */
  private static Schema resolve(Expression expression, Resolution resolution) {
    if (resolution.intervals().containsKey(expression)) {
      return resolution.intervals().get(expression);
    }
    Schema schema = resolveIntervalDeclaration(expression, resolution);
    resolution.intervals().put(expression, schema);
    return schema;
  }

  /**
   * Resolves an interval declaration without memoizing; the scope memo wraps this
   * method and exceptions propagate uncached.
   *
   * @param expression
   *          expression to inspect
   * @param resolution
   *          the open resolution scope
   * @return interval schema, or null for noninterval or unknown expressions
   */
  private static Schema resolveIntervalDeclaration(Expression expression, Resolution resolution) {
    Expression value = ExpressionEvaluator.unwrapParenthesis(expression);
    if (value instanceof CaseExpression choice) {
      return commonBranches(ExpressionBranches.caseResults(choice), resolution);
    }
    if (value instanceof AnalyticExpression analytic && analytic.getName() != null) {
      return switch (analytic.getName().toUpperCase(Locale.ROOT)) {
        case "MIN", "MAX", "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE" ->
          resolve(analytic.getExpression(), resolution);
        default -> null;
      };
    }
    if (value instanceof Select select) {
      Schema declared = resolution.subqueries().apply(select);
      if (declared != null) {
        return IntervalType.matches(declared) ? JdbcTypeMapper.nonNullSchema(declared) : null;
      }
      Select inner = select;
      while (inner instanceof ParenthesedSelect parentheses) {
        inner = parentheses.getSelect();
      }
      if (inner instanceof SetOperationList set) {
        Schema common = null;
        for (Select branch : set.getSelects()) {
          common = IntervalType.common(common, resolve(branch, resolution));
        }
        return common;
      }
      if (inner instanceof PlainSelect plain && plain.getSelectItems().size() == 1) {
        // A projected subselect with its own FROM resolves its items outside
        // the outer columns, so it opens its own scope; without a FROM the
        // scope's resolvers stay valid and its memo can be shared.
        Resolution scoped = plain.getFromItem() == null
            ? resolution
            : Resolution.of(column -> null, resolution.subqueries());
        return resolve(plain.getSelectItems().getFirst().getExpression(), scoped);
      }
      return null;
    }
    if (value instanceof net.sf.jsqlparser.expression.Function function && function.getName() != null
        && function.getParameters() != null && !function.getParameters().isEmpty()) {
      String name = function.getName().toUpperCase(Locale.ROOT);
      List<? extends Expression> branches = ExpressionBranches.resultBranches(function);
      if (branches != null) {
        return commonBranches(branches, resolution);
      }
      if (List.of("MIN", "MAX").contains(name)) {
        return resolve(function.getParameters().getFirst(), resolution);
      }
      if (List.of("SUM", "AVG", "AVERAGE").contains(name)) {
        return resolve(function.getParameters().getFirst(), resolution);
      }
    }
    if (value instanceof IntervalExpression literal) {
      if (literal.getExpression() != null) {
        return expressionOperandSchema(literal);
      }
      TemporalInterval interval = DateTimeFunctions.toInterval(literal);
      return IntervalType.schema(interval.qualifier(), interval.fractionalPrecision());
    }
    if (value instanceof CastExpression cast) {
      return IntervalCasts.schema(cast);
    }
    if (value instanceof BinaryExpression binary && (value instanceof Multiplication || value instanceof Division)) {
      Schema first = resolve(binary.getLeftExpression(), resolution);
      Schema second = resolve(binary.getRightExpression(), resolution);
      return first != null ? first : value instanceof Multiplication ? second : null;
    }
    if (value instanceof Column column) {
      Schema schema = resolution.columns().apply(column);
      return IntervalType.matches(schema) ? JdbcTypeMapper.nonNullSchema(schema) : null;
    }
    if (value instanceof net.sf.jsqlparser.expression.Function function && CorrelatedBindings.matches(function)) {
      Schema schema = CorrelatedBindings.schema(function);
      return IntervalType.matches(schema) ? JdbcTypeMapper.nonNullSchema(schema) : null;
    }
    if (value instanceof SignedExpression signed) {
      return resolve(signed.getExpression(), resolution);
    }
    if (value instanceof Subtraction subtraction) {
      int left = temporalType(subtraction.getLeftExpression(), resolution);
      int right = temporalType(subtraction.getRightExpression(), resolution);
      if (left != Types.OTHER && right != Types.OTHER) {
        if (left == Types.DATE && right == Types.DATE) {
          return null;
        }
        IntervalQualifier qualifier = left == Types.TIME && right == Types.TIME
            ? IntervalQualifier.HOUR_TO_SECOND
            : IntervalQualifier.DAY_TO_SECOND;
        return IntervalType.schema(qualifier, Math.max(temporalPrecision(subtraction.getLeftExpression(), resolution),
            temporalPrecision(subtraction.getRightExpression(), resolution)));
      }
      return arithmetic(subtraction.getLeftExpression(), subtraction.getRightExpression(), resolution);
    }
    if (value instanceof Addition addition) {
      return arithmetic(addition.getLeftExpression(), addition.getRightExpression(), resolution);
    }
    return null;
  }

  /**
   * Rejects incompatible interval arithmetic declarations before row evaluation.
   *
   * @param binary
   *          arithmetic or other binary expression
   * @param sources
   *          scoped operand schema resolver
   * @param datetimes
   *          scoped datetime operand resolver that stays unknown when any
   *          conditional branch's datetime type is unresolved
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for incompatible operand declarations
   */
  public static void validateArithmetic(BinaryExpression binary, Function<Expression, Schema> sources,
      Function<Expression, Schema> datetimes) {
    Operation operation = NumericExpressionTypes.operation(binary);
    if (operation == null) {
      return;
    }
    Schema left = sources.apply(binary.getLeftExpression());
    Schema right = sources.apply(binary.getRightExpression());
    boolean first = IntervalType.matches(left);
    boolean second = IntervalType.matches(right);
    if (!first && !second) {
      return;
    }
    if (operation == Operation.ADD || operation == Operation.SUB) {
      if (first && second) {
        IntervalType.qualifier(left).requireCompatible(IntervalType.qualifier(right));
      } else if (first) {
        requireDatetimeFields(datetimes.apply(binary.getRightExpression()), IntervalType.qualifier(left));
      } else if (second) {
        requireDatetimeFields(datetimes.apply(binary.getLeftExpression()), IntervalType.qualifier(right));
      }
      return;
    }
    Schema numeric = first ? right : left;
    if (operation == Operation.MOD || first && second || operation == Operation.DIV && second || numeric != null
        && numeric.getType() != Schema.Type.NULL && NumericExpressionTypes.numeric(numeric) == null) {
      throw SqlExceptions
          .syntaxFailure("INTERVAL arithmetic requires interval * numeric, numeric * interval, or interval / numeric");
    }
  }

  /**
   * Validates that a datetime/interval arithmetic result keeps the datetime
   * operand's fields by requiring every interval field to exist in the datetime
   * operand (ISO/IEC 9075-2:2011 §6.31 SR 5a–b). Unknown, NULL-only, and
   * non-datetime declarations defer to their own validation paths.
   *
   * @param datetime
   *          declared datetime operand schema, possibly null
   * @param qualifier
   *          declared interval field range
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the interval uses fields absent from
   *           the datetime operand
   */
  public static void requireDatetimeFields(Schema datetime, IntervalQualifier qualifier) {
    Schema base = JdbcTypeMapper.nonNullSchema(datetime);
    if (base == null || base.getType() == Schema.Type.NULL || IntervalType.matches(base)) {
      return;
    }
    requireDatetimeFields(JdbcTypeMapper.mapSchemaToJdbcType(base), qualifier);
  }

  /**
   * Validates datetime/interval field containment for a resolved JDBC datetime
   * type (ISO/IEC 9075-2:2011 §6.31 SR 5a).
   *
   * @param datetimeType
   *          JDBC datetime type
   * @param qualifier
   *          declared interval field range
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the interval uses fields absent from
   *           the datetime type
   */
  public static void requireDatetimeFields(int datetimeType, IntervalQualifier qualifier) {
    boolean incompatible = switch (datetimeType) {
      case Types.DATE -> qualifier.includesTimeFields();
      case Types.TIME, Types.TIME_WITH_TIMEZONE -> qualifier.leading() < IntervalQualifier.HOUR.leading();
      default -> false;
    };
    if (incompatible) {
      throw SqlExceptions.syntaxFailure(
          "INTERVAL " + qualifier + " contains fields not present in " + JDBCType.valueOf(datetimeType).getName());
    }
  }

  /**
   * Resolves an interval value expression whose operand is evaluated at
   * execution: the declaration is the declared unit, whose value is unknown
   * before rows are read. Compound units cannot be filled by a single numeric
   * operand.
   *
   * @param literal
   *          the interval expression with an expression operand
   * @return the declared unit's interval schema
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the expression does not carry exactly
   *           one operand, or SQLState 0A000 when the declared unit is
   *           unsupported or compound
   */
  private static Schema expressionOperandSchema(IntervalExpression literal) {
    DateTimeFunctions.IntervalOperand operand = DateTimeFunctions.intervalOperand(literal);
    Integer precision = operand.declaredPrecision();
    Schema result = IntervalType.schema(operand.qualifier(), precision == null ? 0 : precision);
    return precision == null ? IntervalType.implicitPrecision(result) : result;
  }

  /**
   * Rejects interval value expression operands whose declared type is known to be
   * non-numeric, independently of the rows that would evaluate them. Unknown
   * declarations — including NULL-only declarations, which are compatible with
   * any type — defer to the runtime numeric check.
   *
   * @param operand
   *          the operand expression, possibly null in literal positions
   * @param declared
   *          the operand's declared schema, or null when unknown
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the declared type is known to be
   *           non-numeric
   */
  public static void rejectNonNumericOperand(Expression operand, Schema declared) {
    if (declared == null || isNullOnly(declared) || NumericExpressionTypes.numeric(declared) != null) {
      return;
    }
    throw SqlExceptions
        .syntaxFailure("INTERVAL value expression requires a numeric operand: " + SqlExceptions.describe(operand));
  }

  /**
   * Identifies declarations that carry no value information at all.
   *
   * @param schema
   *          declared schema, not null
   * @return whether every possible value of the declaration is NULL
   */
  private static boolean isNullOnly(Schema schema) {
    if (schema.getType() == Schema.Type.NULL) {
      return true;
    }
    return schema.getType() == Schema.Type.UNION
        && schema.getTypes().stream().allMatch(s -> s.getType() == Schema.Type.NULL);
  }

  /**
   * Resolves CASE and COALESCE results without evaluating branches.
   *
   * @param branches
   *          possible result expressions
   * @param resolution
   *          the open resolution scope
   * @return the common declaration, or null if a typed branch is noninterval
   */
  private static Schema commonBranches(List<? extends Expression> branches, Resolution resolution) {
    Schema common = null;
    for (Expression branch : branches) {
      if (ExpressionEvaluator.unwrapParenthesis(branch) instanceof NullValue) {
        continue;
      }
      Schema declaration = resolve(branch, resolution);
      if (declaration == null) {
        return null;
      }
      common = IntervalType.common(common, declaration);
    }
    return common;
  }

  /**
   * Combines both interval operands of an arithmetic expression.
   *
   * @param left
   *          first operand
   * @param right
   *          second operand
   * @param resolution
   *          the open resolution scope
   * @return common interval declaration, or null when either operand is not an
   *         interval
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for incompatible interval families
   */
  private static Schema arithmetic(Expression left, Expression right, Resolution resolution) {
    Schema first = resolve(left, resolution);
    Schema second = resolve(right, resolution);
    if (first != null && second != null) {
      IntervalType.qualifier(first).requireCompatible(IntervalType.qualifier(second));
      return IntervalType.common(first, second);
    }
    return null;
  }

  /**
   * Resolves a datetime declaration, including its fractional precision.
   *
   * @param expression
   *          expression to inspect
   * @param columns
   *          input column declarations
   * @param subqueries
   *          independently scoped scalar declarations
   * @return datetime schema, or null for an unknown or nondatetime expression
   */
  public static Schema resolveTemporal(Expression expression, Function<Column, Schema> columns,
      Function<Select, Schema> subqueries) {
    return resolveTemporal(expression, Resolution.of(columns, subqueries));
  }

  /**
   * Resolves within one open scope, memoizing the declaration per expression so a
   * nested conditional's branches resolve once (#736).
   *
   * @param expression
   *          expression to inspect
   * @param resolution
   *          the open resolution scope
   * @return datetime schema, or null for an unknown or nondatetime expression
   */
  private static Schema resolveTemporal(Expression expression, Resolution resolution) {
    if (resolution.resolutions().containsKey(expression)) {
      return resolution.resolutions().get(expression);
    }
    Schema schema = resolveTemporalDeclaration(expression, resolution);
    resolution.resolutions().put(expression, schema);
    return schema;
  }

  /**
   * Resolves a datetime declaration, including its fractional precision.
   *
   * @param expression
   *          expression to inspect
   * @param resolution
   *          the open resolution scope
   * @return datetime schema, or null for an unknown or nondatetime expression
   */
  private static Schema resolveTemporalDeclaration(Expression expression, Resolution resolution) {
    Expression value = ExpressionEvaluator.unwrapParenthesis(expression);
    if (value instanceof net.sf.jsqlparser.expression.Function function && CorrelatedBindings.matches(function)) {
      Schema bound = JdbcTypeMapper.nonNullSchema(CorrelatedBindings.schema(function));
      return TemporalOperands.temporalElements(bound) ? bound : null;
    }
    int type = temporalType(expression, resolution);
    if (type == Types.TIME && value instanceof Column column) {
      return JdbcTypeMapper.nonNullSchema(resolution.columns().apply(column));
    }
    if ((value instanceof Addition || value instanceof Subtraction) && hasUnresolvedConditional(value, resolution)) {
      return null;
    }
    Schema declared = type == Types.TIMESTAMP || value instanceof Addition || value instanceof Subtraction
        ? ArrayExpressionSchemas.resolve(value, resolution.columns(), resolution.subqueries())
        : null;
    int declaredType = declared == null ? Types.OTHER : JdbcTypeMapper.mapSchemaToJdbcType(declared);
    if (declaredType == Types.DATE || declaredType == Types.TIME || declaredType == Types.TIMESTAMP
        || declaredType == Types.TIME_WITH_TIMEZONE || declaredType == Types.TIMESTAMP_WITH_TIMEZONE) {
      Schema schema = copyWithProps(declared);
      if (schema.getProp("jparq.temporal.precision") == null && !isNativePrecision(schema)
          && (declaredType == Types.TIME || declaredType == Types.TIMESTAMP)) {
        int precision = temporalPrecision(expression, resolution);
        if (precision != UNKNOWN_PRECISION) {
          // An unknown digit count leaves the declaration's own storage or
          // shortest form in place instead of a guessed width.
          schema.addProp("jparq.temporal.precision", Integer.toString(precision));
        }
      }
      return schema;
    }
    if (type == Types.OTHER) {
      return null;
    }
    int precision = combinedTemporalPrecision(expression, resolution);
    Schema schema = type == Types.DATE
        ? LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT))
        : type == Types.TIME
            ? LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG))
            : precision > 6
                ? TemporalValueType.UTC_TIMESTAMP.schema()
                : LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
    if (nativeTemporalDeclaration(value, resolution)) {
      // A declaration synthesized from a native wall-clock keyword keeps the
      // native-precision marker: its digits depend on the execution instant
      // (#537), so the shortest valid form wins until then. The
      // LOCALTIME-as-TIME(0) rule applies only where branches combine
      // (combinedTemporalPrecision).
      schema.addProp("jparq.temporal.nativePrecision", "true");
    } else {
      schema.addProp("jparq.temporal.precision", Integer.toString(precision));
    }
    return schema;
  }

  /**
   * Checks whether arithmetic depends on a CASE or COALESCE-family operand whose
   * datetime type is not yet known for every branch. Until then a known literal
   * branch alone must not be mistaken for the whole expression's type.
   *
   * @param expression
   *          expression to inspect
   * @param resolution
   *          the open resolution scope
   * @return whether an unresolved conditional branch is present
   */
  private static boolean hasUnresolvedConditional(Expression expression, Resolution resolution) {
    Expression value = ExpressionEvaluator.unwrapParenthesis(expression);
    if (value instanceof BinaryExpression binary && (value instanceof Addition || value instanceof Subtraction)) {
      return hasUnresolvedConditional(binary.getLeftExpression(), resolution)
          || hasUnresolvedConditional(binary.getRightExpression(), resolution);
    }
    List<? extends Expression> branches = null;
    if (value instanceof CaseExpression choice) {
      branches = ExpressionBranches.caseResults(choice);
    } else if (value instanceof net.sf.jsqlparser.expression.Function function) {
      branches = ExpressionBranches.resultBranches(function);
    }
    return branches != null && branches.stream().anyMatch(branch -> {
      Schema branchSchema = resolveTemporal(branch, resolution);
      return branchSchema == null || JdbcTypeMapper.mapSchemaToJdbcType(branchSchema) == Types.NULL;
    });
  }

  /**
   * Combines compatible datetime declarations, keeping the larger precision. A
   * native-precision side such as LOCALTIME contributes no digits of its own: it
   * is TIME(0) per ISO/IEC 9075-2 6.32 SR 2 b and 6.1 SR 34, while JParq's
   * wall-clock value keeps microseconds (#537). When the other side declares a
   * precision, that precision wins and the shortest-form marker is dropped from
   * the combined declaration; when neither side declares one - two native
   * branches included, whose merged physical digits must not become a padded
   * declaration (#732 review) - the marker keeps the shortest valid text form. A
   * side fixing no digit count - a lossless temporal descriptor with neither an
   * explicit declaration nor a datetime logical type - makes the combined digit
   * count unknown: the descriptor side becomes the combined declaration so each
   * value prints its own digits instead of the merged physical unit cutting them
   * to zero or padding them (#732 review), the same lossless-declaration rule as
   * {@link #commonOffsetTime}. That digit-count-unknown rule is scoped to the
   * TIME family; other families such as TIMESTAMP keep the declared-property
   * maximum only, so a merge of undeclared stored timestamp columns gains no
   * precision property (#732 review).
   *
   * @param first
   *          first declaration, possibly null
   * @param second
   *          second declaration, possibly null
   * @return common datetime schema, or null for incompatible types
   */
  public static Schema commonTemporal(Schema first, Schema second) {
    if (first == null || second == null) {
      return first == null ? second : first;
    }
    int firstType = JdbcTypeMapper.mapSchemaToJdbcType(first);
    if (firstType != JdbcTypeMapper.mapSchemaToJdbcType(second)) {
      return null;
    }
    Schema combined = StructArrayTypes.common(first, second);
    boolean nativeFirst = isNativePrecision(first);
    boolean nativeSecond = isNativePrecision(second);
    Schema candidate = nativeFirst != nativeSecond ? (nativeFirst ? second : first) : null;
    Schema knownSide = candidate != null
        && (candidate.getProp("jparq.temporal.precision") != null || logicalPrecision(candidate.getLogicalType()) > 0)
            ? candidate
            : null;
    Schema common = Schema.create(combined.getType());
    combined.getObjectProps().forEach((name, value) -> {
      if (!"jparq.temporal.precision".equals(name)
          && !(knownSide != null && "jparq.temporal.nativePrecision".equals(name))) {
        common.addProp(name, value);
      }
    });
    if (combined.getLogicalType() != null) {
      combined.getLogicalType().addToSchema(common);
    }
    if (knownSide != null) {
      common.addProp("jparq.temporal.precision", Integer.toString(declaredPrecision(knownSide)));
    } else if ((firstType == Types.TIME || firstType == Types.TIME_WITH_TIMEZONE)
        && (first.getProp("jparq.temporal.precision") != null || second.getProp("jparq.temporal.precision") != null
            || logicalPrecision(first.getLogicalType()) > 0 || logicalPrecision(second.getLogicalType()) > 0)) {
      Integer firstDigits = knownPrecision(first);
      Integer secondDigits = knownPrecision(second);
      if (firstDigits != null && secondDigits != null) {
        common.addProp("jparq.temporal.precision", Integer.toString(Math.max(firstDigits, secondDigits)));
      } else if (firstDigits == null && TemporalValueType.fromSchema(first) != null) {
        // The lossless descriptor fixes no digit count, so it becomes the
        // combined declaration: each value then prints its own digits instead
        // of the merged physical unit cutting or padding them (#732 review).
        return copyWithProps(first);
      } else if (secondDigits == null && TemporalValueType.fromSchema(second) != null) {
        return copyWithProps(second);
      }
    } else if (first.getProp("jparq.temporal.precision") != null
        || second.getProp("jparq.temporal.precision") != null) {
      common.addProp("jparq.temporal.precision",
          Integer.toString(Math.max(declaredPrecision(first), declaredPrecision(second))));
    }
    return common;
  }

  /**
   * Combines a wall-clock TIME declaration with a TIME WITH TIME ZONE declaration
   * into the offset-time family: the result has a time zone because one input
   * does, and keeps the largest fractional-second precision of the two (ISO/IEC
   * 9075-2 9.5 SR 3 e). The precision declaration is added only when both inputs
   * fix a digit count - an explicit declaration or a datetime logical type
   * implying one - so a stored TIME branch contributes its storage precision even
   * without an explicit declaration. A side fixing no digit count, a lossless
   * temporal descriptor with neither, makes the combined digit count unknown: no
   * declaration is added and each value keeps its own digits instead of being cut
   * to zero (#732 review). A native-precision side such as LOCALTIME contributes
   * no digits of its own, the same known-side rule as {@link #commonTemporal}:
   * the other side's declared precision wins when it has one, and the declaration
   * keeps the shortest form when neither side has a known precision. A null input
   * carries the other side's declared precision unless that side keeps native
   * digits.
   *
   * @param first
   *          one of the two declarations, possibly null
   * @param second
   *          the other declaration, one wall-clock TIME and one TIME WITH TIME
   *          ZONE between them, possibly null
   * @return offset-time declaration carrying the widest declared precision
   */
  public static Schema commonOffsetTime(Schema first, Schema second) {
    if (first == null || second == null) {
      Schema present = first == null ? second : first;
      Schema merged = TemporalValueType.OFFSET_TIME.schema();
      if (present != null && !isNativePrecision(present)) {
        int precision = declaredPrecision(present);
        if (precision > 0) {
          merged.addProp("jparq.temporal.precision", Integer.toString(precision));
        }
      }
      return merged;
    }
    Schema merged = TemporalValueType.OFFSET_TIME.schema();
    boolean nativeFirst = isNativePrecision(first);
    boolean nativeSecond = isNativePrecision(second);
    Schema candidate = nativeFirst != nativeSecond ? (nativeFirst ? second : first) : null;
    Schema knownSide = candidate != null
        && (candidate.getProp("jparq.temporal.precision") != null || logicalPrecision(candidate.getLogicalType()) > 0)
            ? candidate
            : null;
    if (knownSide != null) {
      merged.addProp("jparq.temporal.precision", Integer.toString(declaredPrecision(knownSide)));
    } else if (!nativeFirst && !nativeSecond
        && (first.getProp("jparq.temporal.precision") != null || second.getProp("jparq.temporal.precision") != null
            || logicalPrecision(first.getLogicalType()) > 0 || logicalPrecision(second.getLogicalType()) > 0)) {
      Integer firstDigits = knownPrecision(first);
      Integer secondDigits = knownPrecision(second);
      if (firstDigits != null && secondDigits != null) {
        merged.addProp("jparq.temporal.precision", Integer.toString(Math.max(firstDigits, secondDigits)));
      }
    }
    return merged;
  }

  /**
   * Copies a schema's type, logical type, and properties without reparsing its
   * text form.
   *
   * @param source
   *          declaration to copy
   * @return mutable copy carrying the same logical type and properties
   */
  public static Schema copyWithProps(Schema source) {
    Schema copy = Schema.create(source.getType());
    source.getObjectProps().forEach(copy::addProp);
    if (source.getLogicalType() != null) {
      source.getLogicalType().addToSchema(copy);
    }
    return copy;
  }

  /**
   * Resolves the declared fractional-second digits, inferring storage precision
   * when no explicit declaration is present.
   *
   * @param schema
   *          non-null datetime declaration
   * @return fractional-second precision
   */
  public static int declaredPrecision(Schema schema) {
    Integer declared = declaredPrecisionOrNull(schema);
    return declared != null ? declared : logicalPrecision(schema.getLogicalType());
  }

  /**
   * Reads the explicit fractional-second precision declaration without falling
   * back to storage inference, so callers that keep the shortest valid text form
   * for undeclared values see the same absence of digits.
   *
   * @param schema
   *          declaration to inspect, possibly null
   * @return the declared digit count, or null when the declaration carries none
   */
  public static Integer declaredPrecisionOrNull(Schema schema) {
    String precision = schema == null ? null : schema.getProp("jparq.temporal.precision");
    return precision == null ? null : Integer.parseInt(precision);
  }

  /**
   * Resolves the digit count a declaration fixes for combined character text: the
   * explicit precision declaration when present, else the storage precision of a
   * datetime logical type. A declaration fixing no digit count keeps the value's
   * own digits when combined: a native-precision declaration such as LOCALTIME,
   * whose digits depend on the execution instant (#537), and a lossless temporal
   * descriptor such as a stored LOCAL_TIME or OFFSET_TIME column (#732 review).
   * Reading a native declaration's physical unit as fixed digits would pad the
   * combined text of two native branches to the unit's width (#732 review).
   *
   * @param schema
   *          declaration to inspect, not null
   * @return the fixed fractional-second digits, or null when the declaration
   *         fixes none
   */
  private static Integer knownPrecision(Schema schema) {
    if (isNativePrecision(schema)) {
      return null;
    }
    Integer declared = declaredPrecisionOrNull(schema);
    if (declared != null) {
      return declared;
    }
    int storage = logicalPrecision(schema.getLogicalType());
    return storage > 0 ? storage : null;
  }

  /**
   * Reads the native-precision marker that keeps the shortest valid text form for
   * a value function such as LOCALTIME, whose digits depend on the execution
   * instant (#537).
   *
   * @param schema
   *          declaration to inspect, possibly null
   * @return whether the declaration keeps native value digits
   */
  public static boolean isNativePrecision(Schema schema) {
    return schema != null && "true".equals(schema.getProp("jparq.temporal.nativePrecision"));
  }

  /**
   * Maps a datetime logical type to its fractional-second precision.
   *
   * @param logical
   *          declared logical type, or null
   * @return fractional-second digits, or 0 for other declarations
   */
  public static int logicalPrecision(LogicalType logical) {
    return logical instanceof LogicalTypes.TimeMicros || logical instanceof LogicalTypes.TimestampMicros
        || logical instanceof LogicalTypes.LocalTimestampMicros
            ? 6
            : logical instanceof LogicalTypes.TimeMillis || logical instanceof LogicalTypes.TimestampMillis
                || logical instanceof LogicalTypes.LocalTimestampMillis
                    ? 3
                    : logical instanceof LogicalTypes.TimestampNanos
                        || logical instanceof LogicalTypes.LocalTimestampNanos ? 9 : 0;
  }

  /**
   * Resolves one arithmetic operand's fractional-second digits, keeping the two
   * arithmetic precision paths consistent: interval operands contribute their
   * declared precision through {@link IntervalType#precision(Schema)}, the same
   * declaration the datetime/interval arithmetic result folds in, while datetime
   * operands resolve from their own expression.
   *
   * @param operand
   *          arithmetic operand
   * @param resolution
   *          the open resolution scope
   * @return fractional-second digits
   */
  private static int operandPrecision(Expression operand, Resolution resolution) {
    Schema interval = resolve(operand, resolution);
    if (interval != null) {
      return IntervalType.precision(JdbcTypeMapper.nonNullSchema(interval));
    }
    return temporalPrecision(operand, resolution);
  }

  /**
   * Resolves conditional, aggregate, window, and scalar datetime operands. When
   * two branches contribute the same digits, a branch with an explicit declared
   * precision wins over a native-precision one, so the native-precision marker
   * survives only when every branch is native - the same known-side rule as the
   * set-operation merges. The result is memoized per resolution scope, so a
   * nested conditional's branches resolve once and the resolution cost stays
   * linear in nesting depth (#736).
   *
   * @param value
   *          unwrapped expression
   * @param resolution
   *          the open resolution scope
   * @return common datetime declaration, or null for other expressions
   */
  private static Schema compositeTemporal(Expression value, Resolution resolution) {
    if (resolution.composites().containsKey(value)) {
      return resolution.composites().get(value);
    }
    Schema schema = compositeTemporalDeclaration(value, resolution);
    resolution.composites().put(value, schema);
    return schema;
  }

  /**
   * Resolves conditional, aggregate, window, and scalar datetime operands. When
   * two branches contribute the same digits, a branch with an explicit declared
   * precision wins over a native-precision one, so the native-precision marker
   * survives only when every branch is native - the same known-side rule as the
   * set-operation merges.
   *
   * @param value
   *          unwrapped expression
   * @param resolution
   *          the open resolution scope
   * @return common datetime declaration, or null for other expressions
   */
  private static Schema compositeTemporalDeclaration(Expression value, Resolution resolution) {
    if (value instanceof Select select) {
      return resolution.subqueries().apply(select);
    }
    if (value instanceof AnalyticExpression analytic && analytic.getName() != null
        && List.of("MIN", "MAX", "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE")
            .contains(analytic.getName().toUpperCase(Locale.ROOT))) {
      return resolveTemporal(analytic.getExpression(), resolution);
    }
    List<? extends Expression> branches = null;
    if (value instanceof CaseExpression choice) {
      branches = ExpressionBranches.caseResults(choice);
    } else if (value instanceof net.sf.jsqlparser.expression.Function function && function.getName() != null
        && function.getParameters() != null && !function.getParameters().isEmpty()) {
      String name = function.getName().toUpperCase(Locale.ROOT);
      if (List.of("MIN", "MAX").contains(name)) {
        return resolveTemporal(function.getParameters().getFirst(), resolution);
      }
      branches = ExpressionBranches.resultBranches(function);
    }
    if (branches == null) {
      return null;
    }
    Expression widest = null;
    Schema widestSchema = null;
    boolean widestResolved = false;
    int type = Types.OTHER;
    int precision = -1;
    for (Expression branch : branches) {
      if (ExpressionEvaluator.unwrapParenthesis(branch) instanceof NullValue) {
        continue;
      }
      int branchType = temporalType(branch, resolution);
      if (branchType == Types.OTHER || (type != Types.OTHER && type != branchType)) {
        return null;
      }
      type = branchType;
      int digits = combinedTemporalPrecision(branch, resolution);
      if (digits > precision) {
        widest = branch;
        widestResolved = false;
        precision = digits;
      } else if (digits == precision) {
        // On a tie a declared-precision branch wins over a native one: the
        // native-precision marker carries no digit count (#537), so it survives
        // only when every branch is native - the known-side rule of the
        // set-operation merges. Declarations resolve lazily, only when the tie
        // check needs them, and the per-scope memo makes each branch resolve
        // once, so deeply nested conditionals do not multiply the resolution
        // work with every nesting level.
        if (!widestResolved) {
          widestSchema = resolveTemporal(widest, resolution);
          widestResolved = true;
        }
        if (isNativePrecision(widestSchema)) {
          Schema branchSchema = resolveTemporal(branch, resolution);
          if (!isNativePrecision(branchSchema)) {
            widest = branch;
            widestSchema = branchSchema;
          }
        }
      }
    }
    if (widest == null) {
      return null;
    }
    return widestResolved ? widestSchema : resolveTemporal(widest, resolution);
  }

  /**
   * Resolves the fractional-second digits an expression contributes to a combined
   * temporal declaration. LOCALTIME is the native-precision current local time
   * value: ISO/IEC 9075-2 6.32 SR 2 b defines it as a CAST of CURRENT_TIME to
   * TIME without time zone, and 6.1 SR 34 gives an unstated time precision the
   * implicit 0, so it is TIME(0) and contributes no digits of its own even though
   * JParq's wall-clock value keeps microseconds (#537). The same known-side rule
   * as the set-operation merges applies: a branch whose declaration is
   * native-precision, such as LAG(LOCALTIME), contributes no digits either.
   * Arithmetic results keep the value's own precision through
   * {@link #temporalPrecision}.
   *
   * @param expression
   *          temporal expression
   * @param resolution
   *          the open resolution scope
   * @return digits contributed to a combined declaration
   */
  private static int combinedTemporalPrecision(Expression expression, Resolution resolution) {
    Expression value = ExpressionEvaluator.unwrapParenthesis(expression);
    if (value instanceof TimeKeyExpression key && "LOCALTIME".equalsIgnoreCase(key.getStringValue())) {
      return 0;
    }
    Schema composite = compositeTemporal(value, resolution);
    if (composite != null && isNativePrecision(composite)) {
      return 0;
    }
    return temporalPrecision(expression, resolution);
  }

  /**
   * Tests whether a synthesized datetime declaration comes from a native
   * wall-clock value: the LOCALTIME or CURRENT_TIME keyword itself, or a
   * single-expression window or aggregate wrapper whose resolved declaration is
   * native-precision. Such a declaration keeps the native-precision marker
   * instead of an explicit digit count, so derived columns print the value-driven
   * shortest form like the direct cast (#537).
   *
   * @param value
   *          unwrapped expression
   * @param resolution
   *          the open resolution scope
   * @return whether the declaration keeps native precision
   */
  private static boolean nativeTemporalDeclaration(Expression value, Resolution resolution) {
    if (value instanceof TimeKeyExpression key) {
      String keyword = key.getStringValue().toUpperCase(Locale.ROOT);
      return "LOCALTIME".equals(keyword) || "CURRENT_TIME".equals(keyword);
    }
    Schema composite = compositeTemporal(value, resolution);
    return composite != null && isNativePrecision(composite);
  }

  /**
   * Resolves fractional-second digits from literal text or declared logical
   * types, memoizing per expression so the scope resolves each level of a nested
   * datetime-interval chain once; the memo cuts the repeated re-resolution, but
   * the chain total stays super-linear because public entries open fresh scopes
   * (#738).
   *
   * @param expression
   *          temporal operand
   * @param resolution
   *          the open resolution scope
   * @return fractional-second precision, or {@code UNKNOWN_PRECISION} when a
   *         conditional declaration's digit count stays unknown
   */
  private static int temporalPrecision(Expression expression, Resolution resolution) {
    Integer memoized = resolution.precisions().get(expression);
    if (memoized != null) {
      return memoized;
    }
    int precision = temporalPrecisionDeclaration(expression, resolution);
    resolution.precisions().put(expression, precision);
    return precision;
  }

  /**
   * Resolves fractional-second digits without memoizing; the scope memo wraps
   * this method and exceptions propagate uncached.
   *
   * @param expression
   *          temporal operand
   * @param resolution
   *          the open resolution scope
   * @return fractional-second precision, or {@code UNKNOWN_PRECISION} when a
   *         conditional declaration's digit count stays unknown
   */
  private static int temporalPrecisionDeclaration(Expression expression, Resolution resolution) {
    Expression value = ExpressionEvaluator.unwrapParenthesis(expression);
    if (temporalType(value, resolution) == Types.DATE) {
      return 0;
    }
    if (value instanceof Addition || value instanceof Subtraction) {
      // Datetime arithmetic takes the greater operand precision (ISO/IEC 9075-2
      // 6.31 SR 5b); the literal-fraction fallback below cannot see operands.
      // An operand whose digit count stays unknown makes the whole sum unknown
      // instead of a guessed maximum.
      BinaryExpression arithmetic = (BinaryExpression) value;
      int left = operandPrecision(arithmetic.getLeftExpression(), resolution);
      int right = operandPrecision(arithmetic.getRightExpression(), resolution);
      return left == UNKNOWN_PRECISION || right == UNKNOWN_PRECISION ? UNKNOWN_PRECISION : Math.max(left, right);
    }
    Schema schema = compositeTemporal(value, resolution);
    if (schema == null) {
      schema = value instanceof Column column
          ? resolution.columns().apply(column)
          : value instanceof net.sf.jsqlparser.expression.Function function && CorrelatedBindings.matches(function)
              ? CorrelatedBindings.schema(function)
              : null;
    }
    if (schema != null) {
      Schema declaration = JdbcTypeMapper.nonNullSchema(schema);
      String precision = declaration.getProp("jparq.temporal.precision");
      return precision == null ? logicalPrecision(declaration.getLogicalType()) : Integer.parseInt(precision);
    }
    if (value instanceof CastExpression cast) {
      if (cast.getColDataType() != null && cast.getColDataType().getArgumentsStringList() != null
          && !cast.getColDataType().getArgumentsStringList().isEmpty()) {
        return Integer.parseInt(cast.getColDataType().getArgumentsStringList().getFirst());
      }
      Matcher declared = DECLARED_PRECISION.matcher(cast.getColDataType().toString());
      return declared.find()
          ? Integer.parseInt(declared.group(1))
          : temporalType(value, resolution) == Types.TIMESTAMP ? 6 : 0;
    }
    if (value instanceof TimeKeyExpression) {
      return 9;
    }
    if (value instanceof CaseExpression || value instanceof net.sf.jsqlparser.expression.Function) {
      // A conditional whose branches failed to combine has no resolvable
      // declaration: guessing digits here stamped a wrong width onto the
      // derived column - 9 for a COALESCE/NULLIF, 0 for a CASE - instead of
      // the storage precision. Unknown precision keeps the declaration's own
      // storage or shortest form.
      return UNKNOWN_PRECISION;
    }
    String text = value == null ? "" : value.toString();
    Matcher fraction = LITERAL_FRACTION.matcher(text);
    return fraction.find() ? Math.min(9, fraction.group(1).length()) : 0;
  }

  /**
   * Resolves supported temporal operands by declaration, memoizing per expression
   * so the scope resolves each level of a nested datetime-interval chain once;
   * the memo cuts the repeated re-resolution, but the chain total stays
   * super-linear because public entries open fresh scopes (#738).
   *
   * @param expression
   *          possible temporal operand
   * @param resolution
   *          the open resolution scope
   * @return DATE, TIME, TIMESTAMP, or OTHER
   */
  private static int temporalType(Expression expression, Resolution resolution) {
    Integer memoized = resolution.types().get(expression);
    if (memoized != null) {
      return memoized;
    }
    int type = temporalTypeDeclaration(expression, resolution);
    resolution.types().put(expression, type);
    return type;
  }

  /**
   * Resolves supported temporal operands by declaration without memoizing; the
   * scope memo wraps this method and exceptions propagate uncached.
   *
   * @param expression
   *          possible temporal operand
   * @param resolution
   *          the open resolution scope
   * @return DATE, TIME, TIMESTAMP, or OTHER
   */
  private static int temporalTypeDeclaration(Expression expression, Resolution resolution) {
    Expression value = ExpressionEvaluator.unwrapParenthesis(expression);
    Schema composite = compositeTemporal(value, resolution);
    if (composite != null) {
      return JdbcTypeMapper.mapSchemaToJdbcType(composite);
    }
    if (value instanceof Addition || value instanceof Subtraction) {
      // Datetime ± interval is a datetime value expression keeping the
      // datetime operand's fields (ISO/IEC 9075-2 6.31 grammar, SR 5a-b), so
      // resolve identifies the interval side and the other side contributes
      // its datetime type; a conditional branch such as
      // t + INTERVAL '0' SECOND then combines like a plain column.
      // Subtraction accepts datetime minus interval only, matching the
      // grammar's single minus-sign production; an interval-minus-datetime
      // form and interval-interval stay unknown here - resolve handles the
      // latter as an interval declaration.
      BinaryExpression arithmetic = (BinaryExpression) value;
      boolean leftInterval = resolve(arithmetic.getLeftExpression(), resolution) != null;
      boolean rightInterval = resolve(arithmetic.getRightExpression(), resolution) != null;
      boolean datetimeWithInterval = value instanceof Addition
          ? leftInterval != rightInterval
          : rightInterval && !leftInterval;
      if (datetimeWithInterval) {
        Expression datetime = leftInterval ? arithmetic.getRightExpression() : arithmetic.getLeftExpression();
        return temporalType(datetime, resolution);
      }
      return Types.OTHER;
    }
    if (value instanceof Column column) {
      int type = JdbcTypeMapper.mapSchemaToJdbcType(resolution.columns().apply(column));
      return type == Types.DATE || type == Types.TIME || type == Types.TIMESTAMP ? type : Types.OTHER;
    }
    if (value instanceof DateValue) {
      return Types.DATE;
    }
    if (value instanceof TimeValue) {
      return Types.TIME;
    }
    if (value instanceof TimestampValue) {
      return Types.TIMESTAMP;
    }
    if (value instanceof net.sf.jsqlparser.expression.Function function && CorrelatedBindings.matches(function)) {
      int type = JdbcTypeMapper.mapSchemaToJdbcType(CorrelatedBindings.schema(function));
      return type == Types.DATE || type == Types.TIME || type == Types.TIMESTAMP ? type : Types.OTHER;
    }
    String type = null;
    if (value instanceof net.sf.jsqlparser.expression.Function function) {
      type = function.getName();
    } else if (value instanceof DateTimeLiteralExpression literal) {
      type = literal.getType().name();
    } else if (value instanceof TimeKeyExpression key) {
      type = key.getStringValue();
    } else if (value instanceof CastExpression cast && cast.getColDataType() != null) {
      if (cast.isTimeStamp()) {
        return Types.TIMESTAMP;
      }
      if (cast.isTime()) {
        return Types.TIME;
      }
      if (cast.isDate()) {
        return Types.DATE;
      }
      type = cast.getColDataType().getDataType();
    }
    if (type == null) {
      return Types.OTHER;
    }
    return switch (type.toUpperCase(Locale.ROOT).replace("CURRENT_", "").replaceAll("\\([^)]*\\)", "").replace(" ",
        "")) {
      case "DATE" -> Types.DATE;
      case "TIME", "LOCALTIME" -> Types.TIME;
      case "TIMESTAMP", "LOCALTIMESTAMP" -> Types.TIMESTAMP;
      default -> Types.OTHER;
    };
  }
}
