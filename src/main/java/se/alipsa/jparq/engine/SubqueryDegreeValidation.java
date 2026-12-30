package se.alipsa.jparq.engine;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import net.sf.jsqlparser.expression.AnyComparisonExpression;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.operators.relational.Between;
import net.sf.jsqlparser.expression.operators.relational.ExistsExpression;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNullExpression;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.AllColumns;
import net.sf.jsqlparser.statement.select.AllTableColumns;
import net.sf.jsqlparser.statement.select.FromItem;
import net.sf.jsqlparser.statement.select.Join;
import net.sf.jsqlparser.statement.select.ParenthesedFromItem;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SetOperationList;
import net.sf.jsqlparser.statement.select.TableFunction;
import net.sf.jsqlparser.statement.select.Values;
import net.sf.jsqlparser.statement.select.WithItem;
import org.apache.avro.Schema;
import se.alipsa.jparq.helper.JdbcTypeMapper;

/**
 * Validates scalar subquery and row predicate degrees without executing rows.
 */
public final class SubqueryDegreeValidation {
  /** Prevents utility class instantiation. */
  private SubqueryDegreeValidation() {
  }

  /**
   * Checks scalar subquery and row predicate degrees before filtering, grouping,
   * or an empty projection can skip their evaluation. Covers the select list,
   * WHERE, HAVING, GROUP BY, ORDER BY, and every join ON condition, including the
   * outer-join conditions the parser keeps out of the WHERE clause.
   *
   * @param query
   *          outer query plan
   * @param columns
   *          source column resolver, returning null for unknown sources
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for an invalid subquery or row predicate
   *           degree
   */
  public static void validate(SqlParser.Select query, Function<Table, Set<String>> columns) {
    List<Expression> expressions = new ArrayList<>(query.expressions());
    expressions.add(query.where());
    expressions.add(query.having());
    expressions.addAll(query.groupByExpressions());
    query.orderBy().forEach(key -> expressions.add(key.expression()));
    query.tableReferences().forEach(reference -> collectJoinConditions(reference, expressions));
    visitExpressions(expressions, columns, Map.of());
  }

  /**
   * Collects the ON conditions of a join reference and of its nested join group.
   * The parser folds inner join conditions into the WHERE clause; outer-join and
   * grouped conditions stay here and need explicit checking.
   *
   * @param reference
   *          join reference whose conditions are collected
   * @param expressions
   *          collected expressions, modified in place
   */
  private static void collectJoinConditions(SqlParser.TableReference reference, List<Expression> expressions) {
    if (reference.joinCondition() != null) {
      expressions.add(reference.joinCondition());
    }
    reference.joinGroup().forEach(nested -> collectJoinConditions(nested, expressions));
  }

  /**
   * Visits expressions in a lexical scope, including CASE branches that are never
   * evaluated. Every subquery in a scalar position must have degree one (7.15 SR
   * 2); table subqueries and row subqueries keep their position-specific rules.
   *
   * @param expressions
   *          expressions in the current scope
   * @param columns
   *          source schema resolver
   * @param ctes
   *          visible local CTE declarations
   */
  private static void visitExpressions(List<Expression> expressions, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> ctes) {
    var visitor = new JSqlParserSupport.NamedArgumentVisitor() {
      /**
       * Visits a predicand without treating its row subquery as scalar.
       *
       * @param <S>
       *          visitor context type
       * @param expression
       *          predicand expression
       * @param context
       *          visitor context
       */
      private <S> void predicand(Expression expression, S context) {
        Expression unwrapped = ExpressionEvaluator.unwrapParenthesis(expression);
        if (unwrapped instanceof AnyComparisonExpression any) {
          visitSelect(any.getSelect(), columns, ctes);
        } else if (unwrapped instanceof Select nested) {
          visitSelect(nested, columns, ctes);
        } else if (expression != null) {
          expression.accept(this, context);
        }
      }

      @Override
      public <S> Void visit(IsNullExpression isNull, S context) {
        // 8.8 accepts row predicands of any degree.
        predicand(isNull.getLeftExpression(), context);
        return null;
      }

      @Override
      public <S> Void visit(InExpression in, S context) {
        Expression left = in.getLeftExpression();
        Expression right = ExpressionEvaluator.unwrapParenthesis(in.getRightExpression());
        if (right instanceof Select) {
          requireMatchingDegrees(left, right, columns, ctes);
          predicand(right, context);
        } else if (in.getRightExpression() instanceof ExpressionList<?> list) {
          for (Expression candidate : list) {
            requireMatchingDegrees(left, candidate, columns, ctes);
            predicand(candidate, context);
          }
        } else if (right != null) {
          // Issue 769 rejects a bare right operand with 42000; until that
          // lands, keep visiting it so nested subqueries are still validated.
          right.accept(this, context);
        }
        predicand(left, context);
        return null;
      }

      @Override
      public <S> Void visit(Between between, S context) {
        requireMatchingDegrees(between.getLeftExpression(), between.getBetweenExpressionStart(), columns, ctes);
        requireMatchingDegrees(between.getLeftExpression(), between.getBetweenExpressionEnd(), columns, ctes);
        predicand(between.getLeftExpression(), context);
        predicand(between.getBetweenExpressionStart(), context);
        predicand(between.getBetweenExpressionEnd(), context);
        return null;
      }

      @Override
      public <S> Void visit(AnyComparisonExpression any, S context) {
        requireSingleColumn(any.getSelect(), columns, ctes);
        visitSelect(any.getSelect(), columns, ctes);
        return null;
      }

      @Override
      public <S> Void visit(ExistsExpression exists, S context) {
        // EXISTS tests row existence, so any degree is legal; validate the
        // subquery interior without a degree check.
        Expression right = exists.getRightExpression();
        if (right instanceof Select nested) {
          visitSelect(nested, columns, ctes);
        } else if (right != null) {
          right.accept(this, context);
        }
        return null;
      }

      @Override
      public <S> Void visit(net.sf.jsqlparser.expression.Function function, S context) {
        if (!"ARRAY".equalsIgnoreCase(function.getName())) {
          return super.visit(function, context);
        }
        // ARRAY(<table subquery>) collects the subquery's rows into an array;
        // 6.38 SR 3a requires degree one there. Keep the runtime ARRAY wording
        // in the diagnostic, and visit the interior and any value arguments
        // normally.
        List<Expression> parameters = new ArrayList<>();
        if (function.getParameters() != null) {
          parameters.addAll(function.getParameters());
        }
        if (function.getNamedParameters() != null) {
          parameters.addAll(function.getNamedParameters());
        }
        if (function.getChainedParameters() != null) {
          parameters.addAll(function.getChainedParameters());
        }
        for (Expression parameter : parameters) {
          if (parameter instanceof Select nested) {
            requireArraySingleColumn(nested, columns, ctes);
            visitSelect(nested, columns, ctes);
          } else if (parameter != null) {
            parameter.accept(this, context);
          }
        }
        return null;
      }

      @Override
      public <S> Void visit(Select nested, S context) {
        // Every remaining expression position is a scalar subquery.
        requireSingleColumn(nested, columns, ctes);
        visitSelect(nested, columns, ctes);
        return null;
      }

      @Override
      public <S> Void visit(ParenthesedSelect nested, S context) {
        return visit((Select) nested, context);
      }
      @Override
      protected <S> Void visitBinaryExpression(BinaryExpression binary, S context) {
        if (RowPredicates.handles(binary) || JSqlParserSupport.isQuantifiedOperand(binary.getLeftExpression())
            || JSqlParserSupport.isQuantifiedOperand(binary.getRightExpression())) {
          requireMatchingDegrees(binary.getLeftExpression(), binary.getRightExpression(), columns, ctes);
          predicand(binary.getLeftExpression(), context);
          predicand(binary.getRightExpression(), context);
          return null;
        }
        return super.visitBinaryExpression(binary, context);
      }

    };
    for (Expression expression : expressions) {
      if (expression != null) {
        expression.accept(visitor, null);
      }
    }
  }

  /**
   * Recurses into nested queries without evaluating their projections.
   *
   * @param select
   *          nested query
   * @param columns
   *          source schema resolver
   * @param inherited
   *          inherited CTE declarations
   */
  private static void visitSelect(Select select, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> inherited) {
    Map<Identifier, WithItem<?>> ctes = declarations(select, inherited);
    if (select.getWithItemsList() != null) {
      select.getWithItemsList().forEach(cte -> visitSelect(cte.getSelect(), columns, ctes));
    }
    if (select instanceof ParenthesedSelect nested) {
      visitSelect(nested.getSelect(), columns, ctes);
    } else if (select instanceof SetOperationList set) {
      set.getSelects().forEach(branch -> visitSelect(branch, columns, ctes));
    } else if (select instanceof Values values) {
      visitExpressions(new ArrayList<>(values.getExpressions()), columns, ctes);
    } else if (select instanceof PlainSelect plain) {
      List<Expression> expressions = new ArrayList<>();
      plain.getSelectItems().forEach(item -> expressions.add(item.getExpression()));
      expressions.add(plain.getWhere());
      expressions.add(plain.getHaving());
      if (plain.getGroupBy() != null && plain.getGroupBy().getGroupByExpressionList() != null) {
        expressions.addAll(plain.getGroupBy().getGroupByExpressionList());
      }
      if (plain.getOrderByElements() != null) {
        plain.getOrderByElements().forEach(key -> expressions.add(key.getExpression()));
      }
      visitInput(plain.getFromItem(), columns, ctes);
      if (plain.getJoins() != null) {
        for (Join join : plain.getJoins()) {
          expressions.addAll(join.getOnExpressions());
          visitInput(join.getRightItem(), columns, ctes);
        }
      }
      visitExpressions(expressions, columns, ctes);
    }
  }

  /**
   * Visits derived inputs so skipped predicates in nested scopes are checked.
   *
   * @param input
   *          input to inspect, or null
   * @param columns
   *          source schema resolver
   * @param ctes
   *          visible CTE declarations
   */
  private static void visitInput(FromItem input, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> ctes) {
    if (input instanceof ParenthesedSelect nested) {
      visitSelect(nested, columns, ctes);
    } else if (input instanceof ParenthesedFromItem group) {
      visitInput(group.getFromItem(), columns, ctes);
      if (group.getJoins() != null) {
        for (Join join : group.getJoins()) {
          visitExpressions(new ArrayList<>(join.getOnExpressions()), columns, ctes);
          visitInput(join.getRightItem(), columns, ctes);
        }
      }
    }
  }

  /**
   * Rejects a known non-scalar degree; unresolved sources retain runtime checks.
   *
   * @param select
   *          subquery whose degree is checked
   * @param columns
   *          source schema resolver
   * @param ctes
   *          visible CTE declarations
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the degree differs from one
   */
  private static void requireSingleColumn(Select select, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> ctes) {
    Integer count = degree(select, columns, ctes);
    if (count != null && count != 1) {
      throw SqlExceptions.syntaxFailure("Subquery must return exactly one column: " + SqlExceptions.describe(select));
    }
  }

  /**
   * Rejects a known non-scalar degree inside an ARRAY subquery, keeping the
   * runtime ARRAY wording for a consistent diagnostic (6.38 SR 3a).
   *
   * @param select
   *          subquery whose degree is checked
   * @param columns
   *          source schema resolver
   * @param ctes
   *          visible CTE declarations
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the degree differs from one
   */
  private static void requireArraySingleColumn(Select select, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> ctes) {
    Integer count = degree(select, columns, ctes);
    if (count != null && count != 1) {
      throw SqlExceptions
          .syntaxFailure("ARRAY subquery must return exactly one column: " + SqlExceptions.describe(select));
    }
  }

  /**
   * Checks predicate degrees before execution, including skipped predicates.
   *
   * @param left
   *          left predicand
   * @param right
   *          right predicand or quantified subquery
   * @param columns
   *          source schema resolver
   * @param ctes
   *          visible CTE declarations
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for unequal degrees
   */
  private static void requireMatchingDegrees(Expression left, Expression right, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> ctes) {
    Integer expected = operandDegree(left, columns, ctes);
    Integer actual = operandDegree(right, columns, ctes);
    if (expected != null && actual != null && !expected.equals(actual)) {
      Expression multiColumn = ExpressionEvaluator.unwrapParenthesis(expected > actual ? left : right);
      boolean subqueryOperand = multiColumn instanceof Select || multiColumn instanceof AnyComparisonExpression;
      if ((expected == 1 || actual == 1) && subqueryOperand) {
        // A subquery returns several columns opposite a degree-one operand;
        // name the one-column rule instead of the generic row degree wording.
        throw SqlExceptions.syntaxFailure("Subquery or row predicand must return exactly one column when compared "
            + "with a scalar: " + SqlExceptions.describe(left) + " versus " + SqlExceptions.describe(right));
      }
      RowPredicates.requireDegree(expected, actual);
    }
  }

  /**
   * Resolves a predicand's declared degree without evaluating values.
   *
   * @param expression
   *          predicand or quantified operand
   * @param columns
   *          source schema resolver
   * @param ctes
   *          visible CTE declarations
   * @return degree, or null for an unresolved wildcard
   */
  private static Integer operandDegree(Expression expression, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> ctes) {
    Expression unwrapped = ExpressionEvaluator.unwrapParenthesis(expression);
    if (unwrapped instanceof AnyComparisonExpression any) {
      return degree(any.getSelect(), columns, ctes);
    }
    if (unwrapped instanceof Select select) {
      return degree(select, columns, ctes);
    }
    ExpressionList<?> fields = RowPredicates.fields(unwrapped);
    return fields == null ? 1 : fields.size();
  }

  /**
   * Counts output positions, preserving duplicate projection labels.
   *
   * @param select
   *          query whose degree is needed
   * @param columns
   *          source schema resolver
   * @param inherited
   *          inherited CTE declarations
   * @return output degree, or null if a wildcard source cannot be resolved
   */
  private static Integer degree(Select select, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> inherited) {
    return degree(select, columns, inherited, SubqueryDegreeValidation::staticUnnestWidth);
  }

  /**
   * Counts output positions, preserving duplicate projection labels. A wildcard
   * contributes the width {@code unnestWidths} resolves for its source; every
   * other select item contributes one position.
   *
   * @param select
   *          query whose degree is needed
   * @param columns
   *          source schema resolver
   * @param inherited
   *          inherited CTE declarations
   * @param unnestWidths
   *          UNNEST source width resolver
   * @return output degree, or null if a wildcard source cannot be resolved
   */
  private static Integer degree(Select select, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> inherited, Function<TableFunction, Integer> unnestWidths) {
    Map<Identifier, WithItem<?>> ctes = declarations(select, inherited);
    if (select instanceof ParenthesedSelect nested) {
      return degree(nested.getSelect(), columns, ctes, unnestWidths);
    }
    if (select instanceof SetOperationList set) {
      return degree(set.getSelects().getFirst(), columns, ctes, unnestWidths);
    }
    if (select instanceof Values values) {
      ExpressionList<?> expressions = values.getExpressions();
      if (expressions == null || expressions.isEmpty()) {
        return 0;
      }
      return expressions.getFirst() instanceof ExpressionList<?> row ? row.size() : expressions.size();
    }
    if (!(select instanceof PlainSelect plain)) {
      return null;
    }
    int count = 0;
    for (var item : plain.getSelectItems()) {
      Expression expression = item.getExpression();
      if (expression instanceof AllColumns) {
        String qualifier = expression instanceof AllTableColumns all ? all.getTable().getName() : null;
        Integer width = inputDegree(plain.getFromItem(), plain.getJoins(), qualifier, columns, ctes, unnestWidths);
        if (width == null || qualifier != null && width == 0) {
          return null;
        }
        count += width;
      } else {
        count++;
      }
    }
    return count;
  }

  /**
   * Resolves a subquery's declared degree with a source resolver, the same lookup
   * prepare-time validation used, so a runtime caller treats exactly the
   * candidates validation could not resolve as unresolved. A UNNEST source
   * contributes its static output width. A null result marks a degree the
   * resolver cannot determine; callers keep a runtime degree check there.
   *
   * @param select
   *          subquery whose degree is needed
   * @param columns
   *          source column resolver, returning null for unknown sources
   * @return output degree, or null when the sources cannot be resolved
   */
  static Integer declaredDegree(Select select, Function<Table, Set<String>> columns) {
    return degree(select, columns, Map.of());
  }

  /**
   * Resolves a subquery's declared degree with a custom UNNEST width resolver,
   * for a runtime caller that resolves an UNNEST array argument against the
   * candidate's own sources before falling back to its outer scope.
   *
   * @param select
   *          subquery whose degree is needed
   * @param columns
   *          source column resolver, returning null for unknown sources
   * @param unnestWidths
   *          UNNEST source width resolver
   * @return output degree, or null when the sources cannot be resolved
   */
  static Integer declaredDegree(Select select, Function<Table, Set<String>> columns,
      Function<TableFunction, Integer> unnestWidths) {
    return degree(select, columns, Map.of(), unnestWidths);
  }

  /**
   * Counts the columns a UNNEST table function exposes, resolving its array
   * element schema statically: declared types and the supplied column schemas
   * carry their declarations, so no value is evaluated. The alias plan is
   * validated exactly as the UNNEST materializer validates it, and the width
   * follows {@link UnnestTableBuilder#outputWidth}. An argument whose schema
   * cannot be resolved, incompatible element declarations, or an alias plan the
   * materializer would reject leave the width unknown.
   *
   * @param tableFunction
   *          FROM item whose width is needed
   * @param columnSchema
   *          resolver for the columns the array argument references, covering
   *          every scope the argument can see; a null-returning resolver keeps
   *          the count purely static
   * @return UNNEST output width, or null when the width is not statically known
   */
  static Integer unnestWidth(TableFunction tableFunction, Function<Column, Schema> columnSchema) {
    net.sf.jsqlparser.expression.Function function = tableFunction.getFunction();
    if (function == null || function.getName() == null) {
      return null;
    }
    if ("table".equalsIgnoreCase(function.getName())) {
      var wrapped = function.getParameters();
      if (wrapped == null || wrapped.size() != 1
          || !(wrapped.get(0) instanceof net.sf.jsqlparser.expression.Function inner)) {
        return null;
      }
      function = inner;
    }
    if (!"unnest".equalsIgnoreCase(function.getName())) {
      return null;
    }
    var parameters = function.getParameters();
    List<Expression> expressions = parameters == null
        ? List.of()
        : parameters.stream().filter(Expression.class::isInstance).map(Expression.class::cast).toList();
    if (expressions.size() != 1) {
      return null;
    }
    Expression expression = expressions.get(0);
    var alias = tableFunction.getAlias();
    String aliasName = alias == null ? null : alias.getName();
    if (aliasName == null || aliasName.isBlank()) {
      return null;
    }
    Schema arraySchema;
    try {
      arraySchema = ArrayExpressionSchemas.resolve(expression, column -> {
        try {
          return columnSchema.apply(column);
        } catch (RuntimeException failure) {
          throw new ColumnLookupException(failure);
        }
      });
    } catch (ColumnLookupException failure) {
      if (failure.getCause() instanceof RuntimeException runtime) {
        throw runtime;
      }
      throw new IllegalArgumentException(failure.getCause());
    } catch (IllegalArgumentException incompatibleElements) {
      // Incompatible element declarations belong to the materializer's
      // diagnostic; keeping the width unknown leaves that error on the pull
      // path instead of turning it into a prepare-time degree failure.
      return null;
    }
    if (arraySchema == null || arraySchema.getType() != Schema.Type.ARRAY) {
      return null;
    }
    boolean withOrdinality = tableFunction.getWithClause() != null
        && "ORDINALITY".equalsIgnoreCase(tableFunction.getWithClause().trim());
    Schema elementSchema = JdbcTypeMapper.nonNullSchema(arraySchema.getElementType());
    if (elementSchema == null) {
      return null;
    }
    try {
      UnnestTableBuilder.AliasPlan.build(
          new SqlParser.UnnestDefinition(expression, withOrdinality, SqlParser.extractAliasColumns(alias)),
          elementSchema, aliasName);
    } catch (SQLException invalidAliases) {
      // The materializer would reject this alias plan, so the subquery
      // cannot be prepared and its width stays unknown.
      return null;
    }
    return UnnestTableBuilder.outputWidth(elementSchema, withOrdinality);
  }

  /**
   * Counts a UNNEST width from the function's own declaration alone, for the
   * prepare-time lookup that has no outer scope.
   *
   * @param tableFunction
   *          FROM item whose width is needed
   * @return UNNEST output width, or null when the width is not statically known
   */
  private static Integer staticUnnestWidth(TableFunction tableFunction) {
    return unnestWidth(tableFunction, column -> null);
  }

  /** Carries a column-schema callback failure past the width-inference catch. */
  private static final class ColumnLookupException extends RuntimeException {
    /**
     * Wraps the callback failure.
     *
     * @param cause
     *          failure thrown by the column-schema callback
     */
    private ColumnLookupException(Throwable cause) {
      super(cause);
    }
  }

  /**
   * Counts wildcard input positions across joins, honoring USING coalescence.
   *
   * @param first
   *          first input
   * @param joins
   *          joined inputs, or null
   * @param qualifier
   *          wildcard qualifier, or null for every input
   * @param columns
   *          source schema resolver
   * @param ctes
   *          visible CTE declarations
   * @param unnestWidths
   *          UNNEST source width resolver
   * @return input degree, zero if the qualifier matches no input, or null for an
   *         unresolved input or NATURAL common columns that cannot be resolved
   *         statically
   */
  private static Integer inputDegree(FromItem first, List<Join> joins, String qualifier,
      Function<Table, Set<String>> columns, Map<Identifier, WithItem<?>> ctes,
      Function<TableFunction, Integer> unnestWidths) {
    Integer count = sourceDegree(first, qualifier, columns, ctes, unnestWidths);
    if (count == null) {
      return null;
    }
    Set<String> leftKeys = qualifier == null ? sourceColumnKeys(first, columns, ctes) : null;
    if (joins != null) {
      for (Join join : joins) {
        Integer width = sourceDegree(join.getFromItem(), qualifier, columns, ctes, unnestWidths);
        if (width == null) {
          return null;
        }
        count += width;
        if (qualifier == null) {
          Set<String> rightKeys = sourceColumnKeys(join.getFromItem(), columns, ctes);
          if (join.isNatural()) {
            if (leftKeys == null || rightKeys == null) {
              return null;
            }
            Set<String> common = new HashSet<>(leftKeys);
            common.retainAll(rightKeys);
            count -= common.size();
          } else if (join.getUsingColumns() != null) {
            count -= join.getUsingColumns().size();
          }
          if (leftKeys == null || rightKeys == null) {
            leftKeys = null;
          } else {
            Set<String> union = new HashSet<>(leftKeys);
            union.addAll(rightKeys);
            leftKeys = union;
          }
        }
      }
    }
    return count;
  }

  /**
   * Resolves a source's visible column names as normalized lookup keys without
   * executing rows. Only sources whose names are directly known are resolved;
   * unaliased derived tables and joins inside parenthesized groups defer to
   * runtime degree validation.
   *
   * @param input
   *          source input
   * @param columns
   *          source column resolver
   * @param ctes
   *          visible CTE declarations
   * @return normalized column lookup keys, or null when unknown
   */
  private static Set<String> sourceColumnKeys(FromItem input, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> ctes) {
    if (input == null) {
      return Set.of();
    }
    if (input.getAlias() != null && input.getAlias().getAliasColumns() != null
        && !input.getAlias().getAliasColumns().isEmpty()) {
      Set<String> keys = new HashSet<>();
      input.getAlias().getAliasColumns().forEach(alias -> keys.add(Identifier.lookupKey(alias.name)));
      return keys;
    }
    if (input instanceof Table table) {
      WithItem<?> cte = Identifier.of(table.getName()).resolve(ctes);
      if (cte != null) {
        if (cte.getWithItemList() == null || cte.getWithItemList().isEmpty()) {
          return null;
        }
        Set<String> keys = new HashSet<>();
        cte.getWithItemList().forEach(item -> keys.add(Identifier.lookupKey(item.toString())));
        return keys;
      }
      Set<String> names = columns.apply(table);
      if (names == null) {
        return null;
      }
      Set<String> keys = new HashSet<>();
      for (String name : names) {
        String key = name == null ? null : Identifier.lookupKey(name);
        if (key != null) {
          keys.add(key);
        }
      }
      return keys;
    }
    if (input instanceof ParenthesedFromItem group && (group.getJoins() == null || group.getJoins().isEmpty())) {
      return sourceColumnKeys(group.getFromItem(), columns, ctes);
    }
    return null;
  }

  /**
   * Resolves one source without reading its rows or evaluating expressions.
   * Unaliased parenthesized groups expose their contained input qualifiers. A
   * UNNEST table function contributes the width {@code unnestWidths} resolves for
   * it; its alias columns rename, not add, positions.
   *
   * @param input
   *          source input
   * @param qualifier
   *          requested qualifier, or null
   * @param columns
   *          source schema resolver
   * @param ctes
   *          visible CTE declarations
   * @param unnestWidths
   *          UNNEST source width resolver
   * @return source degree, zero for another qualifier, or null if unknown
   */
  private static Integer sourceDegree(FromItem input, String qualifier, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> ctes, Function<TableFunction, Integer> unnestWidths) {
    if (input == null) {
      return 0;
    }
    if (input instanceof ParenthesedFromItem group && input.getAlias() == null) {
      return inputDegree(group.getFromItem(), group.getJoins(), qualifier, columns, ctes, unnestWidths);
    }
    String name = input.getAlias() != null
        ? input.getAlias().getName()
        : input instanceof Table table ? table.getName() : null;
    if (qualifier != null && !Identifier.of(qualifier).matches(Identifier.of(name))) {
      return 0;
    }
    if (input instanceof TableFunction tableFunction) {
      return unnestWidths.apply(tableFunction);
    }
    if (input.getAlias() != null && input.getAlias().getAliasColumns() != null
        && !input.getAlias().getAliasColumns().isEmpty()) {
      return input.getAlias().getAliasColumns().size();
    }
    if (input instanceof ParenthesedSelect nested) {
      return degree(nested, columns, ctes, unnestWidths);
    }
    if (input instanceof Values values) {
      return degree(values, columns, ctes, unnestWidths);
    }
    if (input instanceof ParenthesedFromItem group) {
      return inputDegree(group.getFromItem(), group.getJoins(), null, columns, ctes, unnestWidths);
    }
    if (input instanceof Table table) {
      WithItem<?> cte = Identifier.of(table.getName()).resolve(ctes);
      if (cte != null) {
        if (cte.getWithItemList() != null && !cte.getWithItemList().isEmpty()) {
          return cte.getWithItemList().size();
        }
        Map<Identifier, WithItem<?>> preceding = new LinkedHashMap<>(ctes);
        preceding.remove(Identifier.of(cte.getAliasName()));
        return degree(cte.getSelect(), columns, preceding, unnestWidths);
      }
      Set<String> names = columns.apply(table);
      return names == null ? null : names.size();
    }
    return null;
  }

  /**
   * Applies local WITH shadowing to an inherited lexical scope.
   *
   * @param select
   *          declaring query
   * @param inherited
   *          inherited declarations
   * @return visible declarations
   */
  private static Map<Identifier, WithItem<?>> declarations(Select select, Map<Identifier, WithItem<?>> inherited) {
    Map<Identifier, WithItem<?>> declarations = new LinkedHashMap<>(inherited);
    if (select.getWithItemsList() != null) {
      select.getWithItemsList().forEach(cte -> declarations.put(Identifier.of(cte.getAliasName()), cte));
    }
    return declarations;
  }
}
