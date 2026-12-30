package se.alipsa.jparq.engine;

import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
 * Validates scalar subquery, row predicate, and set operation degrees without
 * executing rows.
 */
public final class SubqueryDegreeValidation {
  /** Prevents utility class instantiation. */
  private SubqueryDegreeValidation() {
  }

  /**
   * Checks set operation operand degrees across every query scope of a statement,
   * including top-level set queries and branches that filtering or grouping never
   * evaluates. Branches whose degree is not statically known (such as a wildcard
   * over an unresolved source) are left to schema-aware validation or runtime.
   *
   * @param query
   *          root query or statement to traverse
   * @param columns
   *          source column resolver, returning null for unknown sources; null
   *          checks only explicit select lists and other schema-free degrees
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when two known operand degrees differ
   */
  public static void validateSetOperations(Select query, Function<Table, Set<String>> columns) {
    DegreeContext context = new DegreeContext(columns == null ? table -> null : columns,
        SubqueryDegreeValidation::staticUnnestWidth);
    JSqlParserSupport.visitExpressions(query, new JSqlParserSupport.StatementExpressionVisitor() {
      private final Deque<CteScope> scopes = new ArrayDeque<>(List.of(CteScope.ROOT));

      @Override
      protected void visitQuery(Select select, Runnable traversal) {
        CteScope scope = enterScope(select, scopes.peek(), context);
        scopes.push(scope);
        try {
          if (select instanceof SetOperationList set) {
            commonSetDegree(set, scope, context);
          }
          traversal.run();
        } finally {
          scopes.pop();
        }
      }

      @Override
      protected void visitWithItem(WithItem<?> item, Runnable traversal) {
        CteScope bodyScope = context.cteBodyScopes.get(item);
        scopes.push(bodyScope != null ? bodyScope : scopes.peek());
        try {
          traversal.run();
        } finally {
          scopes.pop();
        }
      }
    });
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
    visitExpressions(expressions, new DegreeContext(columns, SubqueryDegreeValidation::staticUnnestWidth),
        CteScope.ROOT);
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
   * @param degreeContext
   *          per-pass resolvers and degree caches
   * @param cteScope
   *          visible CTE scope for the expressions
   */
  private static void visitExpressions(List<Expression> expressions, DegreeContext degreeContext, CteScope cteScope) {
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
          visitSelect(any.getSelect(), cteScope, degreeContext);
        } else if (unwrapped instanceof Select nested) {
          visitSelect(nested, cteScope, degreeContext);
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
          requireMatchingDegrees(left, right, degreeContext, cteScope);
          predicand(right, context);
        } else if (in.getRightExpression() instanceof ExpressionList<?> list) {
          for (Expression candidate : list) {
            requireMatchingDegrees(left, candidate, degreeContext, cteScope);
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
        requireMatchingDegrees(between.getLeftExpression(), between.getBetweenExpressionStart(), degreeContext,
            cteScope);
        requireMatchingDegrees(between.getLeftExpression(), between.getBetweenExpressionEnd(), degreeContext, cteScope);
        predicand(between.getLeftExpression(), context);
        predicand(between.getBetweenExpressionStart(), context);
        predicand(between.getBetweenExpressionEnd(), context);
        return null;
      }

      @Override
      public <S> Void visit(AnyComparisonExpression any, S context) {
        requireSingleColumn(any.getSelect(), degreeContext, cteScope);
        visitSelect(any.getSelect(), cteScope, degreeContext);
        return null;
      }

      @Override
      public <S> Void visit(ExistsExpression exists, S context) {
        // EXISTS tests row existence, so any degree is legal; validate the
        // subquery interior without a degree check.
        Expression right = exists.getRightExpression();
        if (right instanceof Select nested) {
          visitSelect(nested, cteScope, degreeContext);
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
            requireArraySingleColumn(nested, degreeContext, cteScope);
            visitSelect(nested, cteScope, degreeContext);
          } else if (parameter != null) {
            parameter.accept(this, context);
          }
        }
        return null;
      }

      @Override
      public <S> Void visit(Select nested, S context) {
        // Every remaining expression position is a scalar subquery.
        requireSingleColumn(nested, degreeContext, cteScope);
        visitSelect(nested, cteScope, degreeContext);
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
          requireMatchingDegrees(binary.getLeftExpression(), binary.getRightExpression(), degreeContext, cteScope);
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
   * @param context
   *          per-pass resolvers and degree caches
   * @param enclosing
   *          CTE scope enclosing the nested query, before its own WITH items
   */
  private static void visitSelect(Select select, CteScope enclosing, DegreeContext context) {
    CteScope scope = enterScope(select, enclosing, context);
    if (select.getWithItemsList() != null) {
      for (WithItem<?> cte : select.getWithItemsList()) {
        if (cte != null && cte.getSelect() != null) {
          visitSelect(cte.getSelect(), cteBodyScope(cte, scope, context), context);
        }
      }
    }
    if (select instanceof ParenthesedSelect nested) {
      visitSelect(nested.getSelect(), scope, context);
    } else if (select instanceof SetOperationList set) {
      commonSetDegree(set, scope, context);
      set.getSelects().forEach(branch -> visitSelect(branch, scope, context));
    } else if (select instanceof Values values) {
      visitExpressions(new ArrayList<>(values.getExpressions()), context, scope);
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
      visitInput(plain.getFromItem(), context, scope);
      if (plain.getJoins() != null) {
        for (Join join : plain.getJoins()) {
          expressions.addAll(join.getOnExpressions());
          visitInput(join.getRightItem(), context, scope);
        }
      }
      visitExpressions(expressions, context, scope);
    }
  }

  /**
   * Visits derived inputs so skipped predicates in nested scopes are checked.
   *
   * @param input
   *          input to inspect, or null
   * @param context
   *          per-pass resolvers and degree caches
   * @param scope
   *          visible CTE scope
   */
  private static void visitInput(FromItem input, DegreeContext context, CteScope scope) {
    if (input instanceof ParenthesedSelect nested) {
      visitSelect(nested, scope, context);
    } else if (input instanceof ParenthesedFromItem group) {
      visitInput(group.getFromItem(), context, scope);
      if (group.getJoins() != null) {
        for (Join join : group.getJoins()) {
          visitExpressions(new ArrayList<>(join.getOnExpressions()), context, scope);
          visitInput(join.getRightItem(), context, scope);
        }
      }
    }
  }

  /**
   * Rejects a known non-scalar degree; unresolved sources retain runtime checks.
   *
   * @param select
   *          subquery whose degree is checked
   * @param context
   *          per-pass resolvers and degree caches
   * @param scope
   *          visible CTE scope
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the degree differs from one
   */
  private static void requireSingleColumn(Select select, DegreeContext context, CteScope scope) {
    Integer count = degree(select, scope, context);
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
   * @param context
   *          per-pass resolvers and degree caches
   * @param scope
   *          visible CTE scope
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the degree differs from one
   */
  private static void requireArraySingleColumn(Select select, DegreeContext context, CteScope scope) {
    Integer count = degree(select, scope, context);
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
   * @param context
   *          per-pass resolvers and degree caches
   * @param scope
   *          visible CTE scope
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for unequal degrees
   */
  private static void requireMatchingDegrees(Expression left, Expression right, DegreeContext context, CteScope scope) {
    Integer expected = operandDegree(left, context, scope);
    Integer actual = operandDegree(right, context, scope);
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
   * @param context
   *          per-pass resolvers and degree caches
   * @param scope
   *          visible CTE scope
   * @return degree, or null for an unresolved wildcard
   */
  private static Integer operandDegree(Expression expression, DegreeContext context, CteScope scope) {
    Expression unwrapped = ExpressionEvaluator.unwrapParenthesis(expression);
    if (unwrapped instanceof AnyComparisonExpression any) {
      return degree(any.getSelect(), scope, context);
    }
    if (unwrapped instanceof Select select) {
      return degree(select, scope, context);
    }
    ExpressionList<?> fields = RowPredicates.fields(unwrapped);
    return fields == null ? 1 : fields.size();
  }

  /**
   * Resolves and caches the output degree of a query per validation pass, keyed
   * by node identity. A query already being resolved (a recursive CTE
   * self-reference) returns null (unknown degree) instead of recursing or falling
   * back to a physical table of the same name; the outer evaluation caches its
   * result once.
   *
   * @param select
   *          query whose degree is needed
   * @param scope
   *          CTE scope enclosing the query, before its own WITH items
   * @param context
   *          per-pass resolvers and degree caches
   * @return cached or computed output degree, or null when unresolved
   */
  private static Integer degree(Select select, CteScope scope, DegreeContext context) {
    if (select == null) {
      return null;
    }
    Optional<Integer> cached = context.degreeCache.get(select);
    if (cached != null) {
      return cached.orElse(null);
    }
    if (!context.resolving.add(select)) {
      context.cycleHits++;
      return null;
    }
    try {
      Integer result = computeDegree(select, scope, context);
      context.degreeCache.put(select, Optional.ofNullable(result));
      return result;
    } finally {
      context.resolving.remove(select);
    }
  }

  /**
   * Computes the degree of a query in its lexical CTE scope, including any local
   * WITH items.
   *
   * @param select
   *          query whose degree is computed
   * @param enclosing
   *          CTE scope enclosing the query
   * @param context
   *          per-pass resolvers and degree caches
   * @return output degree, or null if a wildcard source cannot be resolved
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when a set operation's known branch degrees
   *           differ
   */
  private static Integer computeDegree(Select select, CteScope enclosing, DegreeContext context) {
    CteScope scope = enterScope(select, enclosing, context);
    if (select instanceof ParenthesedSelect nested) {
      return degree(nested.getSelect(), scope, context);
    }
    if (select instanceof SetOperationList set) {
      return commonSetDegree(set, scope, context);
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
        Integer width = inputDegree(plain.getFromItem(), plain.getJoins(), qualifier, context, scope);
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
   * Verifies that the operands of a set operation have the same degree as
   * required by 7.13 &lt;query expression&gt; SR 17 b (CORRESPONDING is not
   * supported), and combines their common degree. Known operand degrees are
   * compared even when another branch's degree cannot be resolved. A branch left
   * unknown solely by a CTE self-reference cycle takes the CTE's common degree
   * (the base branch degree), whereas a branch unknown for another reason (such
   * as an unresolvable source wildcard) keeps the result unknown.
   *
   * @param set
   *          set operation whose branches are checked
   * @param scope
   *          visible CTE scope of the set operation (including its WITH items)
   * @param context
   *          per-pass resolvers and degree caches
   * @return common branch degree, or null when a branch degree is unresolved
   *         independently of a CTE self-reference cycle
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when two known branch degrees differ
   */
  private static Integer commonSetDegree(SetOperationList set, CteScope scope, DegreeContext context) {
    Integer common = null;
    boolean resolved = true;
    for (Select branch : set.getSelects()) {
      int cycleHitsBefore = context.cycleHits;
      int otherUnknownsBefore = context.otherUnknowns;
      Integer branchDegree = degree(branch, scope, context);
      if (branchDegree == null) {
        boolean cycleOnlyUnknown = context.cycleHits > cycleHitsBefore && context.otherUnknowns == otherUnknownsBefore;
        if (!cycleOnlyUnknown) {
          resolved = false;
        }
      } else if (common == null) {
        common = branchDegree;
      } else if (!common.equals(branchDegree)) {
        throw SqlExceptions.syntaxFailure(
            "Set operation components must project the same number of columns: " + common + " versus " + branchDegree);
      }
    }
    return resolved ? common : null;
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
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when a set operation's known branch degrees
   *           differ
   */
  static Integer declaredDegree(Select select, Function<Table, Set<String>> columns) {
    return degree(select, CteScope.ROOT, new DegreeContext(columns, SubqueryDegreeValidation::staticUnnestWidth));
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
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when a set operation's known branch degrees
   *           differ
   */
  static Integer declaredDegree(Select select, Function<Table, Set<String>> columns,
      Function<TableFunction, Integer> unnestWidths) {
    return degree(select, CteScope.ROOT, new DegreeContext(columns, unnestWidths));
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
   * @param context
   *          per-pass resolvers and degree caches
   * @param scope
   *          visible CTE scope
   * @return input degree, zero if the qualifier matches no input, or null for an
   *         unresolved input or NATURAL common names that cannot be resolved
   *         statically
   * @throws IllegalArgumentException
   *           carrying SQLState 42702 when statically known NATURAL common names
   *           are duplicated on either side (7.7 SR 9.a)
   */
  private static Integer inputDegree(FromItem first, List<Join> joins, String qualifier, DegreeContext context,
      CteScope scope) {
    Integer count = sourceDegree(first, qualifier, context, scope);
    if (count == null) {
      return null;
    }
    List<String> leftNames = qualifier == null ? sourceColumnNames(first, null, context, scope) : null;
    if (joins != null) {
      for (Join join : joins) {
        Integer width = sourceDegree(join.getFromItem(), qualifier, context, scope);
        if (width == null) {
          return null;
        }
        count += width;
        if (qualifier == null) {
          List<String> rightNames = sourceColumnNames(join.getFromItem(), null, context, scope);
          if (join.isNatural()) {
            int common = commonColumnCount(leftNames, rightNames);
            if (common < 0) {
              return null;
            }
            count -= common;
          } else if (join.getUsingColumns() != null) {
            count -= join.getUsingColumns().size();
          }
          leftNames = mergedLeftNames(leftNames, rightNames, join);
        }
      }
    }
    return count;
  }

  /**
   * Resolves a source's visible output column names without executing rows, in
   * projection order where known. Derived tables, CTEs, set operations, VALUES,
   * and parenthesized groups are resolved from their select lists and source
   * schemas. Unaliased computed items and unaliased VALUES use the engine's
   * generated names; UNNEST without column aliases has unknown names.
   *
   * @param input
   *          source input
   * @param qualifier
   *          optional source qualifier for qualified wildcards, or null
   * @param context
   *          per-pass resolvers and degree caches
   * @param scope
   *          visible CTE scope
   * @return visible column names in source order, or null when unknown
   */
  private static List<String> sourceColumnNames(FromItem input, String qualifier, DegreeContext context,
      CteScope scope) {
    if (input == null) {
      return List.of();
    }
    if (input instanceof ParenthesedFromItem group && input.getAlias() == null) {
      return joinedColumnNames(group.getFromItem(), group.getJoins(), qualifier, context, scope);
    }
    String name = input.getAlias() != null
        ? input.getAlias().getName()
        : input instanceof Table table ? table.getName() : null;
    if (qualifier != null && !Identifier.of(qualifier).matches(Identifier.of(name))) {
      return List.of();
    }
    if (input.getAlias() != null && input.getAlias().getAliasColumns() != null
        && !input.getAlias().getAliasColumns().isEmpty()) {
      List<String> names = new ArrayList<>();
      input.getAlias().getAliasColumns().forEach(alias -> names.add(alias.name));
      return names;
    }
    if (input instanceof ParenthesedSelect nested) {
      return selectColumnNames(nested, scope, context);
    }
    if (input instanceof Values values) {
      return valuesColumnNames(values);
    }
    if (input instanceof ParenthesedFromItem group) {
      return joinedColumnNames(group.getFromItem(), group.getJoins(), null, context, scope);
    }
    if (input instanceof Table table) {
      WithItem<?> cte = Identifier.of(table.getName()).resolve(scope.visible);
      if (cte != null) {
        if (cte.getWithItemList() != null && !cte.getWithItemList().isEmpty()) {
          List<String> names = new ArrayList<>();
          for (var item : cte.getWithItemList()) {
            names.add(item.toString());
          }
          return names;
        }
        return selectColumnNames(cte.getSelect(), cteBodyScope(cte, scope, context), context);
      }
      Set<String> names = context.columns.apply(table);
      return names == null ? null : new ArrayList<>(names);
    }
    return null;
  }

  /**
   * Resolves and caches the output column names of a SELECT's projection per
   * validation pass, guarding recursive CTE self-references against cycles.
   *
   * @param select
   *          query whose output names are needed
   * @param enclosing
   *          CTE scope enclosing the query, before its own WITH items
   * @param context
   *          per-pass resolvers and degree caches
   * @return output column names, or null when any name cannot be determined
   */
  private static List<String> selectColumnNames(Select select, CteScope enclosing, DegreeContext context) {
    if (select == null) {
      return null;
    }
    Optional<List<String>> cached = context.nameCache.get(select);
    if (cached != null) {
      return cached.orElse(null);
    }
    if (!context.resolvingNames.add(select)) {
      return null;
    }
    try {
      List<String> result = computeColumnNames(select, enclosing, context);
      context.nameCache.put(select, Optional.ofNullable(result));
      return result;
    } finally {
      context.resolvingNames.remove(select);
    }
  }

  /**
   * Computes the names produced by a SELECT's projection for wildcard name
   * expansion, matching {@link #degree} scope handling.
   *
   * @param select
   *          query whose output names are computed
   * @param enclosing
   *          CTE scope enclosing the query
   * @param context
   *          per-pass resolvers and degree caches
   * @return output column names, or null when any name cannot be determined
   */
  private static List<String> computeColumnNames(Select select, CteScope enclosing, DegreeContext context) {
    CteScope scope = enterScope(select, enclosing, context);
    if (select instanceof ParenthesedSelect nested) {
      return selectColumnNames(nested.getSelect(), scope, context);
    }
    if (select instanceof SetOperationList set) {
      return selectColumnNames(set.getSelects().getFirst(), scope, context);
    }
    if (select instanceof Values values) {
      return valuesColumnNames(values);
    }
    if (!(select instanceof PlainSelect plain)) {
      return null;
    }
    List<String> names = new ArrayList<>();
    for (var item : plain.getSelectItems()) {
      Expression expression = item.getExpression();
      if (expression instanceof AllColumns) {
        String qualifier = expression instanceof AllTableColumns all ? all.getTable().getName() : null;
        List<String> wildcard = joinedColumnNames(plain.getFromItem(), plain.getJoins(), qualifier, context, scope);
        if (wildcard == null || qualifier != null && wildcard.isEmpty()) {
          return null;
        }
        names.addAll(wildcard);
      } else if (item.getAlias() != null) {
        names.add(item.getAlias().getName());
      } else if (expression instanceof Column column) {
        names.add(column.getColumnName());
      } else {
        // Same generated label as SqlParser.parseProjectionList.
        names.add(expression.toString());
      }
    }
    return names;
  }

  /**
   * Resolves the default column names of a VALUES constructor without column
   * aliases ({@code column1..columnN}), matching SqlParser's VALUES naming.
   *
   * @param values
   *          VALUES constructor
   * @return generated column names in ordinal order
   */
  private static List<String> valuesColumnNames(Values values) {
    ExpressionList<?> expressions = values.getExpressions();
    if (expressions == null || expressions.isEmpty()) {
      return List.of();
    }
    int width = expressions.getFirst() instanceof ExpressionList<?> row ? row.size() : expressions.size();
    List<String> names = new ArrayList<>(width);
    for (int i = 0; i < width; i++) {
      names.add("column" + (i + 1));
    }
    return names;
  }

  /**
   * Computes visible column names of a joined input for wildcard projections.
   *
   * @param first
   *          first input
   * @param joins
   *          joined inputs, or null
   * @param qualifier
   *          qualifier for the wildcard, or null
   * @param context
   *          per-pass resolvers and degree caches
   * @param scope
   *          visible CTE scope
   * @return visible column names, or null when unknown
   */
  private static List<String> joinedColumnNames(FromItem first, List<Join> joins, String qualifier,
      DegreeContext context, CteScope scope) {
    List<String> left = sourceColumnNames(first, qualifier, context, scope);
    if (left == null) {
      return null;
    }
    if (joins != null) {
      for (Join join : joins) {
        List<String> right = sourceColumnNames(join.getFromItem(), qualifier, context, scope);
        left = qualifier == null ? mergedLeftNames(left, right, join) : concatNames(left, right);
        if (left == null) {
          return null;
        }
      }
    }
    return left;
  }

  /**
   * Concatenates two name lists, or returns null when either is absent.
   *
   * @param left
   *          left names
   * @param right
   *          right names
   * @return concatenated names, or null
   */
  private static List<String> concatNames(List<String> left, List<String> right) {
    if (left == null || right == null) {
      return null;
    }
    List<String> result = new ArrayList<>(left);
    result.addAll(right);
    return result;
  }

  /**
   * Tracks the accumulated visible names after one join step. Natural joins place
   * merged common names first per 7.7 SR 9.h; duplicate common names make static
   * tracking defer (return null) to runtime validation.
   *
   * @param left
   *          left accumulated names
   * @param right
   *          right input names
   * @param join
   *          join introducing the right input
   * @return merged visible names, or null when unknown or deferred
   */
  private static List<String> mergedLeftNames(List<String> left, List<String> right, Join join) {
    if (left == null || right == null) {
      return null;
    }
    if (join.isNatural()) {
      Map<String, Integer> leftCounts = groupCounts(left);
      Map<String, Integer> rightCounts = groupCounts(right);
      List<String> merged = new ArrayList<>();
      for (String name : left) {
        String key = naturalGroupKey(name);
        int rightCount = rightCounts.getOrDefault(key, 0);
        if (rightCount > 0 && leftCounts.get(key) == 1 && rightCount == 1) {
          merged.add(name);
        } else if (rightCount > 0) {
          return null;
        }
      }
      for (String name : left) {
        String key = naturalGroupKey(name);
        if (!rightCounts.containsKey(key)) {
          merged.add(name);
        }
      }
      for (String name : right) {
        if (!leftCounts.containsKey(naturalGroupKey(name))) {
          merged.add(name);
        }
      }
      return merged;
    }
    if (join.getUsingColumns() != null && !join.getUsingColumns().isEmpty()) {
      Set<String> usingKeys = new HashSet<>();
      for (Column column : join.getUsingColumns()) {
        usingKeys.add(naturalGroupKey(column.getColumnName()));
      }
      List<String> merged = new ArrayList<>();
      for (Column column : join.getUsingColumns()) {
        merged.add(column.getColumnName());
      }
      for (String name : left) {
        if (!usingKeys.contains(naturalGroupKey(name))) {
          merged.add(name);
        }
      }
      for (String name : right) {
        if (!usingKeys.contains(naturalGroupKey(name))) {
          merged.add(name);
        }
      }
      return merged;
    }
    return concatNames(left, right);
  }

  /**
   * Counts distinct common names shared by two NATURAL JOIN inputs. A duplicate
   * common name violates 7.7 SR 9.a and is raised immediately as 42702 rather
   * than deferred, so it is reported even when the query reads no rows.
   *
   * @param left
   *          left accumulated names
   * @param right
   *          right input names
   * @return common name count, or -1 when either name list is unknown
   * @throws IllegalArgumentException
   *           carrying SQLState 42702 when a common name is duplicated on either
   *           side
   */
  private static int commonColumnCount(List<String> left, List<String> right) {
    if (left == null || right == null) {
      return -1;
    }
    Map<String, Integer> leftCounts = groupCounts(left);
    Map<String, Integer> rightCounts = groupCounts(right);
    int common = 0;
    for (var entry : leftCounts.entrySet()) {
      Integer rightCount = rightCounts.get(entry.getKey());
      if (rightCount != null) {
        if (entry.getValue() > 1 || rightCount > 1) {
          String duplicate = left.stream().filter(name -> naturalGroupKey(name).equals(entry.getKey())).findFirst()
              .orElse(entry.getKey());
          throw SqlExceptions.ambiguousColumn(duplicate);
        }
        common++;
      }
    }
    return common;
  }

  /**
   * Counts names per quoting-equivalence group.
   *
   * @param names
   *          source names
   * @return map of group key to occurrence count
   */
  private static Map<String, Integer> groupCounts(List<String> names) {
    Map<String, Integer> counts = new HashMap<>();
    for (String name : names) {
      counts.merge(naturalGroupKey(name), 1, Integer::sum);
    }
    return counts;
  }

  /**
   * Computes the column equivalence group key of a SQL column name.
   *
   * @param name
   *          SQL column name, optionally delimited
   * @return equivalence group key
   */
  private static String naturalGroupKey(String name) {
    return ColumnMappingUtil.canonicalGroupKey(Identifier.lookupKey(name));
  }

  /**
   * Resolves one source without reading its rows or evaluating expressions.
   * Unaliased parenthesized groups expose their contained input qualifiers. A
   * UNNEST table function contributes the width {@code context.unnestWidths}
   * resolves for it; its alias columns rename, not add, positions.
   *
   * @param input
   *          source input
   * @param qualifier
   *          requested qualifier, or null
   * @param context
   *          per-pass resolvers and degree caches
   * @param scope
   *          visible CTE scope
   * @return source degree, zero for another qualifier, or null if unknown
   */
  private static Integer sourceDegree(FromItem input, String qualifier, DegreeContext context, CteScope scope) {
    if (input == null) {
      return 0;
    }
    if (input instanceof ParenthesedFromItem group && input.getAlias() == null) {
      return inputDegree(group.getFromItem(), group.getJoins(), qualifier, context, scope);
    }
    String name = input.getAlias() != null
        ? input.getAlias().getName()
        : input instanceof Table table ? table.getName() : null;
    if (qualifier != null && !Identifier.of(qualifier).matches(Identifier.of(name))) {
      return 0;
    }
    if (input instanceof TableFunction tableFunction) {
      Integer width = context.unnestWidths.apply(tableFunction);
      if (width == null) {
        context.otherUnknowns++;
      }
      return width;
    }
    if (input.getAlias() != null && input.getAlias().getAliasColumns() != null
        && !input.getAlias().getAliasColumns().isEmpty()) {
      return input.getAlias().getAliasColumns().size();
    }
    if (input instanceof ParenthesedSelect nested) {
      return degree(nested, scope, context);
    }
    if (input instanceof Values values) {
      return degree(values, scope, context);
    }
    if (input instanceof ParenthesedFromItem group) {
      return inputDegree(group.getFromItem(), group.getJoins(), null, context, scope);
    }
    if (input instanceof Table table) {
      WithItem<?> cte = Identifier.of(table.getName()).resolve(scope.visible);
      if (cte != null) {
        if (cte.getWithItemList() != null && !cte.getWithItemList().isEmpty()) {
          return cte.getWithItemList().size();
        }
        return degree(cte.getSelect(), cteBodyScope(cte, scope, context), context);
      }
      Set<String> names = context.columns.apply(table);
      if (names == null) {
        context.otherUnknowns++;
        return null;
      }
      return names.size();
    }
    context.otherUnknowns++;
    return null;
  }

  /**
   * Resolves the lexical CTE scope of a query per 7.13 SR 3e and SR 3f. In a
   * non-recursive WITH, element i's body sees only prior elements 1..i-1 over the
   * enclosing scope (its own and later names refer to outer CTEs or tables); the
   * main body sees all elements. In a potentially recursive WITH, every element
   * name is visible in every element's body as well as the main body. Element
   * body scopes are registered per {@link WithItem} identity for CTE body
   * lookups.
   *
   * @param select
   *          query entering lexical scope
   * @param enclosing
   *          enclosing lexical scope (never null)
   * @param context
   *          per-pass scope cache and body scope registry
   * @return visible CTE scope for the query body
   */
  private static CteScope enterScope(Select select, CteScope enclosing, DegreeContext context) {
    List<WithItem<?>> withItems = new ArrayList<>();
    if (select.getWithItemsList() != null) {
      for (WithItem<?> item : select.getWithItemsList()) {
        if (item != null && item.getAliasName() != null) {
          withItems.add(item);
        }
      }
    }
    if (withItems.isEmpty()) {
      return enclosing;
    }
    CteScope cached = context.scopeCache.get(select);
    if (cached != null) {
      return cached;
    }
    CteScope result;
    if (JSqlParserSupport.isRecursiveWith(withItems)) {
      Map<Identifier, WithItem<?>> all = new LinkedHashMap<>(enclosing.visible);
      for (WithItem<?> item : withItems) {
        all.put(Identifier.of(item.getAliasName()), item);
      }
      result = new CteScope(Map.copyOf(all));
      for (WithItem<?> item : withItems) {
        context.cteBodyScopes.put(item, result);
      }
    } else {
      Map<Identifier, WithItem<?>> body = new LinkedHashMap<>(enclosing.visible);
      for (WithItem<?> item : withItems) {
        context.cteBodyScopes.put(item, new CteScope(Map.copyOf(body)));
        body.put(Identifier.of(item.getAliasName()), item);
      }
      result = new CteScope(Map.copyOf(body));
    }
    context.scopeCache.put(select, result);
    return result;
  }

  /**
   * Looks up the lexical scope of a CTE's own body from the pass registry.
   *
   * @param cte
   *          CTE declaration
   * @param fallback
   *          scope to use if the declaration was not registered locally
   * @param context
   *          per-pass scope registry
   * @return lexical scope visible inside the CTE body
   */
  private static CteScope cteBodyScope(WithItem<?> cte, CteScope fallback, DegreeContext context) {
    CteScope body = context.cteBodyScopes.get(cte);
    return body != null ? body : fallback;
  }

  /**
   * Visible query names in one lexical query scope.
   */
  private static final class CteScope {
    private static final CteScope ROOT = new CteScope(Map.of());
    private final Map<Identifier, WithItem<?>> visible;

    /**
     * Creates a scope view.
     *
     * @param visible
     *          visible CTE declarations by identifier
     */
    private CteScope(Map<Identifier, WithItem<?>> visible) {
      this.visible = visible;
    }
  }

  /**
   * Per-validation-pass resolvers, identity caches, and recursion guards. All
   * state lives for one pass only and is never shared across threads or passes.
   */
  private static final class DegreeContext {
    private final Function<Table, Set<String>> columns;
    private final Function<TableFunction, Integer> unnestWidths;
    private final Map<Select, Optional<Integer>> degreeCache = new IdentityHashMap<>();
    private final Set<Select> resolving = Collections.newSetFromMap(new IdentityHashMap<>());
    private int cycleHits;
    private int otherUnknowns;
    private final Map<Select, Optional<List<String>>> nameCache = new IdentityHashMap<>();
    private final Set<Select> resolvingNames = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Map<Select, CteScope> scopeCache = new IdentityHashMap<>();
    private final Map<WithItem<?>, CteScope> cteBodyScopes = new IdentityHashMap<>();

    /**
     * Creates a pass context with fixed source and UNNEST resolvers.
     *
     * @param columns
     *          source column resolver
     * @param unnestWidths
     *          UNNEST width resolver
     */
    private DegreeContext(Function<Table, Set<String>> columns, Function<TableFunction, Integer> unnestWidths) {
      this.columns = columns;
      this.unnestWidths = unnestWidths;
    }
  }
}
