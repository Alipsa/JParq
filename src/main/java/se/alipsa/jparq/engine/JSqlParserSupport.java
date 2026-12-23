package se.alipsa.jparq.engine;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.AnyComparisonExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.ExpressionVisitorAdapter;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.TrimFunction;
import net.sf.jsqlparser.expression.WindowDefinition;
import net.sf.jsqlparser.parser.CCJSqlParser;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.parser.ParseException;
import net.sf.jsqlparser.parser.StringProvider;
import net.sf.jsqlparser.parser.TokenMgrException;
import net.sf.jsqlparser.parser.feature.Feature;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.select.Fetch;
import net.sf.jsqlparser.statement.select.FromItemVisitorAdapter;
import net.sf.jsqlparser.statement.select.Join;
import net.sf.jsqlparser.statement.select.LateralSubSelect;
import net.sf.jsqlparser.statement.select.MySqlProcedureAnalyse;
import net.sf.jsqlparser.statement.select.MySqlSelectIntoClause;
import net.sf.jsqlparser.statement.select.ParenthesedFromItem;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PivotVisitorAdapter;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SelectItem;
import net.sf.jsqlparser.statement.select.SelectItemVisitorAdapter;
import net.sf.jsqlparser.statement.select.SelectVisitor;
import net.sf.jsqlparser.statement.select.SelectVisitorAdapter;
import net.sf.jsqlparser.statement.select.SetOperationList;
import net.sf.jsqlparser.statement.select.TableFunction;
import net.sf.jsqlparser.statement.select.Values;
import net.sf.jsqlparser.statement.select.WithItem;
import se.alipsa.jparq.helper.TemporalEscapeValidation;

/** Shares identifier-aware JSqlParser entry points across query planning. */
public final class JSqlParserSupport {
  /** The clause name reported for a FETCH PERCENT count operand. */
  public static final String FETCH_PERCENT_CLAUSE = "FETCH PERCENT";

  private JSqlParserSupport() {
  }

  /**
   * Reads the clause-level RECURSIVE keyword regardless of which item carries it.
   *
   * @param items
   *          the WITH declarations, possibly null
   * @return whether the WITH clause is potentially recursive
   */
  public static boolean isRecursiveWith(List<WithItem<?>> items) {
    return items != null && items.stream().anyMatch(item -> item != null && item.isRecursive());
  }

  /**
   * Identifies quantified subqueries and array operands, including function calls
   * produced by JSqlParser for ANY, SOME, and ALL.
   *
   * @param expression
   *          comparison operand, or null
   * @return whether the expression is a quantified operand
   */
  public static boolean isQuantifiedOperand(Expression expression) {
    if (expression instanceof AnyComparisonExpression) {
      return true;
    }
    if (expression instanceof Function function) {
      String name = function.getName();
      return "ANY".equalsIgnoreCase(name) || "SOME".equalsIgnoreCase(name) || "ALL".equalsIgnoreCase(name);
    }
    return false;
  }

  /**
   * Visits every clause of a SELECT, naming the WHERE, HAVING, GROUP BY, join ON,
   * ORDER BY, VALUES-row, and table-function-argument contexts through
   * {@link StatementExpressionVisitor#visitClause}, including nested sources,
   * CTEs, table-function arguments, and LIMIT, OFFSET, and FETCH operands.
   *
   * @param statement
   *          parsed SELECT to traverse
   * @param expressions
   *          expression visitor to connect to the SELECT traversal
   */
  public static void visitExpressions(Select statement, StatementExpressionVisitor expressions) {
    FromItemVisitorAdapter<Void> sources = new FromItemVisitorAdapter<>() {
      /** {@inheritDoc} */
      @Override
      public <S> Void visit(Table table, S context) {
        expressions.inspectTable(table);
        return super.visit(table, context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        return select.accept(getSelectVisitor(), context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(LateralSubSelect select, S context) {
        return select.accept(getSelectVisitor(), context);
      }

      /**
       * Routes a FROM-position VALUES through the select visitor, so its rows are
       * visited as a query scope with a named VALUES_ROWS clause rather than by the
       * from-item adapter's bare expression walk.
       *
       * @param values
       *          the VALUES from item
       * @param context
       *          the visitor context
       * @param <S>
       *          the visitor context type
       * @return null
       */
      @Override
      public <S> Void visit(Values values, S context) {
        return values.accept(getSelectVisitor(), context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(ParenthesedFromItem source, S context) {
        super.visit(source, context);
        return visitJoins(source.getJoins(), context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(TableFunction function, S context) {
        expressions.visitClause(StatementExpressionVisitor.Clause.TABLE_FUNCTION, () -> {
          if (function.getFunction() != null) {
            function.getFunction().accept(getExpressionVisitor(), context);
          }
          if (function.getRowsFromFunctions() != null) {
            for (Function rowsFrom : function.getRowsFromFunctions()) {
              if (rowsFrom != null) {
                rowsFrom.accept(getExpressionVisitor(), context);
              }
            }
          }
        });
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visitJoins(Collection<Join> joins, S context) {
        if (joins != null) {
          for (Join join : joins) {
            if (join == null) {
              continue;
            }
            if (join.getFromItem() != null) {
              join.getFromItem().accept(this, context);
            }
            if (join.getUsingColumns() != null) {
              for (Column column : join.getUsingColumns()) {
                if (column != null) {
                  column.accept(getExpressionVisitor(), context);
                }
              }
            }
            if (join.getOnExpressions() != null && !join.getOnExpressions().isEmpty()) {
              expressions.visitClause(StatementExpressionVisitor.Clause.JOIN_ON, () -> {
                for (Expression on : join.getOnExpressions()) {
                  expressions.visitExpression(on, context);
                }
              });
            }
          }
        }
        return null;
      }
    };
    SelectVisitorAdapter<Void> selects = new SelectVisitorAdapter<>(expressions, new PivotVisitorAdapter<>(expressions),
        new SelectItemVisitorAdapter<>(expressions), sources) {
      /**
       * Visits each select item through the select item visitor.
       *
       * @param items
       *          the select items to visit, possibly null
       * @param context
       *          the visitor context
       * @param <S>
       *          the visitor context type
       * @return null
       */
      private <S> Void visitSelectItems(List<SelectItem<?>> items, S context) {
        if (items != null) {
          for (SelectItem<?> item : items) {
            if (item != null) {
              item.accept(getSelectItemVisitor(), context);
            }
          }
        }
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(WithItem<?> item, S context) {
        expressions.visitWithItem(item, () -> super.visit(item, context));
        return null;
      }

      /**
       * Visits the parenthesized select's own clauses, naming its ORDER BY through
       * {@link StatementExpressionVisitor#visitClause}. The clause list mirrors
       * {@code SelectVisitorAdapter.visit(ParenthesedSelect)}; keep the two in sync
       * when JSqlParser adds clauses.
       */
      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        expressions.visitQuery(select, () -> {
          inspectRowCounts(select, expressions);
          visitWithItems(select.getWithItemsList(), context);
          if (select.getSelect() != null) {
            select.getSelect().accept(this, context);
          }
          expressions.visitClause(StatementExpressionVisitor.Clause.ORDER_BY,
              () -> expressions.visitOrderBy(select.getOrderByElements(), context));
          if (select.getPivot() != null) {
            select.getPivot().accept(getPivotVisitor(), context);
          }
          if (select.getUnPivot() != null) {
            select.getUnPivot().accept(getPivotVisitor(), context);
          }
          expressions.visitLimit(select.getLimit(), context);
          if (select.getOffset() != null && select.getOffset().getOffset() != null) {
            expressions.visitExpression(select.getOffset().getOffset(), context);
          }
          if (select.getFetch() != null && select.getFetch().getExpression() != null) {
            expressions.visitExpression(select.getFetch().getExpression(), context);
          }
        });
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(SetOperationList set, S context) {
        expressions.visitQuery(set, () -> {
          inspectRowCounts(set, expressions);
          visitWithItems(set.getWithItemsList(), context);
          super.visit(set, context);
          expressions.visitClause(StatementExpressionVisitor.Clause.ORDER_BY,
              () -> expressions.visitOrderBy(set.getOrderByElements(), context));
          if (set.getOffset() != null) {
            expressions.visitExpression(set.getOffset().getOffset(), context);
          }
          if (set.getFetch() != null) {
            expressions.visitExpression(set.getFetch().getExpression(), context);
          }
          expressions.visitLimit(set.getLimit(), context);
        });
        return null;
      }

      /**
       * Visits every clause of the plain select, naming each clause through
       * {@link StatementExpressionVisitor#visitClause}. The clause list mirrors
       * {@code SelectVisitorAdapter.visit(PlainSelect)}; keep the two in sync when
       * JSqlParser adds clauses.
       */
      @Override
      public <S> Void visit(PlainSelect select, S context) {
        expressions.visitQuery(select, () -> {
          inspectRowCounts(select, expressions);
          visitWithItems(select.getWithItemsList(), context);
          if (select.getDistinct() != null && select.getDistinct().getOnSelectItems() != null) {
            visitSelectItems(select.getDistinct().getOnSelectItems(), context);
          }
          if (select.getTop() != null && select.getTop().getExpression() != null) {
            select.getTop().getExpression().accept(expressions, context);
          }
          visitSelectItems(select.getSelectItems(), context);
          if (select.getMySqlSelectIntoClause() != null) {
            visitMySqlSelectIntoClause(select.getMySqlSelectIntoClause(), expressions, context);
          }
          if (select.getIntoTables() != null) {
            getFromItemVisitor().visitTables(select.getIntoTables(), context);
          }
          if (select.getFromItem() != null) {
            getFromItemVisitor().visitFromItem(select.getFromItem(), context);
          }
          if (select.getJoins() != null) {
            getFromItemVisitor().visitJoins(select.getJoins(), context);
          }
          if (select.getPreWhere() != null) {
            expressions.visitClause(StatementExpressionVisitor.Clause.PREWHERE,
                () -> expressions.visitExpression(select.getPreWhere(), context));
          }
          if (select.getWhere() != null) {
            expressions.visitClause(StatementExpressionVisitor.Clause.WHERE,
                () -> expressions.visitExpression(select.getWhere(), context));
          }
          if (select.getPreferringClause() != null) {
            expressions.visitPreferringClause(select.getPreferringClause(), context);
          }
          if (select.getGroupBy() != null) {
            expressions.visitClause(StatementExpressionVisitor.Clause.GROUP_BY,
                () -> expressions.visit(select.getGroupBy(), context));
          }
          if (select.getHaving() != null) {
            expressions.visitClause(StatementExpressionVisitor.Clause.HAVING,
                () -> expressions.visitExpression(select.getHaving(), context));
          }
          if (select.getQualify() != null) {
            expressions.visitExpression(select.getQualify(), context);
          }
          if (select.getWindowDefinitions() != null) {
            for (WindowDefinition definition : select.getWindowDefinitions()) {
              if (definition != null && definition.getAllExpressions() != null) {
                for (Expression expression : definition.getAllExpressions()) {
                  expressions.visitExpression(expression, context);
                }
              }
            }
          }
          if (select.getPivot() != null) {
            select.getPivot().accept(getPivotVisitor(), context);
          }
          if (select.getUnPivot() != null) {
            select.getUnPivot().accept(getPivotVisitor(), context);
          }
          expressions.visitClause(StatementExpressionVisitor.Clause.ORDER_BY,
              () -> expressions.visitOrderBy(select.getOrderByElements(), context));
          if (select.getOffset() != null && select.getOffset().getOffset() != null) {
            expressions.visitExpression(select.getOffset().getOffset(), context);
          }
          if (select.getMySqlProcedureAnalyse() != null) {
            MySqlProcedureAnalyse analyse = select.getMySqlProcedureAnalyse();
            expressions.visitExpression(analyse.getMaxElements(), context);
            expressions.visitExpression(analyse.getMaxMemory(), context);
          }
          if (select.getFetch() != null && select.getFetch().getExpression() != null) {
            expressions.visitExpression(select.getFetch().getExpression(), context);
          }
          if (select.getIntoTempTable() != null) {
            getFromItemVisitor().visitFromItem(select.getIntoTempTable(), context);
          }
          expressions.visitLimit(select.getLimit(), context);
        });
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(Values values, S context) {
        expressions.visitQuery(values, () -> {
          inspectRowCounts(values, expressions);
          visitWithItems(values.getWithItemsList(), context);
          expressions.visitClause(StatementExpressionVisitor.Clause.VALUES_ROWS,
              () -> expressions.visitExpressions(values.getExpressions(), context));
        });
        return null;
      }
    };
    sources.setSelectVisitor(selects);
    sources.setExpressionVisitor(expressions);
    expressions.setSelectVisitor(selects);
    statement.accept((SelectVisitor<Void>) selects, null);
  }

  /**
   * Reports row-count operands and the FETCH clause itself without changing
   * expression traversal order. A FETCH PERCENT count is reported under its own
   * clause name so a subclass can validate percentage bindings differently from
   * integer row counts.
   *
   * @param select
   *          the query owning the clauses
   * @param expressions
   *          the visitor receiving row-count context
   */
  private static void inspectRowCounts(Select select, StatementExpressionVisitor expressions) {
    if (select.getLimit() != null) {
      expressions.inspectRowCount(select.getLimit().getRowCount(), "LIMIT");
    }
    if (select.getOffset() != null) {
      expressions.inspectRowCount(select.getOffset().getOffset(), "OFFSET");
    }
    if (select.getFetch() != null) {
      expressions.inspectFetch(select.getFetch(), select);
      boolean percent = hasFetchOption(select.getFetch(), "PERCENT");
      expressions.inspectRowCount(select.getFetch().getExpression(), percent ? FETCH_PERCENT_CLAUSE : "FETCH");
    }
  }

  /**
   * Reports whether a FETCH clause carries one of its option keywords. JSqlParser
   * exposes the options as uppercase entries of the fetch parameter list, with
   * {@code WITH TIES} as a single entry.
   *
   * @param fetch
   *          the parsed FETCH clause, never null
   * @param option
   *          the option keyword to look for, such as {@code WITH TIES} or
   *          {@code PERCENT}
   * @return whether the clause carries the option
   */
  static boolean hasFetchOption(Fetch fetch, String option) {
    List<String> parameters = fetch.getFetchParameters();
    return parameters != null && parameters.stream().anyMatch(option::equalsIgnoreCase);
  }

  /**
   * Visits the operands of a MySQL SELECT INTO clause.
   *
   * @param into
   *          the clause to visit, never null
   * @param expressions
   *          the expression visitor receiving the operands
   * @param context
   *          the visitor context
   * @param <S>
   *          the visitor context type
   */
  private static <S> void visitMySqlSelectIntoClause(MySqlSelectIntoClause into, StatementExpressionVisitor expressions,
      S context) {
    expressions.visitExpressions(into.getVariables(), context);
    expressions.visitExpression(into.getFileName(), context);
    expressions.visitExpression(into.getFieldsTerminatedBy(), context);
    expressions.visitExpression(into.getFieldsEnclosedBy(), context);
    expressions.visitExpression(into.getFieldsEscapedBy(), context);
    expressions.visitExpression(into.getLinesStartingBy(), context);
    expressions.visitExpression(into.getLinesTerminatedBy(), context);
  }

  /**
   * Expression visitor that includes named function arguments such as POSITION's
   * IN operands and TRIM's FROM expression, which JSqlParser's default adapter
   * does not traverse. Subclasses retain control over nested query scope
   * boundaries. TRIM operands are visited in source order, skipping omitted trim
   * characters.
   */
  public abstract static class NamedArgumentVisitor extends ExpressionVisitorAdapter<Void> {
    /** Creates a visitor that traverses named and positional function arguments. */
    protected NamedArgumentVisitor() {
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(Function function, S context) {
      if (function.getNamedParameters() != null) {
        for (Expression argument : function.getNamedParameters()) {
          argument.accept(this, context);
        }
      }
      return super.visit(function, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(TrimFunction trim, S context) {
      if (trim.getExpression() != null) {
        trim.getExpression().accept(this, context);
      }
      if (trim.getFromExpression() != null) {
        trim.getFromExpression().accept(this, context);
      }
      return null;
    }

  }

  /**
   * Base visitor for statement expressions that traverses named function
   * arguments and descends into quantified subqueries. Use with
   * {@link #visitExpressions(Select, StatementExpressionVisitor)} to connect
   * nested SELECT traversal automatically.
   */
  public abstract static class StatementExpressionVisitor extends NamedArgumentVisitor {
    /**
     * Names the clauses of a query in which its expressions can appear, so a
     * visitor can distinguish a clause's expressions, for example to reject window
     * functions outside the SELECT list and ORDER BY.
     */
    public enum Clause {
      /** PREWHERE clause expression. */
      PREWHERE,
      /** WHERE clause expression. */
      WHERE,
      /** GROUP BY expressions, including grouping sets. */
      GROUP_BY,
      /** HAVING clause expression. */
      HAVING,
      /** A join ON condition expression. */
      JOIN_ON,
      /** ORDER BY key expressions. */
      ORDER_BY,
      /**
       * VALUES row expressions, which sit outside any query specification's select
       * list.
       */
      VALUES_ROWS,
      /** A table function argument expression in a FROM item. */
      TABLE_FUNCTION
    }

    /** Creates a visitor whose SELECT traversal is connected by the helper. */
    protected StatementExpressionVisitor() {
    }

    /**
     * Traverses a query within its lexical scope. Subclasses may inspect WITH
     * declarations before invoking the body traversal or skip a shadowed scope. A
     * clause is a property of the query that contains it, so a subclass that tracks
     * clause state in {@link #visitClause} must reset that state when entering a
     * nested query here; otherwise the nested query's SELECT list, LIMIT, QUALIFY,
     * and WINDOW definitions would inherit the enclosing clause.
     *
     * @param select
     *          the query being visited
     * @param traversal
     *          the query's default traversal
     */
    protected void visitQuery(Select select, Runnable traversal) {
      traversal.run();
    }

    /**
     * Traverses a WITH item; scope-aware visitors may handle it in visitQuery.
     *
     * @param item
     *          the declaration being visited
     * @param traversal
     *          the declaration's default traversal
     */
    protected void visitWithItem(WithItem<?> item, Runnable traversal) {
      traversal.run();
    }

    /**
     * Inspects a table source, including sources in parenthesized join groups.
     *
     * @param table
     *          the table reference
     */
    protected void inspectTable(Table table) {
      // Subclasses may inspect table references alongside expressions.
    }

    /**
     * Inspects an operand with its row-limiting clause context.
     *
     * @param expression
     *          the row-count operand, possibly null for default FETCH
     * @param clause
     *          the LIMIT, OFFSET, or FETCH clause name
     */
    protected void inspectRowCount(Expression expression, String clause) {
      // Subclasses may collect clause context independently of expression traversal.
    }

    /**
     * Inspects a complete FETCH clause together with the query scope owning it,
     * including the options beside the count expression, so a subclass can validate
     * the clause against its scope for every visited query.
     *
     * @param fetch
     *          the FETCH clause of the visited query
     * @param scope
     *          the query owning the clause, a plain select, parenthesized select,
     *          set operation, or VALUES row list
     */
    protected void inspectFetch(Fetch fetch, Select scope) {
      // Subclasses may inspect FETCH options and their scope independently of count
      // traversal.
    }

    /**
     * Visits the expressions of a single query clause, naming the clause. The
     * default runs the supplied traversal unchanged; a subclass that acts
     * differently per clause, such as one rejecting window functions in a
     * disallowed clause, sets its state around the traversal.
     *
     * @param clause
     *          the clause whose expressions are visited
     * @param traversal
     *          the clause's default traversal
     */
    protected void visitClause(Clause clause, Runnable traversal) {
      traversal.run();
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(Select select, S context) {
      return select.accept(getSelectVisitor(), context);
    }

    /** {@inheritDoc} */
    @Override
    public final <S> Void visit(AnyComparisonExpression comparison, S context) {
      return visit(comparison.getSelect(), context);
    }
  }

  /**
   * Creates a parser that preserves identifiers named after SQL types.
   *
   * @param sql
   *          statement or expression text
   * @return a fresh identifier-aware parser
   */
  public static CCJSqlParser newParser(String sql) {
    return new IdentifierAwareParser(sql);
  }

  /**
   * Parses a statement with a bounded simple-to-complex retry. JDBC temporal
   * escape literals are validated with the JDBC escape shape and strict temporal
   * conversion after a successful parse, because the parser normalizes
   * out-of-range fields and the strict helpers accept more text shapes than the
   * lenient {@code valueOf} parsers reject. When the parser rejects a literal's
   * text, the statement is re-parsed with valid placeholder escape values through
   * the same retry: a successful re-parse confirms the statement syntax and
   * reclassifies the failure as 22007 or 22008, while a failing re-parse reports
   * the syntax error instead, so syntax errors precede temporal data errors.
   *
   * @param sql
   *          statement text
   * @return the parsed statement
   * @throws JSQLParserException
   *           if parsing fails
   * @throws IllegalArgumentException
   *           if a temporal escape literal carries an invalid value, with a cause
   *           carrying SQLState 22007 or 22008
   */
  public static Statement parseStatement(String sql) throws JSQLParserException {
    Statement stmt;
    try (var executor = Executors.newSingleThreadExecutor()) {
      try {
        stmt = parseWithRetry(sql, executor);
      } catch (JSQLParserException failure) {
        if (isTemporalValueFailure(failure, sql)) {
          classifyTemporalValueFailure(sql, failure, executor);
        }
        throw failure;
      }
    }
    TemporalEscapeValidation.validate(sql);
    return stmt;
  }

  /**
   * Parses with the bounded simple-to-complex retry, rethrowing failures that
   * must not be retried: interrupted, timed-out, or cancelled parses, and parses
   * that exceed the configured nesting-depth limit.
   *
   * @param sql
   *          statement text
   * @param executor
   *          the parse executor
   * @return the parsed statement
   * @throws JSQLParserException
   *           if both parse attempts fail
   */
  private static Statement parseWithRetry(String sql, ExecutorService executor) throws JSQLParserException {
    var parser = newParser(sql);
    int allowedDepth = parser.getAsInt(Feature.allowedNestingDepth);
    try {
      return CCJSqlParserUtil.parseStatement(parser.withAllowComplexParsing(false), executor);
    } catch (JSQLParserException failure) {
      if (isRetryBlocked(failure, allowedDepth, sql)) {
        throw failure;
      }
      return CCJSqlParserUtil.parseStatement(newParser(sql).withAllowComplexParsing(true), executor);
    }
  }

  /**
   * Reports whether a parse failure must not be retried with complex parsing.
   *
   * @param failure
   *          the parser failure to inspect
   * @param allowedDepth
   *          the configured nesting-depth limit, negative for unlimited
   * @param sql
   *          the statement text that failed
   * @return whether the retry would repeat the same bounded failure
   */
  private static boolean isRetryBlocked(JSQLParserException failure, int allowedDepth, String sql) {
    Throwable cause = failure.getCause();
    if (cause instanceof InterruptedException || cause instanceof TimeoutException
        || cause instanceof CancellationException) {
      return true;
    }
    return allowedDepth >= 0 && CCJSqlParserUtil.getNestingDepth(sql) > allowedDepth;
  }

  /**
   * Reports whether a parse failure came from a temporal escape value rather than
   * from the statement syntax. The failure's cause chain must carry an
   * {@link IllegalArgumentException}, and the statement must contain a temporal
   * escape literal. The placeholder re-parse in
   * {@link #classifyTemporalValueFailure} then confirms the attribution without
   * relying on the value parser's stack frames.
   *
   * @param failure
   *          the parser failure to inspect
   * @param sql
   *          the statement text that failed
   * @return whether a temporal escape value rejected the literal text
   */
  private static boolean isTemporalValueFailure(JSQLParserException failure, String sql) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof IllegalArgumentException) {
        return TemporalEscapeValidation.hasTemporalEscape(sql);
      }
    }
    return false;
  }

  /**
   * Classifies a parse failure attributed to a temporal escape value. The
   * statement is re-parsed with valid placeholder escape values that retain every
   * token except the literal text, through the same simple-to-complex retry as
   * the main parse. When the re-parse succeeds, the syntax is valid and the
   * escape's strict validation failure is rethrown with the parse failure
   * suppressed. When the re-parse fails, a syntax error elsewhere in the
   * statement precedes the data error, so the caller reports the parse failure
   * instead.
   *
   * @param sql
   *          the statement text that failed
   * @param failure
   *          the parse failure from the lenient parse
   * @param executor
   *          the parse executor for the re-parse
   * @throws IllegalArgumentException
   *           if the syntax is valid and an escape literal fails validation, with
   *           a cause carrying SQLState 22007 or 22008
   */
  private static void classifyTemporalValueFailure(String sql, JSQLParserException failure, ExecutorService executor) {
    try {
      parseWithRetry(TemporalEscapeValidation.withPlaceholderValues(sql), executor);
    } catch (JSQLParserException syntaxError) {
      return;
    }
    try {
      TemporalEscapeValidation.validate(sql);
    } catch (IllegalArgumentException invalid) {
      invalid.addSuppressed(failure);
      throw invalid;
    }
  }

  /**
   * Parses and normalizes a complete scalar expression or condition using the
   * shared identifier lookahead. Normalization also applies to expressions
   * serialized and reparsed during grouping and predicate pushdown. Complex
   * retries honor the configured nesting-depth limit; successful simple parses
   * are not restricted by that retry limit.
   *
   * @param sql
   *          scalar expression or condition text
   * @return the parsed and normalized expression
   * @throws JSQLParserException
   *           if parsing fails or leaves trailing tokens
   */
  public static Expression parseExpression(String sql) throws JSQLParserException {
    try {
      return parseExpression(newParser(sql).withAllowComplexParsing(false));
    } catch (JSQLParserException e) {
      var parser = newParser(sql);
      int allowedDepth = parser.getAsInt(Feature.allowedNestingDepth);
      if (allowedDepth >= 0 && CCJSqlParserUtil.getNestingDepth(sql) > allowedDepth) {
        throw e;
      }
      return parseExpression(parser.withAllowComplexParsing(true));
    }
  }

  /**
   * Parses an expression and verifies that every token was consumed.
   *
   * @param parser
   *          a fresh configured parser
   * @return the parsed and normalized expression
   * @throws JSQLParserException
   *           if parsing fails or leaves trailing tokens
   */
  private static Expression parseExpression(CCJSqlParser parser) throws JSQLParserException {
    try {
      Expression expression = parser.Expression();
      if (parser.getNextToken().kind != CCJSqlParser.EOF) {
        throw new JSQLParserException("Unexpected trailing tokens after expression: " + expression);
      }
      return SqlExpressionNormalizer.normalizeExpression(expression);
    } catch (ParseException | TokenMgrException e) {
      throw new JSQLParserException(e);
    }
  }

  /**
   * Preserves type-named identifiers when no literal follows an implicit cast
   * prefix.
   */
  private static final class IdentifierAwareParser extends CCJSqlParser {
    /**
     * Creates a parser for one SQL statement.
     *
     * @param sql
     *          statement text
     */
    private IdentifierAwareParser(String sql) {
      super(new StringProvider(sql));
    }

    /**
     * Distinguishes an implicit literal cast from an identifier followed by an
     * operator.
     *
     * @return whether a supported literal or precision clause follows the type name
     */
    @Override
    protected boolean isImplicitCastAhead() {
      try {
        if (!super.isImplicitCastAhead()) {
          return false;
        }
        int next = getToken(2).kind;
        return next == S_CHAR_LITERAL || next == S_LONG || next == S_DOUBLE || next == OPENING_BRACKET;
      } catch (TokenMgrException e) {
        return false;
      }
    }
  }

}
