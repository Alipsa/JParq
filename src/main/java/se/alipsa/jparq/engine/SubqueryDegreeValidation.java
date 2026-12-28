package se.alipsa.jparq.engine;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import net.sf.jsqlparser.expression.AnyComparisonExpression;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.RowConstructor;
import net.sf.jsqlparser.expression.operators.relational.Between;
import net.sf.jsqlparser.expression.operators.relational.ExistsExpression;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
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
import net.sf.jsqlparser.statement.select.Values;
import net.sf.jsqlparser.statement.select.WithItem;

/** Validates scalar subquery degrees without executing their rows. */
public final class SubqueryDegreeValidation {
  /** Prevents utility class instantiation. */
  private SubqueryDegreeValidation() {
  }

  /**
   * Checks scalar subquery degrees before filtering, grouping, or an empty
   * projection can skip their evaluation. Covers the select list, WHERE, HAVING,
   * GROUP BY, ORDER BY, and every join ON condition, including the outer-join
   * conditions the parser keeps out of the WHERE clause.
   *
   * @param query
   *          outer query plan
   * @param columns
   *          source column resolver, returning null for unknown sources
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for an invalid scalar subquery degree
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
      @Override
      public <S> Void visit(InExpression in, S context) {
        Expression right = in.getRightExpression();
        boolean rowPredicand = isRowValue(in.getLeftExpression());
        if (right instanceof Select nested && !rowPredicand) {
          // A scalar predicand matches a one-column table subquery; row-value
          // predicands keep their runtime degree rules (issue 388).
          requireSingleColumn(nested, columns, ctes);
        }
        if (in.getLeftExpression() != null) {
          in.getLeftExpression().accept(this, context);
        }
        if (right instanceof Select nested) {
          visitSelect(nested, columns, ctes);
        } else if (right instanceof ExpressionList<?> list) {
          for (Expression element : list) {
            Select nestedElement = rowSubquery(element);
            if (nestedElement != null) {
              if (!rowPredicand) {
                requireSingleColumn(nestedElement, columns, ctes);
              }
              visitSelect(nestedElement, columns, ctes);
            } else if (element != null) {
              element.accept(this, context);
            }
          }
        } else if (right != null) {
          right.accept(this, context);
        }
        return null;
      }

      @Override
      protected <S> Void visitBinaryExpression(BinaryExpression binary, S context) {
        // A subquery opposite a row value is a row subquery (7.15 SR 3,
        // 8.2 SR 1): its degree belongs to runtime row-value evaluation, not
        // the scalar rule (issue 388). The row value itself is still visited.
        Expression left = binary.getLeftExpression();
        Expression right = binary.getRightExpression();
        if (isRowValue(left)) {
          Select nested = rowSubquery(right);
          if (nested != null) {
            left.accept(this, context);
            visitSelect(nested, columns, ctes);
            return null;
          }
        } else if (isRowValue(right)) {
          Select nested = rowSubquery(left);
          if (nested != null) {
            visitSelect(nested, columns, ctes);
            right.accept(this, context);
            return null;
          }
        }
        return super.visitBinaryExpression(binary, context);
      }

      @Override
      public <S> Void visit(Between between, S context) {
        if (isRowValue(between.getLeftExpression())) {
          // Row subqueries between row bounds keep their runtime degree rules
          // (issue 388); visit the bound interiors without a degree check.
          Expression start = between.getBetweenExpressionStart();
          Select startSubquery = rowSubquery(start);
          if (startSubquery != null) {
            visitSelect(startSubquery, columns, ctes);
          } else if (start != null) {
            start.accept(this, context);
          }
          Expression end = between.getBetweenExpressionEnd();
          Select endSubquery = rowSubquery(end);
          if (endSubquery != null) {
            visitSelect(endSubquery, columns, ctes);
          } else if (end != null) {
            end.accept(this, context);
          }
          if (between.getLeftExpression() != null) {
            between.getLeftExpression().accept(this, context);
          }
          return null;
        }
        return super.visit(between, context);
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
   * Identifies row value constructors and parenthesized row lists, whose opposite
   * subquery is a row subquery rather than a scalar one (7.15 SR 3). The parser
   * represents an explicit ROW(...) constructor (7.1 Format) as an ordinary
   * function call in comparison operands, so both shapes count.
   *
   * @param expression
   *          operand to inspect, or null
   * @return whether the operand is a row value
   */
  private static boolean isRowValue(Expression expression) {
    Expression unwrapped = ExpressionEvaluator.unwrapParenthesis(expression);
    return unwrapped instanceof ExpressionList<?> || unwrapped instanceof RowConstructor<?>
        || unwrapped instanceof net.sf.jsqlparser.expression.Function function
            && "ROW".equalsIgnoreCase(function.getName());
  }

  /**
   * Resolves a row subquery opposite a row value: a query primary that the parser
   * may wrap in parentheses or a single-element list (7.13 Format), so
   * {@code ((SELECT a, b))} still denotes one subquery.
   *
   * @param expression
   *          operand to inspect, or null
   * @return the subquery, or null when the operand is not a subquery
   */
  private static Select rowSubquery(Expression expression) {
    Expression unwrapped = ExpressionEvaluator.unwrapParenthesis(expression);
    return unwrapped instanceof Select select ? select : null;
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
    Map<Identifier, WithItem<?>> ctes = declarations(select, inherited);
    if (select instanceof ParenthesedSelect nested) {
      return degree(nested.getSelect(), columns, ctes);
    }
    if (select instanceof SetOperationList set) {
      return degree(set.getSelects().getFirst(), columns, ctes);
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
        Integer width = inputDegree(plain.getFromItem(), plain.getJoins(), qualifier, columns, ctes);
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
   * @return input degree, zero if the qualifier matches no input, or null for an
   *         unresolved input or unsupported NATURAL JOIN
   */
  private static Integer inputDegree(FromItem first, List<Join> joins, String qualifier,
      Function<Table, Set<String>> columns, Map<Identifier, WithItem<?>> ctes) {
    Integer count = sourceDegree(first, qualifier, columns, ctes);
    if (count == null) {
      return null;
    }
    if (joins != null) {
      for (Join join : joins) {
        if (join.isNatural()) {
          return null;
        }
        Integer width = sourceDegree(join.getRightItem(), qualifier, columns, ctes);
        if (width == null) {
          return null;
        }
        count += width;
        if (qualifier == null && join.getUsingColumns() != null) {
          count -= join.getUsingColumns().size();
        }
      }
    }
    return count;
  }

  /**
   * Resolves one source without reading its rows or evaluating expressions.
   * Unaliased parenthesized groups expose their contained input qualifiers.
   *
   * @param input
   *          source input
   * @param qualifier
   *          requested qualifier, or null
   * @param columns
   *          source schema resolver
   * @param ctes
   *          visible CTE declarations
   * @return source degree, zero for another qualifier, or null if unknown
   */
  private static Integer sourceDegree(FromItem input, String qualifier, Function<Table, Set<String>> columns,
      Map<Identifier, WithItem<?>> ctes) {
    if (input == null) {
      return 0;
    }
    if (input instanceof ParenthesedFromItem group && input.getAlias() == null) {
      return inputDegree(group.getFromItem(), group.getJoins(), qualifier, columns, ctes);
    }
    String name = input.getAlias() != null
        ? input.getAlias().getName()
        : input instanceof Table table ? table.getName() : null;
    if (qualifier != null && !Identifier.of(qualifier).matches(Identifier.of(name))) {
      return 0;
    }
    if (input.getAlias() != null && input.getAlias().getAliasColumns() != null
        && !input.getAlias().getAliasColumns().isEmpty()) {
      return input.getAlias().getAliasColumns().size();
    }
    if (input instanceof ParenthesedSelect nested) {
      return degree(nested, columns, ctes);
    }
    if (input instanceof Values values) {
      return degree(values, columns, ctes);
    }
    if (input instanceof ParenthesedFromItem group) {
      return inputDegree(group.getFromItem(), group.getJoins(), null, columns, ctes);
    }
    if (input instanceof Table table) {
      WithItem<?> cte = Identifier.of(table.getName()).resolve(ctes);
      if (cte != null) {
        if (cte.getWithItemList() != null && !cte.getWithItemList().isEmpty()) {
          return cte.getWithItemList().size();
        }
        Map<Identifier, WithItem<?>> preceding = new LinkedHashMap<>(ctes);
        preceding.remove(Identifier.of(cte.getAliasName()));
        return degree(cte.getSelect(), columns, preceding);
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
