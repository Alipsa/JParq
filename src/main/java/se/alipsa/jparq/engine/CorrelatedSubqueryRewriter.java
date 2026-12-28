package se.alipsa.jparq.engine;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import net.sf.jsqlparser.expression.Alias;
import net.sf.jsqlparser.expression.BooleanValue;
import net.sf.jsqlparser.expression.DateValue;
import net.sf.jsqlparser.expression.DoubleValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.TimeValue;
import net.sf.jsqlparser.expression.TimestampValue;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.select.FromItem;
import net.sf.jsqlparser.statement.select.Join;
import net.sf.jsqlparser.statement.select.ParenthesedFromItem;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SelectItem;
import net.sf.jsqlparser.statement.select.SelectVisitor;
import net.sf.jsqlparser.statement.select.SetOperationList;
import net.sf.jsqlparser.statement.select.TableFunction;
import net.sf.jsqlparser.statement.select.WithItem;
import net.sf.jsqlparser.util.deparser.ExpressionDeParser;
import net.sf.jsqlparser.util.deparser.SelectDeParser;

/**
 * Utility that rewrites sub queries containing correlated column references by
 * substituting a literal value or stable typed binding reference supplied by
 * the outer query context.
 */
public final class CorrelatedSubqueryRewriter {

  private CorrelatedSubqueryRewriter() {
  }

  /**
   * Result from attempting to rewrite a correlated sub query.
   *
   * @param sql
   *          the SQL text to execute (possibly unchanged)
   * @param correlated
   *          {@code true} when at least one correlated column was substituted
   * @param correlatedColumns
   *          column names (unqualified) discovered to be correlated with the
   *          outer query
   * @param correlatedReferences
   *          qualified column references that were replaced when rewriting the
   *          sub query
   */
  public record Result(String sql, boolean correlated, Set<String> correlatedColumns,
      Set<QualifiedColumn> correlatedReferences) {
  }

  /**
   * Representation of a column discovered to reference the outer query scope
   * during correlated sub query rewriting.
   *
   * @param qualifier
   *          normalized table qualifier associated with the column
   * @param column
   *          column name referenced from the outer query
   */
  public record QualifiedColumn(String qualifier, String column) {
  }

  /**
   * Rewrite the supplied {@link Select} so that correlated column references
   * (columns qualified with an outer query alias) are replaced with literal
   * values provided by {@code valueResolver}.
   *
   * @param select
   *          the sub query to inspect
   * @param outerQualifiers
   *          names (table or alias) that belong to the outer query scope
   * @param valueResolver
   *          function mapping a column name to the value from the current outer
   *          row
   * @return a {@link Result} describing the rewritten SQL and correlated column
   *         usage
   */
  public static Result rewrite(Select select, Collection<String> outerQualifiers,
      Function<String, Object> valueResolver) {
    Objects.requireNonNull(valueResolver, "valueResolver");
    return rewrite(select, outerQualifiers, (qualifier, column) -> valueResolver.apply(column));
  }

  /**
   * Rewrite the supplied {@link Select} so that correlated column references
   * (columns qualified with an outer query alias) are replaced with literal
   * values provided by {@code valueResolver}.
   *
   * @param select
   *          the sub query to inspect
   * @param outerQualifiers
   *          names (table or alias) that belong to the outer query scope
   * @param valueResolver
   *          function mapping a normalized qualifier and column name to the value
   *          from the current outer row
   * @return a {@link Result} describing the rewritten SQL and correlated column
   *         usage
   */
  public static Result rewrite(Select select, Collection<String> outerQualifiers,
      BiFunction<String, String, Object> valueResolver) {
    return rewrite(select, outerQualifiers, Set.of(), valueResolver);
  }

  /**
   * Rewrite the supplied {@link Select} so that correlated column references are
   * replaced with literal values provided by {@code valueResolver}, including
   * unqualified columns present in the supplied correlation set.
   *
   * @param select
   *          the sub query to inspect
   * @param outerQualifiers
   *          names (table or alias) that belong to the outer query scope
   * @param correlatedColumns
   *          unqualified column names that should be treated as correlated when
   *          encountered in the sub query
   * @param valueResolver
   *          function mapping a normalized qualifier and column name to the value
   *          from the current outer row
   * @return a {@link Result} describing the rewritten SQL and correlated column
   *         usage
   * @deprecated Use the overload accepting local columns to preserve inner-scope
   *             binding of unqualified names.
   */
  @Deprecated(since = "1.4.0")
  public static Result rewrite(Select select, Collection<String> outerQualifiers, Set<String> correlatedColumns,
      BiFunction<String, String, Object> valueResolver) {
    return rewrite(select, outerQualifiers, correlatedColumns, valueResolver, plain -> Set.of());
  }

  /**
   * Rewrites outer references while giving every inner scope's columns priority.
   *
   * @param select
   *          subquery to rewrite
   * @param outerQualifiers
   *          outer table qualifiers
   * @param correlatedColumns
   *          candidate unqualified outer columns
   * @param valueResolver
   *          current outer values
   * @param localColumns
   *          lazy resolver for columns visible in an inner query scope; null
   *          means unknown
   * @return SQL with only references unbound in the inner scopes substituted
   */
  public static Result rewrite(Select select, Collection<String> outerQualifiers, Set<String> correlatedColumns,
      BiFunction<String, String, Object> valueResolver, Function<PlainSelect, Set<String>> localColumns) {
    Objects.requireNonNull(select, "select");
    Objects.requireNonNull(valueResolver, "valueResolver");
    if (outerQualifiers == null || outerQualifiers.isEmpty()) {
      return new Result(select.toString(), false, Set.of(), Set.of());
    }

    Set<String> normalized = outerQualifiers.stream().map(CorrelatedSubqueryRewriter::normalizeIdentifier)
        .filter(Objects::nonNull).collect(Collectors.toUnmodifiableSet());

    Set<String> unqualified = correlatedColumns == null
        ? Set.of()
        : correlatedColumns.stream().filter(Objects::nonNull).map(CorrelatedSubqueryRewriter::normalizeIdentifier)
            .collect(Collectors.toUnmodifiableSet());

    if (normalized.isEmpty()) {
      return new Result(select.toString(), false, Set.of(), Set.of());
    }

    StringBuilder buffer = new StringBuilder();
    AtomicBoolean correlated = new AtomicBoolean(false);
    AtomicInteger bindingCount = new AtomicInteger();
    AtomicBoolean unaliasedBindingItem = new AtomicBoolean(false);
    AtomicInteger expressionSelectDepth = new AtomicInteger();
    Set<String> correlatedColumnRefs = new LinkedHashSet<>();
    Set<QualifiedColumn> correlatedRefs = new LinkedHashSet<>();
    Map<CorrelatedBindings.Reference, OriginalReference> placeholders = new LinkedHashMap<>();

    Deque<Set<String>> localScopes = new ArrayDeque<>();
    Deque<PlainSelect> columnScopes = new ArrayDeque<>();
    Set<String> locallyBound = new LinkedHashSet<>();
    ExpressionDeParser expressionDeParser = new ExpressionDeParser() {
      /**
       * Tracks subqueries nested in expressions so alias restoration stays scoped to
       * visible bodies.
       */
      @Override
      public <S> StringBuilder visit(Select select, S context) {
        expressionSelectDepth.incrementAndGet();
        try {
          return super.visit(select, context);
        } finally {
          expressionSelectDepth.decrementAndGet();
        }
      }

      @Override
      public <S> StringBuilder visit(Column column, S context) {
        RelationQualifiers.restore(column);
        String originalText = column.toString();
        Table table = column.getTable();
        if (inlineQualifiedFromColumnIdentifier(column, originalText)) {
          return getBuilder();
        }
        if (table != null && inlineQualifiedFromTable(column, table, originalText)) {
          return getBuilder();
        }
        if (inlineUnqualifiedColumn(column, originalText)) {
          return getBuilder();
        }
        return super.visit(column, context);
      }

      private boolean inlineQualifiedFromColumnIdentifier(Column column, String originalText) {
        if (column.getTable() != null) {
          return false;
        }
        String colName = column.getColumnName();
        if (colName == null) {
          return false;
        }
        int dot = colName.indexOf('.');
        if (dot <= 0 || dot + 1 >= colName.length()) {
          return false;
        }
        String qualifierPart = colName.substring(0, dot);
        String columnPart = colName.substring(dot + 1);
        String normalizedQualifier = normalizeIdentifier(qualifierPart);
        if (normalizedQualifier == null || !normalized.contains(normalizedQualifier)
            || localScopes.stream().anyMatch(scope -> scope.contains(normalizedQualifier))) {
          return false;
        }
        appendCorrelatedLiteral(normalizedQualifier, columnPart, originalText,
            valueResolver.apply(normalizedQualifier, columnPart));
        return true;
      }

      private boolean inlineQualifiedFromTable(Column column, Table table, String originalText) {
        String candidate = table.getFullyQualifiedName();
        String normalizedCandidate = resolveQualifier(candidate, normalized);
        if (normalizedCandidate == null
            || localScopes.stream().anyMatch(scope -> resolveQualifier(candidate, scope) != null)) {
          return false;
        }
        appendCorrelatedLiteral(normalizedCandidate, column.getColumnName(), originalText,
            valueResolver.apply(normalizedCandidate, column.getColumnName()));
        return true;
      }

      private boolean inlineUnqualifiedColumn(Column column, String originalText) {
        String columnName = column.getColumnName();
        if (column.getTable() != null || unqualified.isEmpty() || columnName == null) {
          return false;
        }
        String normalizedColumn = normalizeIdentifier(columnName);
        if (!unqualified.contains(normalizedColumn)) {
          return false;
        }
        if (columnScopes.stream().anyMatch(scope -> {
          Set<String> names = localColumns.apply(scope);
          return names == null || names.contains(normalizedColumn);
        })) {
          return false;
        }
        appendCorrelatedLiteral(null, columnName, originalText, valueResolver.apply(null, columnName));
        return true;
      }

      private void appendCorrelatedLiteral(String qualifier, String columnName, String originalText,
          Object resolvedValue) {
        final String literal = toSqlLiteral(resolvedValue);
        correlated.set(true);
        bindingCount.incrementAndGet();
        correlatedColumnRefs.add(columnName);
        correlatedRefs.add(new QualifiedColumn(qualifier, columnName));
        if (resolvedValue instanceof CorrelatedBindings.Reference reference) {
          placeholders.put(reference, new OriginalReference(originalText, columnName));
        }
        getBuilder().append(literal);
      }
    };

    SelectDeParser selectDeParser = new SelectDeParser(expressionDeParser, buffer) {
      /**
       * Flags unaliased projections in visible bodies whose text gains a correlated
       * placeholder.
       */
      @Override
      public <S> StringBuilder visit(SelectItem<?> item, S context) {
        // Inlines SelectDeParser's visit body; its mixed SelectItem wildcard
        // signatures make a super.visit call unresolvable from a subclass.
        int before = item.getAlias() == null ? bindingCount.get() : -1;
        item.getExpression().accept(expressionDeParser, context);
        // Items of subqueries nested in expressions are never visited by the
        // alias pass, so only items of visible bodies request the re-parse.
        if (before >= 0 && bindingCount.get() > before && expressionSelectDepth.get() == 0) {
          unaliasedBindingItem.set(true);
        }
        if (item.getAlias() != null) {
          getBuilder().append(item.getAlias().toString());
        }
        return getBuilder();
      }

      /** Visits function arguments instead of appending their unmodified SQL. */
      @Override
      public <S> StringBuilder visit(TableFunction function, S context) {
        if (function.isRowsFrom()) {
          return super.visit(function, context);
        }
        if (function.getPrefix() != null) {
          getBuilder().append(function.getPrefix()).append(' ');
        }
        function.getFunction().accept(expressionDeParser, context);
        if (function.getWithClause() != null) {
          getBuilder().append(" WITH ").append(function.getWithClause());
        }
        if (function.getAlias() != null) {
          getBuilder().append(function.getAlias());
        }
        return getBuilder();
      }

      /** Keeps a group's internal ON scope separate from its exported alias. */
      @Override
      public <S> StringBuilder visit(ParenthesedFromItem group, S context) {
        Set<String> bindings = new LinkedHashSet<>();
        addLocalQualifier(bindings, group.getFromItem());
        if (group.getJoins() != null) {
          group.getJoins().forEach(join -> addLocalQualifier(bindings, join.getFromItem()));
        }
        PlainSelect scope = new PlainSelect();
        scope.setFromItem(group.getFromItem());
        scope.setJoins(group.getJoins());
        if (!columnScopes.isEmpty()) {
          scope.setWithItemsList(columnScopes.peek().getWithItemsList());
        }
        localScopes.push(bindings);
        columnScopes.push(scope);
        locallyBound.addAll(bindings);
        try {
          return super.visit(group, context);
        } finally {
          localScopes.pop();
          columnScopes.pop();
        }
      }

      @Override
      public <S> StringBuilder visit(PlainSelect plain, S context) {
        Set<String> bindings = new LinkedHashSet<>();
        addLocalQualifier(bindings, plain.getFromItem());
        if (plain.getJoins() != null) {
          plain.getJoins().forEach(join -> addLocalQualifier(bindings, join.getRightItem()));
        }
        localScopes.push(bindings);
        columnScopes.push(plain);
        locallyBound.addAll(bindings);
        try {
          return super.visit(plain, context);
        } finally {
          localScopes.pop();
          columnScopes.pop();
        }
      }
    };
    expressionDeParser.setSelectVisitor(selectDeParser);
    expressionDeParser.setBuilder(buffer);
    selectDeParser.setBuilder(buffer);

    select.accept((SelectVisitor<StringBuilder>) selectDeParser, null);

    String sqlText = buffer.toString();
    if (select instanceof ParenthesedSelect) {
      sqlText = "(" + sqlText + ")";
    }
    if (!correlated.get()) {
      // Text fallback has no scope information, so exclude every local binding.
      Set<String> fallbackQualifiers = new LinkedHashSet<>(normalized);
      fallbackQualifiers.removeAll(locallyBound);
      FallbackResult fallback = inlineCorrelatedLiterals(sqlText, fallbackQualifiers, valueResolver, placeholders);
      if (fallback.correlated()) {
        correlated.set(true);
        // Text substitution cannot attribute placeholders to projections.
        unaliasedBindingItem.set(true);
        correlatedColumnRefs.addAll(fallback.columns());
        correlatedRefs.addAll(fallback.references());
        sqlText = fallback.sql();
      }
    }
    if (correlated.get() && sqlText.contains(CorrelatedBindings.FUNCTION_NAME) && unaliasedBindingItem.get()) {
      sqlText = restoreProjectionAliases(sqlText, placeholders);
    }
    return new Result(sqlText, correlated.get(), Set.copyOf(correlatedColumnRefs), Set.copyOf(correlatedRefs));
  }

  /**
   * Restores user-visible labels for projections rewritten with private binding
   * placeholders. An unaliased projection carrying a placeholder would otherwise
   * expose the placeholder text in the executed query's column label; aliasing it
   * keeps the label stable across executions and free of private tokens. Each
   * placeholder is rendered back to the original text of the column it
   * substitutes, so substituted columns keep their original spelling and quoting;
   * the remaining expression text appears as written in the rewritten SQL,
   * including any normalization an earlier pass already applied. Placeholders
   * created by an enclosing rewrite are left alone: their original text is
   * unknown here, and the enclosing rewrite is responsible for any label they
   * surface.
   *
   * @param sql
   *          rewritten SQL containing binding placeholders
   * @param placeholders
   *          original references created by this rewrite, keyed by binding
   * @return SQL with restored projection aliases, or the input when no alias can
   *         be added
   */
  private static String restoreProjectionAliases(String sql,
      Map<CorrelatedBindings.Reference, OriginalReference> placeholders) {
    Statement statement;
    try {
      statement = JSqlParserSupport.parseStatement(sql);
    } catch (Exception exception) {
      return sql;
    }
    if (!(statement instanceof Select select)) {
      return sql;
    }
    return aliasProjections(select, placeholders) ? select.toString() : sql;
  }

  /**
   * Aliases unaliased projections carrying private bindings in one select body
   * and its nested inputs.
   *
   * @param select
   *          select body to inspect
   * @param placeholders
   *          original references created by this rewrite, keyed by binding
   * @return whether any projection alias was added
   */
  private static boolean aliasProjections(Select select,
      Map<CorrelatedBindings.Reference, OriginalReference> placeholders) {
    boolean changed = false;
    // WITH items may attach to any select type, not only plain selects.
    if (select.getWithItemsList() != null) {
      for (WithItem<?> cte : select.getWithItemsList()) {
        changed |= aliasProjections(cte.getSelect(), placeholders);
      }
    }
    if (select instanceof ParenthesedSelect parenthesized) {
      changed |= aliasProjections(parenthesized.getSelect(), placeholders);
    } else if (select instanceof SetOperationList operations) {
      for (Select component : operations.getSelects()) {
        changed |= aliasProjections(component, placeholders);
      }
    } else if (select instanceof PlainSelect plain) {
      for (SelectItem<?> item : plain.getSelectItems()) {
        // The unaliased label is the expression's text, so text detection covers
        // placeholders nested in scalar subqueries as well.
        if (item.getAlias() == null && item.getExpression().toString().contains(CorrelatedBindings.FUNCTION_NAME)) {
          if (item.getExpression() instanceof net.sf.jsqlparser.expression.Function function
              && CorrelatedBindings.matches(function)) {
            // A bare column keeps the column's own name, matching how the engine
            // labels an unaliased column reference; the name carries any quoting.
            OriginalReference reference = placeholders.get(bindingReference(function));
            if (reference != null) {
              item.setAlias(new Alias(reference.column()));
              changed = true;
            }
          } else {
            String label = originalExpression(item.getExpression(), placeholders);
            if (label != null) {
              item.setAlias(new Alias(quotedIdentifier(label)));
              changed = true;
            }
          }
        }
      }
      changed |= aliasFromItem(plain.getFromItem(), placeholders);
      if (plain.getJoins() != null) {
        for (Join join : plain.getJoins()) {
          changed |= aliasFromItem(join.getRightItem(), placeholders);
        }
      }
    }
    return changed;
  }

  /**
   * Walks the nested selects of a FROM input.
   *
   * @param item
   *          FROM input to inspect
   * @param placeholders
   *          original references created by this rewrite, keyed by binding
   * @return whether any projection alias was added
   */
  private static boolean aliasFromItem(FromItem item,
      Map<CorrelatedBindings.Reference, OriginalReference> placeholders) {
    if (item instanceof ParenthesedSelect subquery) {
      return aliasProjections(subquery, placeholders);
    }
    if (item instanceof ParenthesedFromItem group) {
      boolean changed = aliasFromItem(group.getFromItem(), placeholders);
      if (group.getJoins() != null) {
        for (Join join : group.getJoins()) {
          changed |= aliasFromItem(join.getRightItem(), placeholders);
        }
      }
      return changed;
    }
    return false;
  }

  /**
   * Renders an expression with each private binding placeholder replaced by the
   * original text of the column it substitutes; the remaining parts are rendered
   * as written in the rewritten SQL. Nested scalar subqueries deparse through a
   * connected select deparser so placeholders inside them are restored too.
   *
   * @param expression
   *          rewritten expression containing binding placeholders
   * @param placeholders
   *          original references created by this rewrite, keyed by binding
   * @return rendered expression text, or null when the expression carries a
   *         placeholder this rewrite did not create
   */
  private static String originalExpression(Expression expression,
      Map<CorrelatedBindings.Reference, OriginalReference> placeholders) {
    StringBuilder buffer = new StringBuilder();
    AtomicBoolean missing = new AtomicBoolean(false);
    var renderer = new ExpressionDeParser() {
      /** {@inheritDoc} */
      @Override
      public <S> StringBuilder visit(net.sf.jsqlparser.expression.Function function, S context) {
        if (CorrelatedBindings.matches(function)) {
          OriginalReference reference = placeholders.get(bindingReference(function));
          if (reference == null) {
            missing.set(true);
            return getBuilder();
          }
          return getBuilder().append(reference.text());
        }
        return super.visit(function, context);
      }
    };
    renderer.setBuilder(buffer);
    renderer.setSelectVisitor(new SelectDeParser(renderer, buffer));
    expression.accept(renderer, null);
    return missing.get() ? null : buffer.toString();
  }

  /**
   * Identifies the binding a private placeholder reads.
   *
   * @param function
   *          private binding placeholder
   * @return the placeholder's key and slot
   */
  private static CorrelatedBindings.Reference bindingReference(net.sf.jsqlparser.expression.Function function) {
    var parameters = function.getParameters();
    return new CorrelatedBindings.Reference(((StringValue) parameters.get(0)).getValue(),
        ((LongValue) parameters.get(1)).getBigIntegerValue().intValue());
  }

  /**
   * Original text and column label of a substituted correlated reference.
   *
   * @param text
   *          substituted column's original SQL text, including its qualifier
   * @param column
   *          substituted column's name, the label of a bare-column projection
   */
  private record OriginalReference(String text, String column) {
  }

  /**
   * Delimits an arbitrary expression text as a single SQL identifier.
   *
   * @param text
   *          original expression text
   * @return quoted identifier containing the text
   */
  private static String quotedIdentifier(String text) {
    return "\"" + text.replace("\"", "\"\"") + "\"";
  }

  /**
   * Adds the qualifier bound by a FROM item; an alias hides its table name.
   *
   * @param qualifiers
   *          the normalized local bindings
   * @param item
   *          the table or derived input
   */
  private static void addLocalQualifier(Set<String> qualifiers, FromItem item) {
    if (item == null) {
      return;
    }
    if (item instanceof ParenthesedFromItem group && group.getAlias() == null) {
      addLocalQualifier(qualifiers, group.getFromItem());
      if (group.getJoins() != null) {
        group.getJoins().forEach(join -> addLocalQualifier(qualifiers, join.getFromItem()));
      }
      return;
    }
    String name = item.getAlias() != null
        ? item.getAlias().getName()
        : item instanceof Table table ? table.getName() : null;
    String normalized = normalizeIdentifier(name);
    if (normalized != null) {
      qualifiers.add(normalized);
    }
    if (item.getAlias() == null && item instanceof Table table) {
      String full = normalizeIdentifier(table.getFullyQualifiedName());
      if (full != null) {
        qualifiers.add(full);
      }
    }
  }

  /**
   * Resolves a complete qualifier against normalized scope keys without losing
   * schema components or quoted identifier boundaries.
   *
   * @param candidate
   *          full SQL qualifier
   * @param names
   *          normalized visible qualifier keys
   * @return the matching scope key, or null
   */
  private static String resolveQualifier(String candidate, Set<String> names) {
    String exact = normalizeIdentifier(candidate);
    if (names.contains(exact)) {
      return exact;
    }
    for (String name : names) {
      String raw = name.substring(2);
      if (name.startsWith("Q:")) {
        raw = "\"" + raw.replace("\"", "\"\"") + "\"";
      }
      if (RelationQualifiers.matches(candidate, raw)) {
        return name;
      }
    }
    return null;
  }

  private record FallbackResult(String sql, boolean correlated, Set<String> columns, Set<QualifiedColumn> references) {
  }

  private static FallbackResult inlineCorrelatedLiterals(String sql, Set<String> normalizedQualifiers,
      BiFunction<String, String, Object> valueResolver,
      Map<CorrelatedBindings.Reference, OriginalReference> placeholders) {
    if (normalizedQualifiers == null || normalizedQualifiers.isEmpty()) {
      return new FallbackResult(sql, false, Set.of(), Set.of());
    }
    String alternation = normalizedQualifiers.stream().filter(Objects::nonNull)
        .map(CorrelatedSubqueryRewriter::qualifierRegex).collect(Collectors.joining("|"));
    if (alternation.isEmpty()) {
      return new FallbackResult(sql, false, Set.of(), Set.of());
    }
    Pattern pattern = Pattern.compile("\\b(" + alternation + ")\\.([A-Za-z0-9_]+)\\b");
    Matcher matcher = pattern.matcher(sql);
    StringBuffer buf = new StringBuffer();
    boolean matched = false;
    Set<String> columns = new LinkedHashSet<>();
    Set<QualifiedColumn> refs = new LinkedHashSet<>();
    while (matcher.find()) {
      matched = true;
      String originalText = matcher.group(0);
      String qualifier = matcher.group(1);
      String column = matcher.group(2);
      String normalizedQualifier = normalizeIdentifier(qualifier);
      Object value = valueResolver.apply(normalizedQualifier, column);
      final String literal = toSqlLiteral(value);
      columns.add(column);
      refs.add(new QualifiedColumn(normalizedQualifier, column));
      if (value instanceof CorrelatedBindings.Reference reference) {
        placeholders.put(reference, new OriginalReference(originalText, column));
      }
      matcher.appendReplacement(buf, Matcher.quoteReplacement(literal));
    }
    matcher.appendTail(buf);
    return new FallbackResult(buf.toString(), matched, Set.copyOf(columns), Set.copyOf(refs));
  }

  private static String normalizeIdentifier(String text) {
    if (text == null) {
      return null;
    }
    String trimmed = text.trim();
    if (trimmed.isEmpty()) {
      return null;
    }
    if (looksLikeLookupKey(trimmed)) {
      String prefix = trimmed.substring(0, 2).toUpperCase(Locale.ROOT);
      String body = trimmed.substring(2);
      while (looksLikeLookupKey(body)) {
        body = body.substring(2);
      }
      if ("U:".equals(prefix)) {
        return "U:" + body.toLowerCase(Locale.ROOT);
      }
      if ("Q:".equals(prefix)) {
        return "Q:" + body;
      }
      return null;
    }
    return Identifier.lookupKey(trimmed);
  }

  private static boolean looksLikeLookupKey(String value) {
    if (value == null || value.length() < 2) {
      return false;
    }
    char prefix = Character.toUpperCase(value.charAt(0));
    return (prefix == 'U' || prefix == 'Q') && value.charAt(1) == ':';
  }

  private static String qualifierRegex(String normalizedQualifier) {
    if (normalizedQualifier == null || normalizedQualifier.isBlank()) {
      return "";
    }
    if (normalizedQualifier.startsWith("Q:")) {
      return Pattern.quote(normalizedQualifier.substring(2));
    }
    if (normalizedQualifier.startsWith("U:")) {
      return "(?i:" + Pattern.quote(normalizedQualifier.substring(2)) + ")";
    }
    return Pattern.quote(normalizedQualifier);
  }

  private static String toSqlLiteral(Object value) {
    Expression literal = toLiteralExpression(value);
    return literal.toString();
  }

  private static Expression toLiteralExpression(Object value) {
    if (value instanceof CorrelatedBindings.Reference reference) {
      return reference.expression();
    }
    if (value == null) {
      return new NullValue();
    }
    if (value instanceof Boolean bool) {
      return new BooleanValue(Boolean.TRUE.equals(bool) ? "TRUE" : "FALSE");
    }
    if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
      return new LongValue(value.toString());
    }
    if (value instanceof Float || value instanceof Double) {
      // Keep approximate numeric values approximate through the rewrite
      // (#607): Double.toString omits the exponent for magnitudes in
      // [1e-3, 1e7), which would type the inlined literal as an exact decimal
      // literal and change its DOUBLE type. Add an exponent when absent so the
      // value stays an approximate numeric literal; non-finite values have no
      // exponent form and are passed through unchanged.
      double number = ((Number) value).doubleValue();
      String text = value.toString();
      if (Double.isFinite(number) && text.indexOf('e') < 0 && text.indexOf('E') < 0) {
        text = text + "e0";
      }
      return new DoubleValue(text);
    }
    if (value instanceof java.math.BigDecimal bd) {
      return new DoubleValue(bd.toPlainString());
    }
    if (value instanceof java.math.BigInteger bi) {
      return new LongValue(bi.toString());
    }
    if (value instanceof java.sql.Timestamp ts) {
      return new TimestampValue("'" + ts.toString() + "'");
    }
    if (value instanceof java.time.LocalDateTime ldt) {
      return new TimestampValue("'" + ldt.toString() + "'");
    }
    if (value instanceof java.sql.Date date) {
      return new DateValue("'" + date.toString() + "'");
    }
    if (value instanceof java.time.LocalDate ld) {
      return new DateValue("'" + ld.toString() + "'");
    }
    if (value instanceof java.sql.Time time) {
      return new TimeValue("'" + time.toString() + "'");
    }
    if (value instanceof java.time.LocalTime lt) {
      return new TimeValue("'" + lt.toString() + "'");
    }
    String text = value.toString().replace("'", "''");
    return new StringValue("'" + text + "'");
  }
}
