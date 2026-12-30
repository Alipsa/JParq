package se.alipsa.jparq.engine;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.function.Function;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.*;
import org.apache.avro.Schema;
import se.alipsa.jparq.JParqConnection;
import se.alipsa.jparq.JParqPreparedStatement;
import se.alipsa.jparq.NumericType;
import se.alipsa.jparq.meta.InformationSchemaColumns;
import se.alipsa.jparq.meta.InformationSchemaTables;

/**
 * Utility for evaluating sub queries using the same {@link JParqConnection} as
 * the parent query.
 */
public final class SubqueryExecutor implements AutoCloseable {

  private final Map<String, PreparedStatement> preparedStatements = new LinkedHashMap<>();
  private final Map<String, ProjectionDeclaration> declarations;
  private final Map<String, Optional<Schema>> temporalDeclarations = new LinkedHashMap<>();
  private final Map<String, List<Schema>> projectionFieldSchemas = new LinkedHashMap<>();
  private final Map<Select, Optional<Schema>> projectionNodes;
  private final Map<Select, Optional<Schema>> projectionResultNodes;
  private final Map<Select, Optional<NumericType>> projectionNumericNodes;
  private final Map<Select, MetadataShape> projectionShapes;
  private final boolean sharedDeclarations;
  private final boolean reuseDeclarationStatements;

  private final ExecutionPlans executionPlans;
  private final JParqConnection connection;
  private final Map<String, SubqueryResult> cache = new ConcurrentHashMap<>();
  private final Map<String, SubqueryResult> existenceCache = new ConcurrentHashMap<>();
  private final StatementFactory statementFactory;
  private final Function<Table, Set<String>> tableColumns;
  private final Function<Table, Schema> tableSchemas;
  private final Function<CorrelatedSubqueryRewriter.QualifiedColumn, Schema> outerSchemas;
  private final Map<PlainSelect, Optional<Set<String>>> scopeColumns = new IdentityHashMap<>();
  private final Map<String, Optional<Set<String>>> sourceColumns = new ConcurrentHashMap<>();
  private final Map<Select, Optional<Integer>> declaredDegrees = new IdentityHashMap<>();
  private final Map<Select, Optional<Integer>> declaredColumnCounts = new IdentityHashMap<>();

  /**
   * Create a new executor bound to the provided connection.
   *
   * @param connection
   *          the active connection
   */
  public SubqueryExecutor(JParqConnection connection) {
    this(connection, null);
  }

  /**
   * Create a new executor bound to the provided connection using a custom
   * statement factory.
   *
   * @param connection
   *          the active connection
   * @param statementFactory
   *          factory used to create prepared statements aware of the caller's
   *          execution context
   */
  public SubqueryExecutor(JParqConnection connection, StatementFactory statementFactory) {
    this(connection, statementFactory, null);
  }

  /**
   * Creates an executor with access to the prepared plan's source schemas.
   *
   * @param connection
   *          active connection
   * @param statementFactory
   *          nested statement factory, or null
   * @param tableColumns
   *          source column resolver returning null for unknown inputs, or null to
   *          resolve physical tables
   */
  public SubqueryExecutor(JParqConnection connection, StatementFactory statementFactory,
      Function<Table, Set<String>> tableColumns) {
    this(connection, statementFactory, tableColumns, new ExecutionPlans());
  }

  /**
   * Creates an executor sharing parsed shapes within one owning execution.
   *
   * @param connection
   *          active connection
   * @param statementFactory
   *          factory using the same execution plans, or null
   * @param tableColumns
   *          source column resolver, or null
   * @param executionPlans
   *          shape cache belonging only to this execution
   */
  public SubqueryExecutor(JParqConnection connection, StatementFactory statementFactory,
      Function<Table, Set<String>> tableColumns, ExecutionPlans executionPlans) {
    this(connection, statementFactory, tableColumns, executionPlans, null);
  }

  /**
   * Creates an executor that resolves correlated outer references against the
   * owning statement's own scope.
   *
   * @param connection
   *          active connection
   * @param statementFactory
   *          factory using the same execution plans, or null
   * @param tableColumns
   *          source column resolver, or null
   * @param executionPlans
   *          shape cache belonging only to this execution
   * @param outerSchemas
   *          resolver mapping outer references to their declared column schemas
   *          in the owning statement's scope, or null when unavailable
   */
  public SubqueryExecutor(JParqConnection connection, StatementFactory statementFactory,
      Function<Table, Set<String>> tableColumns, ExecutionPlans executionPlans,
      Function<CorrelatedSubqueryRewriter.QualifiedColumn, Schema> outerSchemas) {
    this(connection, statementFactory, tableColumns, executionPlans, outerSchemas, null);
  }

  /**
   * Creates an executor sharing a statement's declaration caches, so subquery
   * shapes are prepared for metadata once per statement instead of once per
   * executor. Callers must share one instance only between executors that resolve
   * outer references identically.
   *
   * @param connection
   *          active connection
   * @param statementFactory
   *          factory using the same execution plans, or null
   * @param tableColumns
   *          source column resolver, or null
   * @param executionPlans
   *          shape cache belonging only to this execution
   * @param outerSchemas
   *          resolver mapping outer references to their declared column schemas
   *          in the owning statement's scope, or null when unavailable
   * @param shared
   *          statement-level declaration caches, or null for executor-local
   *          caches
   */
  public SubqueryExecutor(JParqConnection connection, StatementFactory statementFactory,
      Function<Table, Set<String>> tableColumns, ExecutionPlans executionPlans,
      Function<CorrelatedSubqueryRewriter.QualifiedColumn, Schema> outerSchemas, SharedDeclarations shared) {
    this(connection, statementFactory, tableColumns, executionPlans, outerSchemas, shared, true, null);
  }

  /**
   * Creates an executor sharing a statement's declaration caches and choosing
   * whether statements prepared for metadata are kept for row execution. A
   * declaration-only executor never executes rows, so retaining its statements
   * would only hold their materialized inputs until it closes.
   *
   * @param connection
   *          active connection
   * @param statementFactory
   *          factory using the same execution plans, or null
   * @param tableColumns
   *          source column resolver, or null
   * @param executionPlans
   *          shape cache belonging only to this execution
   * @param outerSchemas
   *          resolver mapping outer references to their declared column schemas
   *          in the owning statement's scope, or null when unavailable
   * @param shared
   *          statement-level declaration caches, or null for executor-local
   *          caches
   * @param reuseDeclarationStatements
   *          whether stable statements prepared for metadata are retained so this
   *          executor's row execution reuses them; false for declaration-only
   *          executors
   */
  public SubqueryExecutor(JParqConnection connection, StatementFactory statementFactory,
      Function<Table, Set<String>> tableColumns, ExecutionPlans executionPlans,
      Function<CorrelatedSubqueryRewriter.QualifiedColumn, Schema> outerSchemas, SharedDeclarations shared,
      boolean reuseDeclarationStatements) {
    this(connection, statementFactory, tableColumns, executionPlans, outerSchemas, shared, reuseDeclarationStatements,
        null);
  }

  /**
   * Creates an executor with an optional source schema resolver. The resolver
   * lets the owning statement resolve table references that are visible common
   * table expressions against the materialized CTE results, so row predicates see
   * the declared degree of a CTE column instead of a same-named physical table;
   * return null for names the resolver cannot resolve statically.
   *
   * @param connection
   *          active connection
   * @param statementFactory
   *          factory using the same execution plans, or null
   * @param tableColumns
   *          source column resolver, or null
   * @param executionPlans
   *          shape cache belonging only to this execution
   * @param outerSchemas
   *          resolver mapping outer references to their declared column schemas
   *          in the owning statement's scope, or null when unavailable
   * @param shared
   *          statement-level declaration caches, or null for executor-local
   *          caches
   * @param reuseDeclarationStatements
   *          whether stable statements prepared for metadata are retained so this
   *          executor's row execution reuses them; false for declaration-only
   *          executors
   * @param tableSchemas
   *          source schema resolver preferring visible CTE results, or null to
   *          resolve physical tables directly
   */
  public SubqueryExecutor(JParqConnection connection, StatementFactory statementFactory,
      Function<Table, Set<String>> tableColumns, ExecutionPlans executionPlans,
      Function<CorrelatedSubqueryRewriter.QualifiedColumn, Schema> outerSchemas, SharedDeclarations shared,
      boolean reuseDeclarationStatements, Function<Table, Schema> tableSchemas) {
    this.executionPlans = Objects.requireNonNull(executionPlans, "executionPlans");
    this.connection = Objects.requireNonNull(connection, "connection");
    this.statementFactory = statementFactory;
    this.tableColumns = tableColumns == null ? this::physicalColumns : tableColumns;
    this.tableSchemas = tableSchemas;
    this.outerSchemas = outerSchemas;
    this.sharedDeclarations = shared != null;
    this.reuseDeclarationStatements = reuseDeclarationStatements;
    this.declarations = shared != null ? shared.declarations : new LinkedHashMap<>();
    this.projectionNodes = shared != null ? shared.projectionNodes : new IdentityHashMap<>();
    this.projectionResultNodes = shared != null ? shared.projectionResultNodes : new IdentityHashMap<>();
    this.projectionNumericNodes = shared != null ? shared.projectionNumericNodes : new IdentityHashMap<>();
    this.projectionShapes = shared != null ? shared.projectionShapes : new IdentityHashMap<>();
  }

  /**
   * Declaration caches shared between the executors of one owning statement, so
   * each subquery shape is prepared for metadata once per statement instead of
   * once per executor. Sharing is sound only between executors that resolve outer
   * references identically; statement results, prepared statements, and
   * per-execution scope caches stay executor-local. Closing an executor with
   * shared caches leaves them in place for the remaining executors; the owning
   * statement discards the caches when it closes.
   *
   * <p>
   * All caches are plain {@link LinkedHashMap}s and identity maps accessed only
   * from the owning statement's execution thread.
   * </p>
   */
  public static final class SharedDeclarations {
    private final Map<String, ProjectionDeclaration> declarations = new LinkedHashMap<>();
    private final Map<Select, Optional<Schema>> projectionNodes = new IdentityHashMap<>();
    private final Map<Select, Optional<Schema>> projectionResultNodes = new IdentityHashMap<>();
    private final Map<Select, Optional<NumericType>> projectionNumericNodes = new IdentityHashMap<>();
    private final Map<Select, MetadataShape> projectionShapes = new IdentityHashMap<>();
  }

  /**
   * Execute the supplied {@link Select} and capture all rows eagerly.
   *
   * @param subSelect
   *          the sub select to execute
   * @return the {@link SubqueryResult} containing rows and column labels
   */
  public SubqueryResult execute(Select subSelect) {
    Objects.requireNonNull(subSelect, "subSelect");
    String sql = normalize(subSelect.toString());
    SubqueryResult result = cache.computeIfAbsent(sql, this::runQuery);
    projectionNodes.put(subSelect, Optional.ofNullable(result.projectionSchema()));
    return result;
  }

  /**
   * Resolves and caches a row-predicate subquery's declared degree with this
   * executor's source resolver, the same lookup prepare-time degree validation
   * used, so the runtime keeps a degree check exactly for the candidates
   * validation could not resolve.
   *
   * @param select
   *          subquery whose degree is needed
   * @return output degree, or null when the sources cannot be resolved
   */
  public Integer declaredDegree(Select select) {
    return declaredDegrees
        .computeIfAbsent(select, key -> Optional.ofNullable(SubqueryDegreeValidation.declaredDegree(key, tableColumns)))
        .orElse(null);
  }

  /**
   * Reads and caches a row-predicate value-list candidate's declared column count
   * without running it, so the degree check reports a mismatch even when the
   * candidate's execution fails. The count carries through the subquery - select
   * lists, derived tables, joins, and set operations over UNNEST. A UNNEST array
   * argument binds to the query levels it can see - the level containing the
   * UNNEST, then the candidate's enclosing levels, innermost first - so an alias
   * of a derived table, a sibling set-operation branch, or a same-named outer
   * column cannot misdeclare the width; a name those levels declare as a CTE
   * resolves against the visible materialized result instead of a same-named
   * physical table. Only a reference those levels cannot bind consults this
   * executor's outer scope. A candidate whose degree no static lookup can resolve
   * (an unsupported NATURAL JOIN, an unknown source) keeps the pull path's
   * behavior.
   *
   * @param select
   *          subquery whose column count is needed
   * @return declared column count, or null when only execution reveals it
   */
  public Integer declaredColumnCount(Select select) {
    return declaredColumnCounts.computeIfAbsent(select, key -> {
      Map<TableFunction, QueryLevel> levels = candidateScope(key);
      return Optional.ofNullable(
          SubqueryDegreeValidation.declaredDegree(key, tableColumns, tableFunction -> SubqueryDegreeValidation
              .unnestWidth(tableFunction, column -> scopedColumnSchema(levels, tableFunction, column))));
    }).orElse(null);
  }

  /**
   * Resolves one column reference against the executor's outer scope, the same
   * lookup the correlated binding frame uses, so a UNNEST array argument can
   * resolve its element schema without executing. Only a reference the
   * candidate's query levels cannot bind reaches this lookup; a bound column
   * resolves against its source instead.
   *
   * @param column
   *          column reference inside a UNNEST array argument
   * @return the referenced column's declared schema, or null when unknown
   */
  private Schema outerColumnSchema(Column column) {
    if (outerSchemas == null) {
      return null;
    }
    Table table = column.getTable();
    String qualifier = table == null || table.getName() == null ? null : Identifier.lookupKey(table.getName());
    return outerSchemas.apply(new CorrelatedSubqueryRewriter.QualifiedColumn(qualifier, column.getColumnName()));
  }

  /**
   * Resolves one column of a UNNEST array argument against the query levels the
   * argument can see: the level containing the UNNEST, then the candidate's
   * enclosing levels innermost first, then this executor's outer scope - the same
   * chain the correlated binding frame walks. A reference bound at one of those
   * levels resolves against its source, so a same-named outer column cannot
   * misdeclare the width, and a level that does not declare the reference - an
   * alias of a nested derived table, a sibling set-operation branch, or a CTE
   * body - cannot claim it either. An unqualified reference no known source
   * supplies stays lazy while another input of those levels could supply it,
   * excluding the UNNEST being resolved, whose argument cannot depend on its own
   * output. A local reference whose declared schema is not statically known
   * leaves the width unknown, keeping the candidate's degree check lazy.
   *
   * @param levels
   *          the candidate's query levels keyed by their UNNEST sources
   * @param unnest
   *          the UNNEST source whose array argument references the column
   * @param column
   *          column reference inside a UNNEST array argument
   * @return the referenced column's declared schema, or null when unknown
   */
  private Schema scopedColumnSchema(Map<TableFunction, QueryLevel> levels, TableFunction unnest, Column column) {
    String name = column.getColumnName();
    QueryLevel level = unnest == null ? null : levels.get(unnest);
    if (name == null || level == null) {
      return null;
    }
    Table table = column.getTable();
    if (table != null && table.getName() != null) {
      String qualifier = Identifier.lookupKey(table.getName());
      for (QueryLevel current = level; current != null; current = current.parent) {
        List<SourceInput> sources = current.qualifiers.get(qualifier);
        if (sources != null) {
          return sourceSchema(sources, name, current);
        }
      }
      return outerColumnSchema(column);
    }
    String key = Identifier.lookupKey(name);
    for (QueryLevel current = level; current != null; current = current.parent) {
      for (SourceInput source : current.inputs) {
        Set<String> names = inputColumns(source.input, source.scope).orElse(null);
        if (names != null && names.contains(key)) {
          return sourceSchema(List.of(source), name, current);
        }
      }
    }
    for (QueryLevel current = level; current != null; current = current.parent) {
      for (SourceInput source : current.unknownInputs) {
        if (source.input != unnest) {
          return null;
        }
      }
    }
    return outerColumnSchema(column);
  }

  /**
   * Resolves one column against the single source a local reference binds to: a
   * common table expression the reference's query levels declare or inherit
   * contributes its materialized schema, and only a name no visible CTE declares
   * reads a physical table, so a CTE shadowing a same-named table cannot
   * misdeclare the width. A reference binding to no table, to several tables, or
   * to a CTE whose output schema is not statically known here leaves the width
   * unknown.
   *
   * @param sources
   *          local inputs the reference could bind to
   * @param name
   *          referenced column name
   * @param level
   *          query level the reference binds at, whose enclosing levels within
   *          the candidate declare the CTEs the reference can see
   * @return the column's declared schema, or null when unknown
   */
  private Schema sourceSchema(List<SourceInput> sources, String name, QueryLevel level) {
    List<SourceInput> tables = sources.stream().filter(source -> source.input() instanceof Table).toList();
    if (tables.size() != 1) {
      return null;
    }
    SourceInput source = tables.getFirst();
    Table table = (Table) source.input();
    if (declaresCteInChain(table, level)) {
      // The candidate declares the name itself, shadowing any same-named outer
      // declaration or physical table; its materialized schema is unknown until
      // the candidate executes, keeping the degree check lazy.
      return null;
    }
    Schema schema = tableSchemas == null ? physicalSchema(table) : tableSchemas.apply(table);
    if (schema == null) {
      return null;
    }
    String field = MaterializedNames.lookupIndex(schema).get(Identifier.lookupKey(name));
    if (field == null || field.isEmpty()) {
      return null;
    }
    Schema.Field resolved = schema.getField(field);
    return resolved == null ? null : resolved.schema();
  }

  /**
   * Reads a physical table's schema for an executor without a source resolver,
   * validating the table footer once per call; the owning statement's resolver
   * reuses its validated-table cache instead.
   *
   * @param table
   *          physical table reference
   * @return the table's Avro schema, or null when it cannot be read
   */
  private Schema physicalSchema(Table table) {
    try {
      var location = connection.resolveTable(table.getSchemaName(), table.getName());
      return ParquetTable.validate(location, HadoopConfigurations.create()).schema();
    } catch (SQLException exception) {
      if (QueryCancellation.findCancellation(exception).isPresent()) {
        throw new IllegalStateException("Canceled while resolving subquery column declarations", exception);
      }
      return null;
    }
  }

  /**
   * Checks whether a local table reference names a CTE declared by the
   * reference's own scope or by any level enclosing it within the candidate,
   * since the binding frame inherits a nested scope's CTE declarations the same
   * way it inherits qualifiers.
   *
   * @param table
   *          local table reference
   * @param level
   *          query level the reference binds at
   * @return true when the reference resolves to a CTE visible from that level
   */
  private static boolean declaresCteInChain(Table table, QueryLevel level) {
    for (QueryLevel current = level; current != null; current = current.parent) {
      if (declaresCte(table, current.scope)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Checks whether a local table reference names a CTE declared by its query
   * scope, whose output schema the static lookup does not resolve.
   *
   * @param table
   *          local table reference
   * @param scope
   *          query scope declaring the reference
   * @return true when the reference resolves to a CTE of that scope
   */
  private static boolean declaresCte(Table table, PlainSelect scope) {
    if (scope == null || scope.getWithItemsList() == null) {
      return false;
    }
    Map<Identifier, WithItem<?>> declarations = new LinkedHashMap<>();
    for (var cte : scope.getWithItemsList()) {
      declarations.put(Identifier.of(cte.getAliasName()), cte);
    }
    Identifier name = Identifier.of(table.getName());
    return name != null && name.resolve(declarations) != null;
  }

  /**
   * Snapshots the query levels of one row-predicate candidate, keyed by the
   * UNNEST sources whose array arguments must resolve against them, walking every
   * query scope of the candidate's tree so each UNNEST binds to the levels its
   * own position can see.
   *
   * @param select
   *          candidate subquery whose sources are needed
   * @return the candidate's query levels keyed by their UNNEST sources
   */
  private Map<TableFunction, QueryLevel> candidateScope(Select select) {
    ScopeBuilder builder = new ScopeBuilder();
    builder.walk(select, null);
    return builder.levels;
  }

  /**
   * One FROM input of a row-predicate candidate together with the query scope
   * declaring it.
   *
   * @param input
   *          the FROM input
   * @param scope
   *          query scope declaring the input
   */
  private record SourceInput(FromItem input, PlainSelect scope) {
  }

  /**
   * One query level of a row-predicate candidate: the inputs of its FROM clause,
   * the qualifier keys those inputs bind, the inputs whose column names are
   * unknown, and the level enclosing it within the candidate. Populated while the
   * walk records the level's inputs, read-only afterwards.
   */
  private static final class QueryLevel {

    private final Map<String, List<SourceInput>> qualifiers = new LinkedHashMap<>();
    private final List<SourceInput> inputs = new ArrayList<>();
    private final List<SourceInput> unknownInputs = new ArrayList<>();
    private final QueryLevel parent;
    private final PlainSelect scope;

    /**
     * Creates a level for one query scope.
     *
     * @param plain
     *          query scope the level declares
     * @param parent
     *          level enclosing it within the candidate, or null
     */
    private QueryLevel(PlainSelect plain, QueryLevel parent) {
      this.scope = plain;
      this.parent = parent;
    }

    /**
     * Creates a level for a parenthesized FROM group, whose inputs resolve CTE
     * names through the enclosing level's scope, as the binding frame inherits the
     * group's CTE declarations.
     *
     * @param parent
     *          level enclosing it within the candidate
     */
    private QueryLevel(QueryLevel parent) {
      this.scope = parent == null ? null : parent.scope;
      this.parent = parent;
    }
  }

  /**
   * Accumulates a candidate's query levels while walking its query tree,
   * recording each UNNEST source's level and reusing the executor's per-input
   * column-name resolution.
   */
  private final class ScopeBuilder {

    private final Map<TableFunction, QueryLevel> levels = new IdentityHashMap<>();

    /**
     * Visits one query scope of the candidate tree.
     *
     * @param select
     *          query scope to visit
     * @param parent
     *          level enclosing the visited scope within the candidate, or null
     */
    private void walk(Select select, QueryLevel parent) {
      if (select instanceof ParenthesedSelect nested) {
        walk(nested.getSelect(), parent);
      } else if (select instanceof SetOperationList set) {
        set.getSelects().forEach(branch -> walk(branch, parent));
      } else if (select instanceof PlainSelect plain) {
        QueryLevel level = new QueryLevel(plain, parent);
        input(plain.getFromItem(), level);
        if (plain.getJoins() != null) {
          plain.getJoins().forEach(join -> input(join.getRightItem(), level));
        }
        if (plain.getWithItemsList() != null) {
          plain.getWithItemsList().forEach(cte -> walk(cte.getSelect(), level));
        }
      }
    }

    /**
     * Records one FROM input at its level, the qualifiers it binds, its unknown
     * column names, and its nested scopes.
     *
     * @param item
     *          FROM input to record, possibly null
     * @param level
     *          query level declaring the input
     */
    private void input(FromItem item, QueryLevel level) {
      if (item == null) {
        return;
      }
      SourceInput source = new SourceInput(item, level.scope);
      level.inputs.add(source);
      addQualifier(item, source, level);
      if (inputColumns(item, level.scope).isEmpty()) {
        level.unknownInputs.add(source);
      }
      if (item instanceof TableFunction tableFunction) {
        levels.put(tableFunction, level);
      }
      if (item instanceof ParenthesedSelect derived) {
        walk(derived.getSelect(), level);
      } else if (item instanceof ParenthesedFromItem group) {
        QueryLevel groupLevel = new QueryLevel(level);
        input(group.getFromItem(), groupLevel);
        if (group.getJoins() != null) {
          group.getJoins().forEach(join -> input(join.getRightItem(), groupLevel));
        }
      }
    }

    /**
     * Records the qualifier names one FROM input binds at its level; an unaliased
     * table also binds its fully qualified name.
     *
     * @param item
     *          FROM input whose qualifiers are recorded
     * @param source
     *          the input and its declaring scope
     * @param level
     *          query level declaring the input
     */
    private void addQualifier(FromItem item, SourceInput source, QueryLevel level) {
      String name = item.getAlias() != null
          ? item.getAlias().getName()
          : item instanceof Table table ? table.getName() : null;
      String key = Identifier.lookupKey(name);
      if (key != null) {
        level.qualifiers.computeIfAbsent(key, ignored -> new ArrayList<>()).add(source);
      }
      if (item.getAlias() == null && item instanceof Table table) {
        String full = Identifier.lookupKey(table.getFullyQualifiedName());
        if (full != null && !full.equals(key)) {
          level.qualifiers.computeIfAbsent(full, ignored -> new ArrayList<>()).add(source);
        }
      }
    }
  }

  /**
   * Execute the provided SQL text without caching the result. This is used for
   * correlated subqueries with stable placeholders and per-row binding frames.
   *
   * @param sql
   *          the SQL text to execute
   * @return the {@link SubqueryResult}
   */
  public SubqueryResult executeRaw(String sql) {
    Objects.requireNonNull(sql, "sql");
    return runQuery(normalize(sql));
  }

  /**
   * Checks whether a correlated or uncorrelated subquery returns any rows,
   * without reading its unused projected values.
   *
   * @param select
   *          subquery node
   * @param qualifiers
   *          outer qualifiers
   * @param columns
   *          candidate unqualified outer columns
   * @param context
   *          outer qualifier mappings
   * @param values
   *          current outer values, optionally wrapped in declared temporal
   *          operands
   * @return whether at least one row exists
   */
  public boolean existsCorrelated(Select select, Collection<String> qualifiers, Set<String> columns,
      Map<String, Map<String, String>> context, BiFunction<String, String, Object> values) {
    return !executeCorrelated(select, qualifiers, columns, context, values, true).rows().isEmpty();
  }

  /**
   * Executes a subquery using one analyzed shape and the current typed bindings.
   * Uncorrelated results retain their separate result cache. Each Select node
   * belongs to one lexical outer scope within this execution: qualifiers,
   * columns, and context must remain unchanged across calls; only resolved values
   * vary.
   *
   * @param select
   *          subquery node
   * @param qualifiers
   *          outer qualifiers
   * @param columns
   *          candidate unqualified outer columns
   * @param context
   *          outer qualifier mappings
   * @param values
   *          current outer values, optionally wrapped in declared temporal
   *          operands
   * @return a fresh correlated result or cached uncorrelated result
   */
  public SubqueryResult executeCorrelated(Select select, Collection<String> qualifiers, Set<String> columns,
      Map<String, Map<String, String>> context, BiFunction<String, String, Object> values) {
    return executeCorrelated(select, qualifiers, columns, context, values, false);
  }

  /**
   * Executes a bound shape in value or row-existence mode, keeping their caches
   * separate so an existence probe cannot replace a later scalar result.
   *
   * @param select
   *          subquery node
   * @param qualifiers
   *          outer qualifiers
   * @param columns
   *          candidate outer columns
   * @param context
   *          outer qualifier mappings
   * @param values
   *          current outer values, optionally wrapped in declared temporal
   *          operands
   * @param existenceOnly
   *          whether to stop after the first row without reading columns
   * @return materialized values or a zero-column row-existence result
   */
  private SubqueryResult executeCorrelated(Select select, Collection<String> qualifiers, Set<String> columns,
      Map<String, Map<String, String>> context, BiFunction<String, String, Object> values, boolean existenceOnly) {
    BoundQuery query = executionPlans.correlations.get(select);
    if (query == null) {
      String key = UUID.randomUUID().toString();
      var references = new LinkedHashMap<CorrelatedSubqueryRewriter.QualifiedColumn, Integer>();
      var rewritten = rewrite(select, qualifiers, columns, context, (qualifier, column) -> {
        var reference = new CorrelatedSubqueryRewriter.QualifiedColumn(qualifier, column);
        int index = references.computeIfAbsent(reference, ignored -> references.size());
        return new CorrelatedBindings.Reference(key, index);
      });
      query = new BoundQuery(rewritten.sql(), key, List.copyOf(references.keySet()));
      executionPlans.correlations.put(select, query);
    }
    if (query.references().isEmpty()) {
      if (existenceOnly) {
        String sql = normalize(select.toString());
        return existenceCache.computeIfAbsent(sql, key -> runQuery(key, () -> key, true));
      }
      return execute(select);
    }
    List<Object> bindings = new ArrayList<>(query.references().size());
    List<Schema> schemas = new ArrayList<>(query.references().size());
    for (var reference : query.references()) {
      Object resolved = values.apply(reference.qualifier(), reference.column());
      TemporalOperands.Operand operand = resolved instanceof TemporalOperands.Operand typed
          ? typed
          : new TemporalOperands.Operand(resolved, null);
      bindings.add(operand.value());
      schemas.add(operand.declaration());
    }
    var frame = new CorrelatedBindings(query.key(), bindings, schemas);
    try (frame) {
      var references = query.references();
      SubqueryResult result = runQuery(normalize(query.sql()), () -> {
        var namedBindings = new StringJoiner(", ");
        for (int index = 0; index < bindings.size(); index++) {
          var reference = references.get(index);
          String qualifier = reference.qualifier() == null
              ? ""
              : reference.qualifier().replaceFirst("^[UQ]:", "") + ".";
          namedBindings.add(qualifier + reference.column() + "=" + bindings.get(index));
        }
        return select + " [outer bindings: " + namedBindings + "]";
      }, existenceOnly);
      if (!existenceOnly) {
        projectionNodes.put(select, Optional.ofNullable(result.projectionSchema()));
      }
      return result;
    }
  }

  /**
   * An analyzed query whose outer references occupy stable typed slots.
   *
   * @param sql
   *          stable SQL containing binding placeholders
   * @param key
   *          binding-frame identity
   * @param references
   *          outer references in slot order
   */
  private record BoundQuery(String sql, String key, List<CorrelatedSubqueryRewriter.QualifiedColumn> references) {
  }

  /**
   * Resolves correlations using cached inner-scope columns before outer names.
   *
   * @param select
   *          subquery to rewrite
   * @param qualifiers
   *          outer qualifiers
   * @param columns
   *          candidate unqualified outer names
   * @param context
   *          outer qualifier mappings
   * @param values
   *          values in the current outer row
   * @return rewritten SQL and correlation references
   */
  public CorrelatedSubqueryRewriter.Result rewrite(Select select, Collection<String> qualifiers, Set<String> columns,
      Map<String, Map<String, String>> context, BiFunction<String, String, Object> values) {
    return SubqueryCorrelatedFiltersIsolator.isolate(select, qualifiers, columns, context, values, this::localColumns);
  }

  /**
   * Resolves fixed virtual-table columns without scanning the catalog.
   *
   * @param table
   *          table reference
   * @return raw field names, or null when this is not a supported virtual table
   */
  public static Set<String> virtualColumns(Table table) {
    Schema schema;
    if (InformationSchemaTables.matchesQualifiedName(table.getSchemaName(), table.getName(),
        table.getFullyQualifiedName())) {
      schema = InformationSchemaTables.schema();
    } else if (InformationSchemaColumns.matchesQualifiedName(table.getSchemaName(), table.getName(),
        table.getFullyQualifiedName())) {
      schema = InformationSchemaColumns.schema();
    } else {
      return null;
    }
    return schema.getFields().stream().map(Schema.Field::name).collect(java.util.stream.Collectors.toSet());
  }

  /**
   * Collects normalized names from all local inputs once per query scope.
   *
   * @param select
   *          inner query scope
   * @return columns bound by its FROM inputs, or null if any input is unknown
   */
  private Set<String> localColumns(PlainSelect select) {
    return scopeColumns.computeIfAbsent(select, scope -> joinedColumns(scope.getFromItem(), scope.getJoins(), scope))
        .orElse(null);
  }

  /**
   * Resolves the columns a nested query scope declares through its FROM inputs,
   * so callers can classify references that cross query scope boundaries.
   *
   * @param select
   *          nested query, possibly wrapped in parentheses
   * @return normalized names declared by its FROM inputs, or null when unknown
   */
  public Set<String> scopeColumns(Select select) {
    Select target = select instanceof ParenthesedSelect nested ? nested.getSelect() : select;
    return target instanceof PlainSelect plain ? localColumns(plain) : null;
  }

  /**
   * Combines input names while retaining uncertainty from any join operand.
   *
   * @param first
   *          leading input
   * @param joins
   *          subsequent inputs, or null
   * @param scope
   *          declaring query scope
   * @return known names, or empty when any source is unknown
   */
  private Optional<Set<String>> joinedColumns(FromItem first, List<Join> joins, PlainSelect scope) {
    Optional<Set<String>> initial = inputColumns(first, scope);
    if (initial.isEmpty()) {
      return Optional.empty();
    }
    Set<String> names = new LinkedHashSet<>(initial.orElseThrow());
    if (joins != null) {
      for (Join join : joins) {
        Optional<Set<String>> next = inputColumns(join.getRightItem(), scope);
        if (next.isEmpty()) {
          return Optional.empty();
        }
        names.addAll(next.orElseThrow());
      }
    }
    return Optional.of(Set.copyOf(names));
  }

  /**
   * Finds a source's visible names without executing its predicates.
   *
   * @param input
   *          local FROM input
   * @param scope
   *          query declaring that input
   * @return known normalized names, or empty when the input cannot be resolved
   */
  private Optional<Set<String>> inputColumns(FromItem input, PlainSelect scope) {
    if (input == null) {
      return Optional.of(Set.of());
    }
    if (input.getAlias() != null && input.getAlias().getAliasColumns() != null
        && !input.getAlias().getAliasColumns().isEmpty()) {
      return Optional.of(input.getAlias().getAliasColumns().stream().map(alias -> Identifier.lookupKey(alias.name))
          .collect(java.util.stream.Collectors.toSet()));
    }
    if (input instanceof Table table) {
      if (scope.getWithItemsList() != null) {
        Map<Identifier, WithItem<?>> declarations = new LinkedHashMap<>();
        for (var cte : scope.getWithItemsList()) {
          declarations.put(Identifier.of(cte.getAliasName()), cte);
        }
        Identifier name = Identifier.of(table.getName());
        WithItem<?> declaration = name == null ? null : name.resolve(declarations);
        if (declaration != null) {
          return cteColumns(declaration);
        }
      }
      return sourceColumns.computeIfAbsent(table.getFullyQualifiedName(),
          name -> Optional.ofNullable(tableColumns.apply(table)).map(
              columns -> columns.stream().map(Identifier::lookupKey).collect(java.util.stream.Collectors.toSet())));
    }
    if (input instanceof ParenthesedSelect derived) {
      return outputColumns(derived.getSelect());
    }
    if (input instanceof ParenthesedFromItem group) {
      return joinedColumns(group.getFromItem(), group.getJoins(), scope);
    }
    return Optional.empty();
  }

  /**
   * Resolves explicit CTE column aliases before its projected output names.
   *
   * @param cte
   *          CTE declaration
   * @return known exported names, or empty when its output is unknown
   */
  private Optional<Set<String>> cteColumns(WithItem<?> cte) {
    if (cte.getWithItemList() != null && !cte.getWithItemList().isEmpty()) {
      return Optional.of(cte.getWithItemList().stream().map(item -> Identifier.lookupKey(item.toString()))
          .collect(java.util.stream.Collectors.toSet()));
    }
    return outputColumns(cte.getSelect());
  }

  /**
   * Finds columns exported by a derived query, respecting projection aliases.
   *
   * @param select
   *          derived query
   * @return known output names, or empty when they cannot all be determined
   */
  private Optional<Set<String>> outputColumns(Select select) {
    if (select instanceof ParenthesedSelect nested) {
      return outputColumns(nested.getSelect());
    }
    if (select instanceof SetOperationList set) {
      return outputColumns(set.getSelects().getFirst());
    }
    if (!(select instanceof PlainSelect plain)) {
      return Optional.empty();
    }
    Set<String> names = new LinkedHashSet<>();
    for (var item : plain.getSelectItems()) {
      if (item.getAlias() != null) {
        names.add(Identifier.lookupKey(item.getAlias().getName()));
      } else if (item.getExpression() instanceof Column column) {
        names.add(Identifier.lookupKey(column.getColumnName()));
      } else if (item.getExpression() instanceof AllColumns) {
        Set<String> inputs = localColumns(plain);
        if (inputs == null) {
          return Optional.empty();
        }
        names.addAll(inputs);
      } else {
        names.add(Identifier.lookupKey(item.getExpression().toString()));
      }
    }
    return Optional.of(Set.copyOf(names));
  }

  /**
   * Resolves virtual and physical sources without an injected schema resolver.
   *
   * @param table
   *          source table reference
   * @return source field names, or null when the source cannot be resolved
   */
  private Set<String> physicalColumns(Table table) {
    Set<String> virtual = virtualColumns(table);
    if (virtual != null) {
      return virtual;
    }
    try {
      var location = connection.resolveTable(table.getSchemaName(), table.getName());
      return ParquetTable.validate(location, HadoopConfigurations.create()).schema().getFields().stream()
          .map(Schema.Field::name).collect(java.util.stream.Collectors.toSet());
    } catch (SQLException exception) {
      if (QueryCancellation.findCancellation(exception).isPresent()) {
        throw new IllegalStateException("Canceled while resolving subquery columns", exception);
      }
      return null;
    }
  }

  private SubqueryResult runQuery(String sql) {
    return runQuery(sql, () -> sql, false);
  }

  /**
   * Executes a stable shape with a separate user-facing diagnostic description.
   *
   * @param sql
   *          executable SQL shape
   * @param description
   *          diagnostic text computed only on failure
   * @param existenceOnly
   *          whether to check for a row without accessing projected values
   * @return materialized subquery result
   */
  private SubqueryResult runQuery(String sql, java.util.function.Supplier<String> description, boolean existenceOnly) {
    try {
      PreparedStatement prepared = preparedStatements.get(sql);
      if (prepared == null) {
        prepared = prepareStatement(sql);
        if (prepared instanceof JParqPreparedStatement nested && nested.isReusableSubqueryShape()) {
          preparedStatements.put(sql, prepared);
        }
      }
      // Reusable statements stay cached for later executions of this executor.
      // A statement retained only so row execution reuses its metadata
      // preparation is removed and closed after this single run, so its
      // materialized inputs do not outlive the subquery result.
      boolean cachedReusable = prepared instanceof JParqPreparedStatement nested && nested.isReusableSubqueryShape()
          && preparedStatements.containsKey(sql);
      PreparedStatement perCall = cachedReusable ? null : prepared;
      if (!cachedReusable) {
        preparedStatements.remove(sql, prepared);
      }
      try (perCall; ResultSet rs = prepared.executeQuery()) {
        if (existenceOnly) {
          return new SubqueryResult(List.of(), rs.next() ? List.of(List.of()) : List.of());
        }
        return consume(sql, rs, projectionSchema(sql, prepared), prepared);
      }
    } catch (SQLException | RuntimeException e) {
      // The description may be rewritten SQL carrying private correlated
      // bindings; render it without exposing them.
      throw new IllegalStateException("Failed to execute sub query: " + SqlExceptions.describe(description.get()), e);
    }
  }

  /**
   * Captures a per-call result without retaining a live reader.
   *
   * @param sql
   *          stable executable query shape used to cache field declarations
   * @param rs
   *          nested result owned by the caller
   * @param projectionSchema
   *          first projection declaration resolved in the active inner scope
   * @param prepared
   *          executing statement whose row field declarations are available
   * @return materialized rows, labels, and temporal metadata
   * @throws SQLException
   *           if metadata or iteration fails
   */
  private SubqueryResult consume(String sql, ResultSet rs, Schema projectionSchema, PreparedStatement prepared)
      throws SQLException {
    ResultSetMetaData meta = rs.getMetaData();
    int columnCount = meta.getColumnCount();
    List<String> columnLabels = new ArrayList<>(columnCount);
    for (int i = 1; i <= columnCount; i++) {
      String label = meta.getColumnLabel(i);
      if (label == null || label.isBlank()) {
        label = meta.getColumnName(i);
      }
      columnLabels.add(label);
    }

    List<List<Object>> rows = new ArrayList<>();
    while (rs.next()) {
      List<Object> row = new ArrayList<>(columnCount);
      for (int i = 1; i <= columnCount; i++) {
        row.add(rs.getObject(i));
      }
      rows.add(row);
    }
    List<Schema> fieldSchemas = projectionFieldSchemas.get(sql);
    if (fieldSchemas == null && columnCount > 1 && prepared instanceof ProjectionSchemaProvider nested) {
      fieldSchemas = nested.declaredProjectionSchemas();
      projectionFieldSchemas.put(sql, fieldSchemas);
    }
    return new SubqueryResult(List.copyOf(columnLabels), List.copyOf(rows), projectionSchema,
        fieldSchemas == null ? List.of() : fieldSchemas);
  }

  /**
   * Closes cached statements after their owning result or join is closed.
   *
   * @throws SQLException
   *           if a cached statement cannot be closed
   */
  @Override
  public void close() throws SQLException {
    SQLException failure = null;
    for (PreparedStatement prepared : preparedStatements.values()) {
      try {
        prepared.close();
      } catch (SQLException exception) {
        if (failure == null) {
          failure = exception;
        } else {
          failure.addSuppressed(exception);
        }
      }
    }
    preparedStatements.clear();
    if (!sharedDeclarations) {
      declarations.clear();
      projectionNodes.clear();
      projectionResultNodes.clear();
      projectionNumericNodes.clear();
      projectionShapes.clear();
    }
    temporalDeclarations.clear();
    projectionFieldSchemas.clear();
    cache.clear();
    existenceCache.clear();
    if (failure != null) {
      throw failure;
    }
  }

  /**
   * Resolves a scalar interval or datetime declaration in the subquery's own
   * input scope.
   *
   * @param select
   *          scalar subquery to inspect
   * @return its declared interval or datetime schema, or null if it cannot be
   *         established
   */
  public Schema projectionSchema(Select select) {
    Optional<Schema> cached = projectionNodes.get(select);
    if (cached != null) {
      return cached.orElse(null);
    }
    Schema temporal = declarations(metadataShape(select)).temporal();
    projectionNodes.put(select, Optional.ofNullable(temporal));
    return temporal;
  }

  /**
   * Reads the optional interval or datetime declaration of an executing statement
   * without preparing another, caching the outcome (including unknown) under its
   * SQL.
   *
   * @param sql
   *          stable executable query shape
   * @param prepared
   *          statement in its bound inner scope
   * @return first projection declaration, or null when unknown
   */
  private Schema projectionSchema(String sql, PreparedStatement prepared) {
    Optional<Schema> cached = temporalDeclarations.get(sql);
    if (cached != null) {
      return cached.orElse(null);
    }
    Schema temporal = projectionDeclaration(prepared);
    temporalDeclarations.put(sql, Optional.ofNullable(temporal));
    return temporal;
  }

  /**
   * Resolves a scalar subquery's first projection value schema in the subquery's
   * own input scope, so inner columns are never resolved against an outer query's
   * schema. All declarations share one preparation per metadata shape; executed
   * subqueries never pay for the value schema.
   *
   * @param select
   *          scalar subquery to inspect
   * @return the subquery's first projection schema, or null when it cannot be
   *         established
   */
  public Schema projectionResultSchema(Select select) {
    Optional<Schema> cached = projectionResultNodes.get(select);
    if (cached != null) {
      return cached.orElse(null);
    }
    Schema result = declarations(metadataShape(select)).result();
    projectionResultNodes.put(select, Optional.ofNullable(result));
    return result;
  }

  /**
   * Resolves numeric scalar metadata, retaining decimals without fixed bounds.
   *
   * @param select
   *          independently scoped scalar subquery
   * @return declared numeric type, or null for unknown or nonnumeric projections
   */
  public NumericType projectionNumericType(Select select) {
    Optional<NumericType> cached = projectionNumericNodes.get(select);
    if (cached != null) {
      return cached.orElse(null);
    }
    NumericType numeric = declarations(metadataShape(select)).numeric();
    projectionNumericNodes.put(select, Optional.ofNullable(numeric));
    return numeric;
  }

  /**
   * Temporal, value schema, and numeric declarations of one metadata shape.
   *
   * @param temporal
   *          interval or datetime declaration, or null when unknown
   * @param result
   *          first projection value schema, or null when unknown
   * @param numeric
   *          numeric declaration, including unbounded decimals, or null
   */
  private record ProjectionDeclaration(Schema temporal, Schema result, NumericType numeric) {
  }

  /**
   * Stable executable SQL identifying one subquery's metadata, together with the
   * binding frame needed to prepare placeholder-rewritten correlated shapes.
   * Binding schemas carry the outer references' declared types so common-type
   * projections (COALESCE, CASE) resolve against them.
   *
   * @param sql
   *          stable executable query shape
   * @param bindingKey
   *          binding frame identity, or null when the shape has no placeholders
   * @param bindingSchemas
   *          outer reference declarations in slot order, null when unknown
   */
  private record MetadataShape(String sql, String bindingKey, List<Schema> bindingSchemas) {

    /**
     * Creates a shape without correlated binding placeholders.
     *
     * @param sql
     *          stable executable query shape
     * @return plain metadata shape
     */
    static MetadataShape plain(String sql) {
      return new MetadataShape(sql, null, List.of());
    }
  }

  /**
   * Finds the stable executable SQL identifying one subquery's metadata. A
   * correlated subquery reuses the bound shape that execution prepared, and
   * otherwise outer references are rewritten to binding placeholders so the
   * subquery can be prepared without the outer scope.
   *
   * @param select
   *          scalar subquery to inspect
   * @return stable metadata shape carrying the subquery's own scope
   */
  private MetadataShape metadataShape(Select select) {
    BoundQuery bound = executionPlans.correlations.get(select);
    // An uncorrelated subquery's bound entry carries no placeholders, so its
    // metadata always comes from the plain shared shape; only genuinely
    // correlated subqueries use the per-execution bound shape.
    if (bound != null && !bound.references().isEmpty()) {
      List<Schema> schemas = new ArrayList<>(bound.references().size());
      for (var reference : bound.references()) {
        schemas.add(outerReferenceSchema(reference));
      }
      return new MetadataShape(normalize(bound.sql()), bound.key(), schemas);
    }
    return projectionShapes.computeIfAbsent(select, this::metadataShapeFor);
  }

  /**
   * Rewrites references a subquery cannot bind locally to binding placeholders,
   * keeping the raw SQL when nothing is correlated. The placeholder values are
   * never read: the rewritten statement only supplies projection metadata.
   *
   * @param select
   *          scalar subquery to prepare for metadata
   * @return raw or placeholder-rewritten stable shape
   */
  private MetadataShape metadataShapeFor(Select select) {
    String raw = normalize(select.toString());
    Set<String> qualifiers = new LinkedHashSet<>();
    Set<String> candidates = new LinkedHashSet<>();
    referencedNames(select, qualifiers, candidates);
    if (qualifiers.isEmpty() && candidates.isEmpty()) {
      return MetadataShape.plain(raw);
    }
    String key = UUID.randomUUID().toString();
    var references = new LinkedHashMap<CorrelatedSubqueryRewriter.QualifiedColumn, Integer>();
    // The rewriter ignores candidates bound by an inner scope, so every
    // referenced name may be offered; only genuine outer references rewrite.
    // A sentinel qualifier activates unqualified rewriting when no qualifier
    // is referenced at all.
    Set<String> outer = qualifiers.isEmpty() ? Set.of("jparq_metadata_outer") : qualifiers;
    var rewritten = CorrelatedSubqueryRewriter.rewrite(select, outer, candidates, (qualifier, column) -> {
      var reference = new CorrelatedSubqueryRewriter.QualifiedColumn(qualifier, column);
      int index = references.computeIfAbsent(reference, ignored -> references.size());
      return new CorrelatedBindings.Reference(key, index);
    }, this::localColumns);
    if (!rewritten.correlated()) {
      return MetadataShape.plain(raw);
    }
    List<Schema> schemas = new ArrayList<>(references.size());
    for (int index = 0; index < references.size(); index++) {
      schemas.add(null);
    }
    for (var entry : references.entrySet()) {
      schemas.set(entry.getValue(), outerReferenceSchema(entry.getKey()));
    }
    return new MetadataShape(normalize(rewritten.sql()), key, schemas);
  }

  /**
   * Resolves one outer reference's declared column type through the outer
   * statement's own scope, or null when the owning executor has no outer scope
   * resolver or the reference cannot be resolved there.
   *
   * @param reference
   *          qualified outer column
   * @return the referenced column's declared schema, or null when unknown
   */
  private Schema outerReferenceSchema(CorrelatedSubqueryRewriter.QualifiedColumn reference) {
    return outerSchemas == null ? null : outerSchemas.apply(reference);
  }

  /**
   * Collects normalized qualifier and column names referenced anywhere in a
   * subquery, including nested scopes.
   *
   * @param select
   *          subquery to inspect
   * @param qualifiers
   *          destination for normalized table qualifier names
   * @param columns
   *          destination for normalized unqualified column names
   */
  private static void referencedNames(Select select, Set<String> qualifiers, Set<String> columns) {
    var visitor = new JSqlParserSupport.StatementExpressionVisitor() {
      /** {@inheritDoc} */
      @Override
      public <S> Void visit(Column column, S context) {
        if (!SqlParser.isTimeKeyword(column.getColumnName())) {
          String columnKey = Identifier.lookupKey(column.getColumnName());
          if (columnKey != null) {
            columns.add(columnKey);
          }
          Table table = column.getTable();
          String qualifier = table == null ? null : table.getName();
          String qualifierKey = qualifier == null ? null : Identifier.lookupKey(qualifier);
          if (qualifierKey != null) {
            qualifiers.add(qualifierKey);
          }
        }
        return null;
      }
    };
    JSqlParserSupport.visitExpressions(select, visitor);
  }

  /**
   * Resolves all declarations of one metadata shape from a single preparation,
   * caching the outcome (including unknown) under its SQL. Executing statements
   * read only the interval/datetime declaration through
   * {@link #projectionSchema(String, PreparedStatement)}.
   *
   * @param shape
   *          stable metadata shape
   * @return the combined declaration
   */
  private ProjectionDeclaration declarations(MetadataShape shape) {
    ProjectionDeclaration cached = declarations.get(shape.sql());
    if (cached != null) {
      return cached;
    }
    ProjectionDeclaration read = prepareForDeclaration(shape, SubqueryExecutor::projectionDeclarations);
    if (read == null) {
      read = new ProjectionDeclaration(null, null, null);
    }
    declarations.put(shape.sql(), read);
    return read;
  }

  /**
   * Reads all declarations from a prepared statement without preparing another,
   * so a failed optional lookup cannot discard the remaining declarations.
   *
   * @param prepared
   *          statement whose bindings are active
   * @return the combined declaration
   */
  private static ProjectionDeclaration projectionDeclarations(PreparedStatement prepared) {
    if (!(prepared instanceof JParqPreparedStatement nested)) {
      return new ProjectionDeclaration(null, null, null);
    }
    Schema temporal;
    try {
      temporal = nested.declaredProjectionSchema();
    } catch (SQLException exception) {
      throwIfCanceled(exception);
      temporal = null;
    }
    Schema result;
    try {
      result = nested.firstProjectionSchema();
    } catch (SQLException exception) {
      throwIfCanceled(exception);
      result = null;
    }
    NumericType numeric;
    try {
      numeric = nested.firstProjectionNumericType();
    } catch (SQLException | IllegalArgumentException exception) {
      throwIfCanceled(exception);
      numeric = null;
    }
    return new ProjectionDeclaration(temporal, result, numeric);
  }

  /**
   * Prepares a shape once and reads one declaration from it, installing the
   * shape's binding frame while placeholder-rewritten SQL is prepared and mapping
   * cancellation to an illegal state instead of the unknown fallback. Plain
   * shapes with stable statements keep that statement cached so later row
   * execution of the same shape reuses it instead of preparing a second time.
   *
   * @param shape
   *          stable metadata shape
   * @param reader
   *          declaration to read from the prepared statement
   * @param <T>
   *          declaration type
   * @return the declaration, or null when it cannot be established
   */
  @SuppressWarnings("PMD.UnusedLocalVariable")
  private <T> T prepareForDeclaration(MetadataShape shape, StatementReader<T> reader) {
    if (shape.bindingKey() != null) {
      List<Object> bindings = new ArrayList<>(shape.bindingSchemas().size());
      for (int index = 0; index < shape.bindingSchemas().size(); index++) {
        bindings.add(null);
      }
      try (var frame = new CorrelatedBindings(shape.bindingKey(), bindings, shape.bindingSchemas());
          PreparedStatement prepared = prepareStatement(shape.sql())) {
        return reader.read(prepared);
      } catch (SQLException exception) {
        return declarationFailure(exception);
      }
    }
    try {
      PreparedStatement prepared = preparedStatements.get(shape.sql());
      if (prepared != null) {
        return reader.read(prepared);
      }
      return prepareFreshForDeclaration(shape, reader);
    } catch (SQLException exception) {
      return declarationFailure(exception);
    }
  }

  /**
   * Prepares a shape that no cached statement already covers. Row-executing
   * executors retain every stable shape, not only reusable ones, so an executed
   * non-reusable shape reuses this statement instead of preparing and
   * materializing its inputs a second time; {@link #runQuery} removes and closes
   * such a statement after its single run. A shape that is never executed, for
   * example a CASE branch that is typed but never selected, keeps its statement
   * and materialized inputs until {@link #close()}. Declaration-only executors
   * close each statement after reading.
   *
   * @param shape
   *          stable metadata shape without a cached statement
   * @param reader
   *          declaration to read from the prepared statement
   * @param <T>
   *          declaration type
   * @return the declaration read from the prepared statement
   * @throws SQLException
   *           if the shape cannot be prepared
   */
  private <T> T prepareFreshForDeclaration(MetadataShape shape, StatementReader<T> reader) throws SQLException {
    PreparedStatement prepared = prepareStatement(shape.sql());
    if (reuseDeclarationStatements && prepared instanceof JParqPreparedStatement nested
        && nested.isStableSubqueryShape()) {
      // Retained so row execution of the same shape reuses this statement.
      // runQuery releases a non-reusable statement after its single run; a
      // shape that never runs is released by close().
      preparedStatements.put(shape.sql(), prepared);
      return reader.read(prepared);
    }
    try (prepared) {
      return reader.read(prepared);
    }
  }

  /**
   * Maps a failed declaration lookup to unknown, keeping cancellation fatal.
   *
   * @param exception
   *          failure reading the declaration
   * @param <T>
   *          declaration type
   * @return null, so optional declarations fall back to unknown
   */
  private static <T> T declarationFailure(SQLException exception) {
    throwIfCanceled(exception);
    return null;
  }

  /**
   * Reads the optional interval or datetime declaration without preparing another
   * statement.
   *
   * @param prepared
   *          statement whose bindings are active
   * @return first projection declaration, or null when unknown
   */
  private Schema projectionDeclaration(PreparedStatement prepared) {
    try {
      return prepared instanceof JParqPreparedStatement nested ? nested.declaredProjectionSchema() : null;
    } catch (SQLException exception) {
      throwIfCanceled(exception);
      return null;
    }
  }

  /**
   * Re-throws cancellation as an illegal state so aborts are never swallowed by
   * the unknown-declaration fallback.
   *
   * @param exception
   *          failure to inspect for cancellation
   */
  private static void throwIfCanceled(Throwable exception) {
    if (QueryCancellation.findCancellation(exception).isPresent()) {
      throw new IllegalStateException("Canceled while resolving scalar projection metadata", exception);
    }
  }

  /**
   * Reads one declaration from a prepared statement.
   *
   * @param <T>
   *          declaration type
   */
  @FunctionalInterface
  private interface StatementReader<T> {

    /**
     * Reads the requested declaration.
     *
     * @param prepared
     *          statement in its bound inner scope
     * @return the declaration, or null when unknown
     * @throws SQLException
     *           if the declaration cannot be inspected
     */
    T read(PreparedStatement prepared) throws SQLException;
  }

  /**
   * Binds a LATERAL query using preceding columns and each nested input scope.
   *
   * @param reference
   *          the LATERAL table reference
   * @param qualifiers
   *          preceding visible qualifiers
   * @param columns
   *          candidate unqualified preceding columns
   * @return stable SQL and binding slots
   * @throws SQLException
   *           if parsing fails
   */
  public LateralQuery lateral(SqlParser.TableReference reference, Collection<String> qualifiers, Set<String> columns)
      throws SQLException {
    return executionPlans.lateral(reference, qualifiers, columns, this::localColumns);
  }

  private PreparedStatement prepareStatement(String sql) throws SQLException {
    if (statementFactory != null) {
      return statementFactory.prepare(sql);
    }
    return connection.prepareStatement(sql);
  }

  private static String normalize(String sql) {
    String trimmed = sql.trim();
    if (trimmed.startsWith("(") && trimmed.endsWith(")")) {
      return trimmed.substring(1, trimmed.length() - 1);
    }
    return trimmed;
  }

  /**
   * Parsed and schema-validated shapes owned by one nested execution tree. No
   * rows, readers, statements, cancellation state, or CTE results are cached.
   */
  public static final class ExecutionPlans {
    private final Map<String, ExecutionPlans> children = new LinkedHashMap<>();
    private final Map<JParqConnection.TableLocation, ParquetTable> tables = new LinkedHashMap<>();
    private final Map<Select, BoundQuery> correlations = new IdentityHashMap<>();
    private final Map<SqlParser.TableReference, LateralQuery> laterals = new IdentityHashMap<>();
    private final boolean skipIntervalOperands;
    private SqlParser.Query query;

    /** Creates an empty execution-local shape cache. */
    public ExecutionPlans() {
      this(null, false);
    }

    /**
     * Reuses immutable physical schemas already validated during preparation.
     *
     * @param validatedTables
     *          prepared-plan table declarations
     */
    public ExecutionPlans(Map<JParqConnection.TableLocation, ParquetTable> validatedTables) {
      this(validatedTables, false);
    }

    /**
     * Reuses immutable physical schemas already validated during preparation and
     * carries the interval operand validation state of the owning execution.
     *
     * @param validatedTables
     *          prepared-plan table declarations, or null
     * @param skipIntervalOperands
     *          whether interval operand validation already ran on the
     *          pre-parameter-substitution SQL of every shape in this tree
     */
    public ExecutionPlans(Map<JParqConnection.TableLocation, ParquetTable> validatedTables,
        boolean skipIntervalOperands) {
      if (validatedTables != null) {
        tables.putAll(validatedTables);
      }
      this.skipIntervalOperands = skipIntervalOperands;
    }

    /**
     * Obtains a child shape scoped to its declaring query and SQL text.
     *
     * @param sql
     *          stable nested SQL
     * @return the child cache
     */
    public ExecutionPlans child(String sql) {
      return children.computeIfAbsent(sql, ignored -> new ExecutionPlans(tables, skipIntervalOperands));
    }

    /**
     * Reuses one binding identity and rewritten SQL per lexical LATERAL input.
     * Values and schemas remain owned by each current materialization.
     *
     * @param reference
     *          parsed LATERAL input in this query shape
     * @param qualifiers
     *          preceding table qualifiers
     * @return stable binding slots and SQL for this input
     * @throws SQLException
     *           if the LATERAL query cannot be parsed
     */
    public LateralQuery lateral(SqlParser.TableReference reference, Collection<String> qualifiers) throws SQLException {
      return lateral(reference, qualifiers, Set.of(), plain -> Set.of());
    }

    /**
     * Rewrites qualified and unqualified references with lexical input scopes.
     *
     * @param reference
     *          declaring LATERAL input
     * @param qualifiers
     *          preceding qualifier names
     * @param columns
     *          candidate outer columns
     * @param localColumns
     *          nested input column resolver
     * @return cached query shape and binding slots
     * @throws SQLException
     *           if parsing fails
     */
    private LateralQuery lateral(SqlParser.TableReference reference, Collection<String> qualifiers, Set<String> columns,
        Function<PlainSelect, Set<String>> localColumns) throws SQLException {
      LateralQuery cached = laterals.get(reference);
      if (cached != null) {
        return cached;
      }
      Select parsed;
      try {
        parsed = (Select) JSqlParserSupport.parseStatement(reference.subquerySql());
      } catch (Exception exception) {
        throw new SQLException("Failed to parse LATERAL subquery", exception);
      }
      String key = UUID.randomUUID().toString();
      var references = new LinkedHashMap<CorrelatedSubqueryRewriter.QualifiedColumn, Integer>();
      var rewritten = CorrelatedSubqueryRewriter.rewrite(parsed, qualifiers, columns, (qualifier, column) -> {
        var outer = new CorrelatedSubqueryRewriter.QualifiedColumn(qualifier, column);
        int index = references.computeIfAbsent(outer, ignored -> references.size());
        return new CorrelatedBindings.Reference(key, index);
      }, scope -> reference.unnest() != null && scope == parsed ? Set.of() : localColumns.apply(scope));
      var result = new LateralQuery(rewritten.sql(), key, List.copyOf(references.keySet()));
      laterals.put(reference, result);
      return result;
    }

    /**
     * Parses this shape once; callers supply the same SQL throughout its life.
     *
     * @param sql
     *          stable SQL identifying this shape
     * @return parsed query
     */
    public SqlParser.Query query(String sql) {
      if (query == null) {
        query = SqlParser.parseQuery(sql, true, skipIntervalOperands);
      }
      return query;
    }

    /**
     * Validates a physical input once within this query shape.
     *
     * @param location
     *          physical or logical input
     * @param configuration
     *          footer reader configuration
     * @return validated table
     * @throws SQLException
     *           if a footer cannot be read or schemas disagree
     */
    public ParquetTable table(JParqConnection.TableLocation location,
        org.apache.hadoop.conf.Configuration configuration) throws SQLException {
      ParquetTable table = tables.get(location);
      if (table == null) {
        table = ParquetTable.validate(location, configuration);
        tables.put(location, table);
      }
      return table;
    }
  }

  /**
   * Stable SQL and binding slots for one lexical LATERAL input.
   *
   * @param sql
   *          rewritten SQL
   * @param key
   *          binding frame identity
   * @param references
   *          outer columns in binding-slot order
   */
  public record LateralQuery(String sql, String key, List<CorrelatedSubqueryRewriter.QualifiedColumn> references) {
  }

  /**
   * Immutable result set snapshot for a sub query.
   *
   * @param columnLabels
   *          list of column labels
   * @param rows
   *          list of rows, each row is a list of column values
   * @param projectionSchema
   *          first projection declaration from the bound inner scope, or null
   * @param fieldSchemas
   *          row field declarations in projection order, possibly empty
   */
  public record SubqueryResult(List<String> columnLabels, List<List<Object>> rows, Schema projectionSchema,
      List<Schema> fieldSchemas) {

    /**
     * Creates a result with an optional scalar declaration.
     *
     * @param columnLabels
     *          column labels
     * @param rows
     *          materialized rows
     * @param projectionSchema
     *          scalar projection declaration, or null
     */
    public SubqueryResult(List<String> columnLabels, List<List<Object>> rows, Schema projectionSchema) {
      this(columnLabels, rows, projectionSchema, List.of());
    }

    /**
     * Creates a result without an optional temporal declaration.
     *
     * @param columnLabels
     *          column labels
     * @param rows
     *          materialized rows
     */
    public SubqueryResult(List<String> columnLabels, List<List<Object>> rows) {
      this(columnLabels, rows, null);
    }

    /**
     * Canonical constructor verifying arguments.
     *
     * @param columnLabels
     *          column labels
     * @param rows
     *          rows
     * @param projectionSchema
     *          first projection declaration, possibly null
     * @param fieldSchemas
     *          row field declarations in projection order, never null; entries may
     *          be null when a declaration is unknown
     */
    public SubqueryResult {
      Objects.requireNonNull(columnLabels, "columnLabels");
      Objects.requireNonNull(rows, "rows");
      Objects.requireNonNull(fieldSchemas, "fieldSchemas");
      fieldSchemas = Collections.unmodifiableList(new ArrayList<>(fieldSchemas));
    }

    /**
     * Validates scalar cardinality and extracts the value consistently for all
     * expression evaluators, including empty results.
     *
     * @return the scalar value, or null for no rows or a SQL NULL value
     * @throws IllegalArgumentException
     *           carrying SQLState 42000 for an invalid column count or 21000 for
     *           more than one row
     */
    public Object scalarValue() {
      requireSingleColumn("Scalar subquery");
      if (rows.size() > 1) {
        throw SqlExceptions.scalarCardinalityFailure();
      }
      return rows.isEmpty() ? null : rows.getFirst().getFirst();
    }

    /**
     * Validates single-column cardinality and returns the value of each row,
     * including for empty results used by scalar IN and quantified comparisons.
     * Row-value predicates use degree-aware access to {@link #rows()} instead.
     *
     * @return list of values from the single column
     * @throws IllegalArgumentException
     *           carrying SQLState 42000 if the result does not have exactly one
     *           column
     */
    public List<Object> singleColumnValues() {
      requireSingleColumn("Subquery");
      List<Object> values = new ArrayList<>(rows.size());
      for (List<Object> row : rows) {
        values.add(row.getFirst());
      }
      return values;
    }

    /**
     * Checks the declared column count even when no rows were returned.
     *
     * @param context
     *          subquery description for error diagnostics
     * @throws IllegalArgumentException
     *           carrying SQLState 42000 if the result does not have exactly one
     *           column
     */
    private void requireSingleColumn(String context) {
      if (columnLabels.size() != 1 || !rows.isEmpty() && rows.getFirst().size() != 1) {
        throw SqlExceptions.syntaxFailure(context + " must return exactly one column");
      }
    }
  }

  /**
   * Factory for creating prepared statements tailored to the caller's execution
   * context.
   */
  @FunctionalInterface
  public interface StatementFactory {

    /**
     * Create a prepared statement for the supplied SQL text.
     *
     * @param sql
     *          SQL text to prepare
     * @return a prepared statement ready for execution
     * @throws SQLException
     *           if the statement cannot be created
     */
    PreparedStatement prepare(String sql) throws SQLException;
  }
}
