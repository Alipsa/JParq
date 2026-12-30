# Version history

### 1.4.0

- Row-value comparison predicates, `IN`/`NOT IN`, and `ANY`/`SOME`/`ALL` now compare every field instead of
  discarding fields after the first (#388). Equality preserves SQL NULL semantics and ordering is lexicographic.
  Row constructors and row subqueries work in ordinary and grouped predicates, including correlated queries.
  Unequal degrees raise `42000` before predicate evaluation, even for empty inputs; a bare operand after a
  row-value `IN` raises `42000` (8.4); multirow row subqueries in plain comparisons raise `21000`, and empty row
  subqueries supply NULL fields. Row `IS NULL` and `IS NOT NULL` also inspect every field, so a partially NULL row
  satisfies neither predicate (8.8 GR 2b).

- **Behavior change:** Exact decimal division now reports the declared quotient policy bounds of the operand
  declarations at any expression depth instead of data-dependent `DECIMAL(0,0)` bounds or value-inferred
  precision and scale (#382). The #381 policy extends from aggregate operands to row-level, window-operand, and
  scalar-subquery-operand divisions: `CAST(mpg AS DECIMAL(10,1)) / 3` reports `DECIMAL(14,5)` and `7 / 2` returns
  `3.5000` as `DECIMAL(14,4)`, with or without rows, while quotients with an unbounded decimal operand keep
  value inference (#467), and quotients with an approximate numeric literal produce DOUBLE results (#607). The
  quotient scale reserves the left operand's
  scale plus the greater of four fractional digits and the divisor's digit count plus one, and a whole-number
  divisor counts its normalized JDBC capacity — `INTEGER` 10 digits, `BIGINT` 19 digits — because columns, casts,
  expressions, and whole-number literals all carry that capacity as their declaration. A small ratio keeps its
  significant digits: `2 / 30000` returns `0.000067` as `DECIMAL(16,6)`, `cyl / 1000000000 > 0` keeps every row
  in the predicate, and the reserved digit count plus one keeps at least one significant digit of every nonzero
  quotient of the declared bounds at the declared scale, so an in-range quotient never rounds to zero. The
  reserved scale is capped at the engine's 1000 exact digits, so a chained division stays inside that bound
  instead of raising its overflow. Divisions inside a `VALUES` row constructor keep the row constructor's
  value-based column inference, so their declared bounds do not survive that channel (#559).
  The bounds remain implementation-defined (ISO/IEC 9075-2 6.27 SR 1d), so single-digit divisors keep the plain
  four-digit increment and their quotients round at that scale: `1 / 3` now returns `0.3333` instead of
  `0.333333333333333`, `1 / 3 * 100` is `33.3300`, and per-row rounding accumulates in aggregates, so
  `SUM(cyl / 7)` grouped by `gear` returns `16.0004`, `7.9996`, and `4.2857` where the exact sums are `16`, `8`,
  and `30/7`. Chained divisions round at each step: `1 / 7 / 7` returns `0.02041429` instead of `0.02040816...`.
  An approximate numeric literal is a mantissa with an exponent, such as `3.5e0` (ISO/IEC 9075-2 5.3 SR 23), and
  is typed as an approximate numeric value (#607); its approximateness propagates through the expressions that
  wrap it, so `cyl / (3.5e0 + 0)`, `cyl / COALESCE(3.5e0, 1)`, and `(cyl * 1e0) / 3` produce DOUBLE results, while
  a decimal-point literal such as `2.5` is an exact numeric literal (5.3 SR 22) and keeps the exact policy:
  `cyl / 2.5` returns `2.4000` as
  `DECIMAL(15,4)`. Per ISO/IEC 9075-2 5.3 SR 23 the value of an approximate numeric literal must lie within the
  representable approximate range, and NOTE 111 makes an overflow beyond that range the literal's only syntax
  error, so `SELECT 1e999999999` and `SELECT 1e400 FROM t WHERE 1 = 0` are rejected with `42000` at prepare time,
  independent of rows. Underflow is not a syntax error: the literal keeps the rounded zero value (5.3 GR 5), so
  `SELECT 1e-400` returns `0.0` as DOUBLE, and a signed zero such as `-0e0` keeps positive zero so grouping,
  DISTINCT, and UNION do not split on the sign of a zero that compares equal; zero and in-range values stay valid
  approximate values (#607). Signed zeros that arithmetic produces, such as `mpg * 0`, still split grouping keys
  and remain tracked in #696. A unary sign does not change a whole-number
  literal's declared digit count or integer family,
  so `-7` returns `Integer` as `INTEGER` like `7` — replacing the #232 promotion of signed whole-number literals,
  while `-cyl` and nested signs such as `-(-7)` keep the BIGINT promotion — and `1 / -(30000)` reserves the
  five-digit capacity of its divisor like `1 / -30000`. A quotient padded beyond the 1000 exact digits only by
  trailing zeros is compacted to its significant digits instead of raising `22003`, so
  `CAST(1000 AS DECIMAL(600,500)) / CAST(0.5 AS DECIMAL(600,500)) + 0` returns `2000`; a quotient that would lose
  leading significant digits still raises `22003` (6.27 general rule 5 b). The declared quotient bounds can exceed
  the 38-digit precision that `DatabaseMetaData.getTypeInfo` advertises for `DECIMAL`: `SUM(cyl) / COUNT(*)`
  reports `DECIMAL(39,20)` and returns `6.18750000000000000000`; reconciling the advertised and applied maximums
  is tracked in #775.

- **Behavior change:** Aggregate decimal division now reports declared quotient policy bounds instead of unknown
  `DECIMAL(0,0)` bounds on empty or filtered inputs, so metadata is available independently of row values (#381).
  Per ISO/IEC 9075-2 6.27 SR 1d the quotient bounds are implementation-defined: the scale is the left operand's
  scale plus the quotient policy's fractional-digit increment (see the #382 entry above; the usual `COUNT(*)`
  divisor reserves twenty fractional digits through the nineteen-digit capacity of `BIGINT`) and the precision
  reserves the left operand's integer digits plus the right operand's scale, so
  `SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*)` reports `DECIMAL(49,21)` with or without rows,
  including HAVING-eliminated groups and materialization through CTEs, derived tables, and set operations. The
  policy applies when either operand of a division contains an ordinary aggregate call, including quotients nested
  inside wider expressions and operands wrapping aggregates, because the declared type of a division depends on its
  operands rather than its position.
  Per 6.27 general rule 5 b the quotient value is computed at those bounds: the division is performed directly to
  the declared scale with half-up rounding, and a quotient that would lose leading significant digits raises `22003`
  instead of silently dropping them. Quotients with unbounded decimal or approximate operands keep the previous
  inference (#467).

- **Behavior change:** Reject comparisons and subtraction between datetime values with different primary
  datetime fields with SQLState `42000` instead of implicitly converting one side. `DATE` paired with `TIME`
  or `TIMESTAMP`, and `TIME` paired with `TIMESTAMP`, now raise `SQLSyntaxErrorException` in either operand
  order, including predicates, `CASE`, `NULLIF`, `IN`/`BETWEEN`, and nested queries (#375). Executions with
  bound JDBC parameters keep the previous promotion rules until parameter types are derived (#751).
  Same-field comparisons, explicit casts that align fields, and TIMESTAMP/`TIMESTAMP WITH TIME ZONE` promotion keep
  working. Per ISO/IEC 9075-2:2011, 4.6.2, items of datetime type are comparable only if they have the same
  primary datetime fields.

- **Behavior change:** Comparisons between numeric values and `INTERVAL` values now raise SQLState `42000`,
  including comparison operators, `IN`/`NOT IN`, `BETWEEN`/`NOT BETWEEN`, and join conditions. Previously,
  single-field interval literals could be silently read as numbers, such as treating `INTERVAL '6' DAY` as `6`.

- **Behavior change:** Reject numeric-to-`DATE`, `TIME`, and `TIMESTAMP` casts with SQLState `42000`
  instead of interpreting numbers as epoch milliseconds. This includes datetime aliases, zone clauses,
  cast-style `CONVERT`, typed numeric NULLs, and numeric prepared-statement parameters (#370).
  DATE differences and nested numeric `CONVERT` expressions are validated before reading rows,
  including empty inputs and skipped branches.

- **Behavior change:** Fixed-width character casts now pad short results with spaces. Boolean-to-character
  casts use `TRUE` and `FALSE` and reject insufficient target lengths with SQLState `22018` (#369).
  Character comparisons now use PAD SPACE semantics, including joins, DISTINCT, set operations, grouping,
  and window partitions; trailing U+0020 spaces do not distinguish equal text. LIKE retains its pattern rules,
  and JDBC Boolean scalar and array rendering retain their existing lowercase spelling.
  Recursive UNION uses the same equality keys to stop at the correct fixed point. Character equality pushdown
  supports conservative statistics and page-index pruning with exact UTF-8 byte matching; diagnostics use
  deterministic predicate descriptions and qualify pruning support by predicate and file metadata.

- **Behavior change:** Reject comparison, addition, and subtraction between year-month and day-time intervals
  with SQLState 42000, including typed NULLs and empty inputs. Support interval multiplication by numeric values
  in either order and interval division by numeric values, retaining fields and precision and truncating toward
  zero. Report zero divisors as 22012 and overflow as 22003. Parse character-to-INTERVAL CAST values and retain
  their interval types through prepared statements, CTEs, and empty results. Accept full interval literals in
  character CAST input, reuse compiled CAST targets across rows, bound numeric scaling exponents, classify
  non-finite scaling operands as 22003, and reject incompatible interval families in ARRAY declarations.
  Fixes #367.

- Support DISTINCT operands for ordinary COUNT, SUM, AVG, MIN, MAX, and STRING_AGG, including grouped queries,
  grouping sets, HAVING, and ORDER BY (#366). Ignore NULL operands, compare structured values by content,
  and keep DISTINCT and ALL aggregate state independent. COUNT(ALL expression) now retains its operand and
  excludes NULL values in ordinary and window aggregates. Reject COUNT(DISTINCT *), star arguments to non-COUNT
  ordinary and window aggregates, UNIQUE modifiers, and ORDER BY inside ordinary aggregate calls during
  preparation with SQLState 42000.

- **Behavior change:** STRING_AGG separators must now be character string literals, NULL, or parameters bound
  to character strings or NULL. Reject numeric, date, and binary literals, row-dependent separators, and other
  expressions with SQLState 42000. Previously accepted constant expressions such as CHR(10), CAST(', ' AS VARCHAR),
  concatenation, and signed numbers are also rejected.

- **Behavior change:** MIN and MAX now report the argument's declared type, class, and decimal bounds
  regardless of row count instead of OTHER or value-inferred bounds, so set operations consistently
  reject incompatible branches and merge row-independent bounds (#320). For example, MIN(mpg) over a
  filtered-to-empty input reports DOUBLE/Double, MIN(CAST(mpg AS DECIMAL(10,2))) reports the declared
  decimal(10,2) bounds with and without rows, MIN(cyl / 3) over empty input reports DECIMAL, and
  combining an empty MIN(mpg) with a character literal is rejected with SQLState 42000.
  Fixes #320.

- **Behavior change:** Support `SIGNED INTEGER` and `SIGNED_INTEGER` as synonyms of `SIGNED` in CAST and
  CONVERT, retaining the established 32-bit INTEGER mapping rather than MySQL's 64-bit semantics, and reject
  `UNSIGNED`, `UNSIGNED INTEGER`, and other unrecognized CAST targets with SQLState 42000 instead of returning
  the input unchanged (#322). For example, `CAST('123' AS SIGNED INTEGER)` returns Integer 123,
  `CAST('3000000000' AS SIGNED INTEGER)` fails with 22003 like `SIGNED`, and `CAST('1' AS JSON)` or
  `CAST('1' AS UNSIGNED)` fail with 42000.
  Fixes #322.

- Derive common numeric CASE types from scalar subquery declarations, including correlated, empty, and NULL
  results, and the remaining supported numeric scalar functions (#319). Retain unbounded decimal types without
  executing unselected branches. Keep value classes and metadata consistent through grouping, derived tables,
  CTEs, and set operations, and combine equal numeric DISTINCT, GROUP BY, and window PARTITION BY keys.
  Include EXTRACT, ranking and navigation windows, and scalar projections over joined derived, VALUES, and
  LATERAL inputs. NULL subqueries do not hide unresolved branches. Share nested declaration inspection across
  schema and numeric lookups. Top-level scalar-subquery arithmetic and COALESCE also retain their declared
  numeric types. Resolve derived-body WITH declarations before their table references, so a CTE shadows any
  physical table with the same name while its body only sees the CTEs declared before it, along with merged
  USING columns, joined set-operation declarations, and correlated VALUES types. Derive and cache VALUES
  declarations without evaluating rows, retain numeric types in LATERAL VALUES NULL probes, and share cached
  scalar subquery declarations across metadata inspection and executions until the statement closes.
  **Behavior change:** EXTRACT values now match their declared numeric classes in bare and
  scalar-subquery projections, returning Long/BIGINT for all units except SECOND, which returns
  BigDecimal/DECIMAL, instead of Integer/OTHER.
  LATERAL arithmetic and window decimal declarations are a partial fix for #475; unbounded-decimal results
  (division, ROUND, CEIL, FLOOR, TRUNC, MOD) and ARRAY expressions remain open in #475 and #480.
  Fixes #319. Fixes #550. Fixes #557.

- Report declared JDBC types, classes, decimal bounds, and alias-independent nullability for
  COUNT, SUM, AVG, MIN, and MAX window functions (#318). Preserve mixed DATE/TIMESTAMP MIN/MAX
  fallback behavior while DATE/TIMESTAMP promotion is tracked in #431.
  **Behavior change:** Numeric window aggregates now participate in arithmetic and common-type
  conversion through CASE, COALESCE, and set operations. For example, combining SUM(id) OVER ()
  with 1.5 produces DECIMAL values consistently: a selected sum of 3 becomes BigDecimal 3.0.

- **Behavior change:** COALESCE now promotes numeric arguments to their common type, matching CASE,
  for plain expressions, grouped aggregates, and window aggregates (#524). For example,
  COALESCE(int_col, 1.5) returns BigDecimal 1.0 when int_col is 1; casting that result to VARCHAR
  produces '1.0', and JSON_ARRAY renders [1.0]. Mixing INTEGER and BIGINT returns Long, while mixing
  REAL and INTEGER returns Double. Derived tables retain these promoted types and values.
  DISTINCT and GROUP BY now combine equal numeric values selected from differently typed arguments:
  INTEGER 1 and DECIMAL 1.0 produce one distinct value and one group with a count of 2.

- Serialize JSON constructor TIME and TIMESTAMP values as ISO-8601 strings, including values inside
  arrays and structs. Render standalone UTC-adjusted timestamps in UTC independently of the JVM zone
  and retain local timestamp fields through literals, casts, arithmetic, subqueries, and materialization.
  Support LOCALTIME and LOCALTIMESTAMP, case-insensitive columns, explicit TIME fractional digits,
  direct JSON-text embedding, and cached declarations (#312). Wrapped UTC conditionals retain their
  selected instant through interval arithmetic when the wrapper declaration is unknown (#431).
  Raw local fields avoid DST gap normalization; values already decoded through Timestamp remain #446.

- Keep UTC-adjusted and local storage families in their existing JDBC TIMESTAMP type when combining
  them in CASE, COALESCE, ARRAY, and set operations. These combinations use the JDBC wall-clock view;
  they do not acquire a zone merely because storage is UTC-adjusted. Conditional metadata and scalar
  and ARRAY materialization retain the same common declaration (#525). Actual WITH TIME ZONE operands
  promote local timestamps using their date's zone rules and preserve UTC source instants;
  date-free TIME values use the execution displacement.
  DATE-only and local-only ARRAY constructors use ordinary evaluation; offset-aware ARRAY evaluation
  validates once. Stored arrays ignore nullable unions when deciding whether conversion is needed.

- Share SQL character formatting between scalar and ARRAY casts and JDBC getString. Offset timestamps
  use a space separator and include seconds even when zero (#442). Materialized reference arrays
  render their elements instead of Java array identities.

- DATE arithmetic with declared HOUR/MINUTE/SECOND interval fields returns JDBC Timestamp independently
  of the interval value. Zero and 24-hour intervals no longer return JDBC Date. Direct JDBC results, derived
  tables, CTEs, and UNNEST have regression coverage outside the JSON constructor suite (#312).

- Resolve SELECT aliases inside ORDER BY arithmetic and scalar functions for computed projections
  and grouped aggregates as a fallback when no input column matches. Preserve input-column precedence,
  nested query scopes, and output-name ambiguity checks. Reject ungrouped ORDER BY input columns even when
  a SELECT alias shares the name. Ungrouped column references in SELECT, HAVING, ORDER BY, and grouped
  subquery correlations now consistently report SQLState 42803 instead of 42000, including existing ungrouped
  ORDER BY errors. Reject expression references to window, random, and subquery aliases during
  planning with a clear SQLState 42000 diagnostic (#308).

- Evaluate correlated scalar subqueries in aggregate arguments against each input row,
  including when aggregate results appear inside scalar expressions. Preserve qualified
  NULL bindings instead of retrying them as unqualified column references (#307).

- Require a leading dot before every JSON_VALUE and JSON_QUERY member step, including unquoted
  names after the root or array steps. Reject dotless members with path-specific errors even when
  separated by whitespace or following a missing match (#304).

- Ignore whitespace between JSON_VALUE and JSON_QUERY path tokens, including around quoted and unquoted
  member names and array steps, before the root, and inside subscripts, using consistent ECMAScript whitespace
  rules. Preserve whitespace inside quoted names and reject empty unquoted names and whitespace-separated
  unquoted name fragments with path-specific errors (#302).

- Discover window functions, column references, and subqueries inside named function arguments
  such as SUBSTRING FROM, POSITION IN, OVERLAY PLACING, and TRIM FROM. Reject missing columns
  in table-free queries during preparation and retain correlated dependencies for projection pushdown (#300).
  Datetime keywords in named operands now mark prepared statements for replanning on each execution;
  unsupported aggregate FILTER clauses in those operands fail during preparation with SQLState 42000.
  Reserved datetime keywords used as unquoted qualified columns and projection aliases embedded in
  table-free ORDER BY expressions are now rejected inside named operands, matching positional arguments.

- Support standard TRIM(BOTH FROM x), TRIM(LEADING FROM x), TRIM(TRAILING FROM x), and TRIM(FROM x)
  without an explicit trim character, including window and aggregate operands. Validate TRIM operands
  in source order (#343).

- Preserve JDBC function escape text inside quoted literals and identifiers while resolving real
  function escapes, including calls whose quoted arguments contain braces or commas (#298).

- Ignore parameter markers inside dollar-quoted strings during JDBC parameter discovery and binding,
  preserving literal contents and correctly binding parameters after quotes or comment markers (#296).

- Ignore parameter markers inside backtick-quoted identifiers (#484).

- **Behavior change:** unterminated quoted literals and identifiers now raise `SQLSyntaxErrorException`
  (SQLState `42000`) during `prepareStatement`, before execution.

- **Behavior changes:** SUM over REAL inputs now reports DOUBLE metadata instead of REAL,
  matching the returned Double values (#289).
  Set operations with these sums retain double precision and consistent value classes.

- Preserve declared string and DATE/TIME/TIMESTAMP literal types and implemented character, DATE, and
  TIME/TIMESTAMP WITHOUT TIME ZONE CAST types, including empty and all-NULL results (#288).
  Accept compatible character set-operation branches and retain untyped NULL columns through nested CTEs
  and derived tables so enclosing set operations can adopt the other branch's type. Untyped NULL projections
  consistently expose OTHER metadata, including in plain SELECTs and grouped queries. Keep scalar CAST
  metadata separate from ARRAY element validation so unresolved character LOB and time-zone casts retain
  OTHER/Object metadata without unchecked exceptions or unsupported value-class claims.
  Retain declared LOB/binary families for set compatibility, including typed NULLs and empty branches;
  reject binary/character and other incompatible declarations with SQLState `42000` before value inference.
  Support standard NATIONAL CHARACTER, NATIONAL CHAR, and NATIONAL CHARACTER VARYING spellings with
  the same metadata, value conversion, length handling, and truncation checks as NCHAR/NVARCHAR.
  **Behavior changes:** binary CASTs return `byte[]` with BINARY, VARBINARY, or BLOB metadata,
  retained through CTEs and derived tables, including NULL and empty results (#450, #458).
  BLOB columns report `byte[]` as their JDBC class name; both `getBlob` overloads return detached BLOBs
  and preserve SQL NULL. Binary CAST operands must be binary or character values; known incompatible
  sources (including INTERVAL) and invalid binary lengths fail during preparation in plain SELECTs with
  SQLState `42000`.
  BLOB lengths support K/M/G/T/P multipliers with overflow-checked long bounds; short values do not
  allocate the declared capacity. Nonbinary CASTs no longer parse binary lengths during row evaluation.
  Character-to-binary and explicit binary-to-character CASTs use UTF-8; malformed UTF-8 raises `22021`
  rather than inserting replacement characters. JDBC `getString` also uses strict UTF-8 decoding for
  scalar binary values and ARRAY elements: malformed bytes now raise `SQLDataException` (`22021`).
  Clients displaying binary columns should use `getBytes` or `getBinaryStream` to retrieve the original
  bytes. OCTET_LENGTH counts binary bytes.
  Character-only functions and text-column comparisons reject implicit binary operands with `42000`
  instead of Java identity text (partial #355); known incompatible length/case/CONCAT calls and
  comparisons in plain SELECTs are validated before rows are read, including IN, BETWEEN, quantified
  comparisons, mixed binary/character LIKE, simple CASE, and NULLIF. Use an explicit CAST to choose
  the comparison family.
  IN resolves its left declaration once per candidate list. Binary CAST length and padding rules are
  cached locally by each row evaluator, including stable CONVERT shapes. One-shot literal folding
  compiles directly without a global CAST cache. Cast-style CONVERT shares CAST metadata and declared
  length, source-type, character-function, and comparison validation in both supported argument orders.
  Preserve function operands such as `CONVERT(VARCHAR, CHAR(65))`; a function's arguments no longer
  trigger a type-order swap. In plain SELECTs, ambiguous cast-style CONVERT arguments fail preparation
  with `42000` after source binding instead of silently bypassing conversion.
  Validation without inner table schemas defers CONVERT argument disambiguation, preserving correlated
  references to outer columns whose names are SQL types, including empty and NULL inputs.
  Set-operation branch declarations and cross-branch compatibility are validated during execution,
  including for empty inputs; preparation-time consistency remains tracked in #464.
  Reused prepared footer schemas avoid duplicate footer reads. Subqueries still rediscover shard lists
  when re-executed: added or removed files change the TableLocation cache key.
  LENGTH remains a character-only alias of CHAR_LENGTH; binary LENGTH behavior remains open in #355.
  Binary SUBSTRING rejection is no longer asserted as correct behavior; support remains tracked in #461.
  National `N'…'` literals report NVARCHAR, while unresolved `B'…'` literals report OTHER.
  Standard LOB spellings share ARRAY restrictions and canonical CLOB/NCLOB/BLOB diagnostics (#459).

- Implement both ResultSet.getArray overloads (#280) for stored and computed arrays, including nested
  arrays from LATERAL queries. Return detached JDBC arrays with element type metadata, slices, element
  result sets, and free semantics. Preserve SQL NULL and wasNull; reject non-array values with SQLState 22005.

- Preserve CURRENT_TIMESTAMP, CURRENT_TIME, LOCALTIMESTAMP, and LOCALTIME values through derived tables
  and CTEs (#277), including their JDBC metadata, nanosecond precision, and UTC offsets.
  Preserve temporal CAST declarations in set operations and derived MIN/MAX metadata. Promote compatible
  local timestamps using their date's zone rules and date-free times using the execution offset.
  Timestamp gaps shift forward, and overlaps choose the later offset, matching JDBC decoding.
  Timestamp promotion and execution clocks follow the effective JVM default time zone, including
  runtime `TimeZone.setDefault(...)` changes when `user.timezone` still names the initial zone.
  Explicit WITH TIME ZONE casts use the same
  source-aware promotion, preserving UTC-adjusted column instants. Their scalar JDBC metadata and
  values now expose TIME_WITH_TIMEZONE/OffsetTime or TIMESTAMP_WITH_TIMEZONE/OffsetDateTime;
  `getDate`, `getTime`, and `getTimestamp` also accept offset timestamps, converting their instants
  to JVM-local JDBC fields. Offset TIME getters convert at the current SQL session displacement,
  keeping CURRENT_TIME and LOCALTIME clock fields aligned even when historical DST rules differ.
  TIMESTAMP WITH TIME ZONE comparisons, ordering, subtraction, and relational keys use UTC instants;
  TIME WITH TIME ZONE uses UTC-normalized clock fields. Timestamp-to-TIME WITH TIME ZONE casts preserve
  both the source instant's time and its displacement. Stored TIME JSON text retains its SQL storage
  precision (three digits for time-millis, six for time-micros); unqualified TIME casts retain precision
  zero, while LOCALTIME retains native fractional digits.
  Correlated outer bindings and subquery results retain temporal source declarations for IN, ANY,
  EXISTS, and scalar queries. Window ordering, ranks, and MIN/MAX use the same SQL comparison rules
  as ordinary ordering. Addition and subtraction retain the same JDBC timestamp representation
  and character forms for stored local timestamps. Grouped HAVING and scalar-subquery bindings
  retain grouped operands' declarations, including suppressed NULL keys. Correlated local timestamp
  bindings preserve stored clock fields through DST gaps before offset promotion.
  MIN/MAX retain the selected input's declaration for grouped predicates and scalar expressions.
  HAVING scalar and quantified subquery comparisons retain the executing projection's declaration.
  FIRST_VALUE, LAST_VALUE, NTH_VALUE, LAG, LEAD, and window MIN/MAX retain their input declarations
  when compared with offset values. Grouped MIN/MAX evaluate each input once and retain the
  winning source operand, including its stored local fields.
  Grouped SELECT-list comparisons retain scalar subquery projection declarations. Selected and
  compared occurrences share one materialized result per group, while skipped branches
  remain lazy. Each group retains its subquery results until the query finishes, so cache
  memory grows with the group count, as the per-group accumulators already do.
  LAG/LEAD defaults convert to the value expression's SQL type when selected; navigation results
  retain the selected source's temporal provenance so local defaults are not read as UTC storage.
  Incompatible LAG/LEAD default types fail during preparation with SQLState `42000`, including
  empty inputs. ARRAY errors include nested element types, and interval defaults reject year-month/day-time
  kind mismatches. Numeric defaults truncate fractional digits toward zero on assignment, retaining
  range checks for leading-digit overflow.
  Correlated LAG/LEAD defaults validate against the outer scope's column types during preparation,
  including quoted mixed-case references, so incompatible defaults fail with SQLState `42000`
  regardless of the data. A table alias now hides the table name at execution as well, so a join
  whose alias equals another input's table name runs instead of failing with a duplicate-qualifier
  error.
  Correlated local timestamp projections, character casts, and arithmetic retain JDBC Timestamp
  values matching their metadata. Ordinary local predicates use consistent engine values on both
  sides, while offset promotion retains the original stored fields. Grouping sources are decoded
  only when a group is created.
  Window ordering and MIN/MAX reject binary/nonbinary and numeric/INTERVAL mixtures with SQLState
  `42000`.
  **Behavior changes:** Changing only `System.setProperty("user.timezone", ...)` at runtime no longer
  overrides the effective JVM default zone for `CURRENT_*`/`LOCAL*` datetime values or temporal conversions;
  use `TimeZone.setDefault(...)` to change the runtime zone. VALUES mixing DATE with TIMESTAMP or TIME
  now fails with SQLState `42000`;
  these inputs previously widened to TIMESTAMP or fell back to VARCHAR. Set operations containing
  CAST(NULL AS DATE/TIME/TIMESTAMP), including precision with WITH/WITHOUT TIME ZONE clauses, now retain the
  declared temporal JDBC metadata instead of OTHER.

- Keep datetime value functions stable within a statement (#275), including across rows, nested queries,
  and lazy result reads. Capture fresh datetime values for every prepared-statement execution.
  Defer time-dependent prepared materializations until execution.
  Typed local-time conversions use the same snapshot offset.

- Apply trailing LIMIT, OFFSET, and FETCH clauses to the complete set-operation result even without ORDER BY
  (#271). Preserve branch-local bounds inside parentheses, including nested set operations.

- Evaluate scalar subqueries in UNNEST arguments using the enclosing CTE and parameter context (#270).
  Support joined UNNEST expressions through the LATERAL binding path, including correlated scalar subqueries
  and ordinality. Preserve declared element types for arrays built from outer columns, so numeric aggregates,
  sorting, and USING joins compare typed values. Resolve unqualified outer columns with inner-scope precedence
  and ambiguity checks. Reject invalid alias counts with `42000` and describe the original UNNEST argument
  instead of generated SQL. Multirow scalar results raise SQLState `21000` (#423); invalid scalar column
  counts retain `42000`. Preserve JDBC exception subclasses in joined UNNEST errors and propagate
  NULLIF's first-argument type during schema discovery. Materialize independent joined arguments once,
  preserving right-only rows in RIGHT/FULL joins; reject preceding-input correlations in those joins with `42000`.
  Broader wrapper typing remains open in #282 and #424.

- Resolve unqualified outer columns in LATERAL derived tables, with inner-input precedence and
  SQLState `42702` for ambiguous preceding columns (#286). Bind columns from CTE and derived-table inputs
  using their visible output names.

- **Behavior change:** qualified wildcards now follow the same visibility rules as other qualified references.
  Unknown or alias-hidden `alias.*` qualifiers fail with SQLState `42000`, and the shared real table name in a
  self-join (`SELECT mtcars.* FROM mtcars a JOIN mtcars b ...`) is rejected instead of expanding the first input
  (#295). Correlated subqueries no longer resolve an outer table name hidden by its alias (`FROM employees e WHERE
  EXISTS (... employees.id)` now fails; use `e.id`). Quoted identifiers keep their case: `"my x".id` no longer
  matches alias `"My X"`, and `"X".*` no longer matches alias `x`. Preserve quoted aliases containing dots, such as
  `"a.b"`, as single identifiers in column references, ordering, grouping, and wildcards. Validate complete schema
  qualifiers (`nosuch.employees.id` and `acme.e.id` fail) and support `acme.employees.id` and `acme.employees.*`
  after `FROM acme.employees`.
- Validate LIMIT, OFFSET, and FETCH row counts consistently (#266, #269, #376, #379). Reject unsupported
  expressions, including bitwise NOT, with SQLState `42000`, and counts above `Integer.MAX_VALUE` with
  `22003` instead of truncating them. Negative counts and NULL, fractional, or non-finite numeric parameters
  raise SQLDataException with `2201X` for OFFSET or `2201W` for LIMIT/FETCH. Support bound JDBC row-count
  parameters, including integral numeric values with fractional zeroes and String/Character values,
  while retaining decimal scales in other bindings. Reject invalid numeric strings with `22018` and
  other nonnumeric bindings with `2201W`/`2201X`. Collect row-count parameters during the existing parse and validation,
  including parser retries. Remove the obsolete CTE rewrite workaround and its broken capture groups
  (#413), so parser syntax errors cannot be bypassed by rewriting invalid unquoted CTE names.
  Window/CTE/join queries parse directly, including their row-count parameters.
  Preserve zero and default FETCH semantics. Reject MySQL-style `LIMIT offset, count` with `0A000`
  instead of silently ignoring the offset (#411).

- Execute derived tables over `information_schema.tables` and `information_schema.columns` in joins,
  including LATERAL correlation, instead of substituting the raw metadata view. Preserve the subquery's
  projections, aggregates, filters, ordering, row bounds, and output column aliases (#264).
- Apply column alias lists on physical Parquet table references by position, for example
  `SELECT a, b, c FROM employees e(a, b, c)`, in plain queries and joins, including wildcard output,
  qualified references, and parenthesized references. The renamed columns replace the original names and a
  mismatched alias count is rejected with SQLSyntaxErrorException and SQLState `42000`, consistent with
  derived tables and CTE references (#263).
- Support GROUP BY on a select-list alias, for example
  `SELECT d.department AS dep, COUNT(*) FROM employee_department ed JOIN departments d ON ed.department = d.id GROUP BY dep`,
  including aliases of computed expressions, case-insensitive matching, grouping sets, and alias arguments to
  GROUPING() (#262). As in standard SQL and PostgreSQL, a GROUP BY name that matches an input column keeps its
  column meaning; the alias only resolves when no input column carries that name, unlike ORDER BY where output
  names take precedence. Column matching uses the schema's SQL lookup keys (quoted names included, with
  quoted-lowercase fallback to the unquoted column), so the rule also holds for derived tables, CTEs, and joins
  whose internal field names differ from their SQL names. Aliases of aggregate expressions cannot serve as
  grouping expressions, and a name shared by more than one select-list alias with a different expression is
  rejected as ambiguous with SQLState `42702`. Both the single-table and join paths already reject ungrouped
  columns with SQLState `42000`.
- Return temporal differences and interval literals as immutable `TemporalInterval` values through JDBC
  `getObject()`, including typed getters. Report JDBC OTHER with type name INTERVAL and the interval Java class.
  `getString()` and explicit character casts use the result column's common field range and maximum
  fractional-second precision, preserving nanoseconds without an optional positive sign (#254). CASE,
  VALUES, arrays, and set operations combine input declarations before output, including empty branches.
  For example, combining 1 DAY and 36 HOUR prints `1 00` and `1 12`; standalone 90 MINUTE prints as `90`.
  Honor TIME/TIMESTAMP cast precision before interval arithmetic, defaulting to zero and six fractional
  digits respectively, including TIMESTAMP WITHOUT TIME ZONE, TIMESTAMP WITH TIME ZONE, and DATETIME.
  Truncate excess cast fractions and format interval text without rounding exceptions.
  Retain interval metadata for parentheses, CASE, COALESCE, NULLIF, aggregates, navigation windows, and scalar
  subqueries, including empty inputs, empty set operations, and all-NULL results. Keep declared JDBC types
  and Java classes consistent for empty grouped results, including SMALLINT and TINYINT expressions.
  Resolve datetime operands in conditional expressions, aggregates, windows, and scalar subqueries before
  inferring difference types. Reject fractional non-SECOND interval fields with SQLState `42000`.
  Preserve interval types through derived tables, CTEs, VALUES, UNNEST, LATERAL inputs, set operations,
  and scalar or predicate subqueries so outer comparisons and EXTRACT continue to work. COUNT(*) and
  ordinality-only UNNEST queries succeed without converting interval elements to text. EXISTS and NOT EXISTS
  honor row existence, including correlated subqueries, HAVING, and set operations. Preserve DATE day counts,
  explicit interval offsets, and NULL propagation.
- Reject implicit use of intervals as text with SQLSyntaxErrorException and SQLState `42000`, including
  VARCHAR comparisons in either operand order, concatenation, LIKE, and string functions. Use an explicit
  character cast for interval text. MIN/MAX retain interval values on ties in aggregates and window frames.
- Support numeric conversions, BigDecimal, and java.time targets in typed JDBC `getObject()` calls,
  preserving SQL NULL, TIME milliseconds, and TIMESTAMP nanoseconds. Offset conversions from JDBC Time and
  Timestamp normalize to UTC after applying the JVM time zone; existing offset values retain their offsets.
  Datetime getter targets reject numeric and Boolean sources with SQLState `22005`.
- Raise SQLDataException with SQLState `22001` when character casts would truncate numeric, datetime,
  or interval values (#368), including CHAR without a length, which defaults to CHAR(1). Preserve existing
  character-source truncation.
- Classify subtraction between TIME and DATE or TIMESTAMP in either operand order as unsupported temporal
  arithmetic with `SQLSyntaxErrorException`, SQLState `42000`, including predicates and nested queries (#254).
  Previously these combinations raised an unclassified exception naming internal Java types.

- **Behavior change:** decode hex literals (`X'..'` and `0x..`) and JDBC binary parameters to `byte[]` instead of SQL text (#250). Preserve leading zeroes and empty binary values, and reject odd-length or nonhexadecimal contents with SQLState `42000`. Render JDBC and `java.time` time/timestamp parameters as typed literals, retaining JDBC types and timestamp nanoseconds; reject timestamp parameter years before year 1 with SQLState `22008`. Decode stored Avro TIME columns to `java.sql.Time`, preserving milliseconds in literals, parameters, comparisons, sorting, grouping, aggregates, windows, materialization, and set operations (#251). Normalize TIME conversions, including timestamp casts and JDBC getters, to the local date 1970-01-01 so comparisons and hash-based grouping agree; retain milliseconds through interval arithmetic and midnight wraparound. Sub-millisecond digits are truncated, so values differing only below that precision compare equally. Reject stored TIME values outside one day with `SQLDataException`, SQLState `22008`, including direct JDBC getters. Verify both TIME logical types with predicate and projection pushdown enabled and disabled. Binary arguments to string functions and VARCHAR casts still expose Java array identity text (#355).

- Reject unsupported window function names in SELECT lists during planning with `SQLSyntaxErrorException`, SQLState `42000`, and a message naming the function instead of an internal precomputed-state error (#248). Reject `WITHIN GROUP` clauses for all function names, with or without `OVER`, instead of treating supported names as windows; diagnostics name the unsupported clause. Validation outside SELECT lists remains tracked in #350.

- Confirm scalar functions over grouping expressions in SELECT and HAVING, including queries without aggregates, NULL keys, and grouping sets (#247). Add regression coverage with predicate and projection pushdown enabled and disabled, verify unknown functions raise `SQLSyntaxErrorException` with SQLState `42000`, and remove the resolved limitation from the documentation. The shared grouped scalar evaluator introduced for #231 already supplies this behavior.

- Fix bare JDBC `SQL_TSI_*` interval constants in TIMESTAMPADD and TIMESTAMPDIFF being resolved as columns (#246). Support all nine units in native calls and JDBC escapes, with or without FROM and with predicate/projection pushdown enabled or disabled. Correct SQL_TSI_FRAC_SECOND to count nanoseconds instead of seconds. Handle nested JDBC timestamp/date literal escapes, retain 64-bit interval amounts, and classify numeric interval overflow with SQLState `22003` and datetime field overflow with `22008`, including JDBC DATE/TIMESTAMP results before year 1 and storage overflow that would otherwise silently wrap. Preserve JDBC normalization across daylight-saving gaps and the Gregorian calendar cutover.

- Fix delimited lowercase column references returning NULL in projections and computed expressions or failing residual predicates (#244). Bind projection-pushdown fields to physical names and rebind delimited correlation targets to source fields in the shared resolver, including physical GROUP BY keys and computed qualified join expressions with duplicate column names. Allow lowercase CTE names to resolve between quoted and unquoted forms during correlated scope discovery and recursive execution. Reject equivalent duplicate CTE declarations with SQLState `42000`, preserve mixed-case sensitivity, and allow nested declarations to shadow outer names in scalar subqueries and subsequent CTE declarations as well as direct table references.

- Classify invalid temporal formats with SQLState `22007` and out-of-range date/time fields with `22008` (`SQLDataException`). Non-Boolean predicates now raise `SQLSyntaxErrorException` with `42000`. Preserve these classifications, diagnostic context, and parser causes through JDBC getters, preparation, WHERE/HAVING filters, joins, derived tables, CTEs, and nested queries (#239). Grouped expression failures also retain the original SQL expression in diagnostics instead of identifying only a private operand placeholder.
- Preserve decimal types and values for top-level ROUND, ABS, and COALESCE branches in set operations. Resolve source column declarations and infer unbounded decimal bounds from returned values, defaulting to DECIMAL(1,0) for empty or all-NULL branches rather than treating them as untyped NULL. Retain rejection of incompatible numeric/text branches even when a numeric branch has no non-NULL values.

- **Behavior change:** CASE branches built from numeric literals, columns, casts, arithmetic, aggregates, COALESCE, ABS, and ROUND derive a common result type before reading rows (#236). Coerce selected values and grouped aggregate projections to that type so JDBC metadata matches `getObject()`. Preserve declared decimal bounds through derived tables, CTEs, and set operations, including empty results. Ignore untyped NULL branches during type derivation and keep branch evaluation lazy; unbounded decimal expressions retain value-specific scales. Decimal equality keys ignore scale in DISTINCT, GROUP BY, window PARTITION BY, and set operations without changing output values. Scalar subquery and remaining numeric function typing is completed in #319.

- **Behavior change:** arithmetic derives JDBC types and decimal bounds from operands before rows are read (#232). Whole-number addition, subtraction, multiplication, remainder, and unary signs return BIGINT/`Long`, with overflow raising SQLState `22003`; REAL/DOUBLE operands produce DOUBLE/`Double` using double arithmetic. Exact decimal arithmetic and non-approximate division return DECIMAL/`BigDecimal`. Unsigned integer literals fitting INTEGER return `Integer`, and larger literals use `Long` or exact decimal values; unary signs promote whole-number literals to BIGINT/`Long` (since 1.4.0 a signed whole-number literal keeps its literal integer family, so `-7` returns `Integer` as `INTEGER`; see #382). Whole-number grouping and DISTINCT keys compare equally across Java integer representations. Whole-number metadata reports standard type precision, with literal-specific digit bounds retained internally for decimal arithmetic. Exact division keeps unknown bounds until materialization infers them, preserving value scales without padding. Derived tables, CTEs, and aggregate expressions retain these types even for empty results; computed aliases no longer inherit unrelated source bounds. Division or remainder by zero continues to return NULL.

- Support arithmetic and scalar functions over aggregate results in SELECT, HAVING, and ORDER BY, with or without GROUP BY (#231). Discover aggregate operands below scalar wrappers, including aggregates used only for filtering or ordering. Preserve typed values, NULLs, aliases, and aggregate query cardinality, and reject ungrouped SELECT columns before reading input. SELECT expressions remain deferred until HAVING or output needs them. Computed arithmetic output metadata derives numeric types from operand declarations; other scalar wrappers use observed result types. Validate HAVING operands against grouping keys and SELECT aliases, retain SQLState `42000` for grouped syntax rejections, and reject unsupported grouped windows during preparation. Preserve input-row scope for subqueries inside aggregate arguments. Support grouped ORDER BY subqueries with grouped correlation validation and evaluate sort keys once per group. Bind whole IN, EXISTS, and quantified comparison predicates in grouped scalars so predicate subqueries retain their set semantics and UNKNOWN results inside CASE, SELECT, HAVING, and ORDER BY. Validate HAVING subquery correlations before reading groups, including empty input, while preserving deferred SELECT alias evaluation; scalar and predicate subqueries share the same ungrouped-column diagnostic. The separate binding failure for direct correlated scalar-subquery aggregate arguments remains tracked in #307.

- **Behavior change:** HAVING now rejects ungrouped input-column references with SQLState `42000`, including for empty inputs (#231). For example, `SELECT SUM(mpg) AS mpg FROM mtcars m GROUP BY cyl HAVING m.mpg > 200` previously filtered on the SELECT alias and now fails because `m.mpg` is an ungrouped input column. Use `HAVING SUM(mpg) > 200` for standard SQL, or `HAVING mpg > 200` to use JParq's deliberate non-standard extension allowing unqualified SELECT aliases in HAVING.

- Preserve untagged `$$...$$` string contents during SQL comment stripping (#226), including apostrophes, identifier quotes, and comment markers. Reject unterminated untagged dollar quotes in the pre-pass. Tagged literals remain disabled; identifiers starting with `$name$` retain their existing behavior. JDBC parameter scanning remains tracked in #296.
- Fix parenthesized joins in FROM silently dropping joined inputs (#224). Preserve nested join boundaries, outer-join NULL extension, qualified columns and wildcards, group aliases, and positional column aliases. Add regression coverage for invalid decimal declarations inside grouped join inputs.
- Preserve quoted lowercase names in grouped column projections, ON conditions, residual WHERE predicates, and ORDER BY (#224, #292); quoted columns in computed expressions are fixed in #244. Preserve quoted aliases containing prefix-like text such as `"u:x"`. Report duplicate-label qualified join-input wildcards with a clear ambiguity error and SQLState `42000` (#224). Cache immutable join mappings once and remove name-based VALUES cache writes from join execution. Document eager group materialization and the lack of predicate pushdown into groups.
- Fix independent VALUES join inputs reusing another input's cached rows (#224). In particular, `FULL JOIN ... USING` over non-overlapping VALUES inputs now retains both unmatched rows instead of returning one. Mixed derived-table and VALUES joins now resolve their independent column alias lists correctly (#284).
- **Behavior change:** set operations promote numeric branches to a common type and coerce values before duplicate comparison, multiplicity counting, and ordering (#223). INTEGER/BIGINT uses BIGINT, matching REAL inputs retain REAL/Float, other approximate combinations use DOUBLE, and exact DECIMAL inputs preserve sufficient integer digits and scale. JDBC metadata reports the common type and decimal bounds even for empty results; previously incompatible branches failed or literal branches reported OTHER with mixed Java types.
- **Behavior change:** quantified comparisons in WHERE now reject array, map, and struct candidates returned by subqueries instead of silently filtering out rows. ANY/SOME/ALL requires scalar candidate values from both arrays and subqueries; the same validation applies in HAVING (#214).
- Fix HAVING comparisons using ANY, SOME, and ALL over subqueries and arrays, including correlated grouping values, NULLs, and empty inputs (#214). Share quantified comparison semantics with WHERE and reject invalid array operands explicitly.
- Add regression coverage for select-list scalar subquery failures retaining SQLState `42000` and the original nested diagnostic during projection access and streaming `ResultSet.next()` (#212). The exception handling was already corrected by the SQL error-context changes; document that evaluation can be deferred until iteration or value access.
- **Behavior change:** ON conditions now reject original table or CTE names hidden by an alias with SQLState `42000`. For example, after `FROM employees e`, use `ON e.id = ...`; `ON employees.id = ...` previously worked and now fails; the same rule now applies to the other clauses (see below). Explicitly reject column alias lists on `information_schema.tables` and `information_schema.columns` with `42000`, including joined inputs, instead of ignoring them or reporting a missing renamed column (#209).
- **Behavior change:** qualified references in SELECT, WHERE, GROUP BY, HAVING, ORDER BY, DISTINCT ON, named WINDOW definitions, and QUALIFY now reject qualifiers that name no visible range variable with SQLState `42000`, instead of silently resolving against the base table or dropping the predicate (#261, #293). A table alias hides the table name in every clause, matching ON-condition behavior: after `FROM employees e`, `SELECT employees.id` and `WHERE employees.id = 1` now fail, and quoted uppercase qualifiers such as `"X".id` no longer match unquoted aliases. Self-joins no longer resolve a shared real table name to the first aliased input (`SELECT mtcars.cyl FROM mtcars a JOIN mtcars b ...` fails). Unknown-qualifier conjuncts in join WHERE clauses are rejected instead of dropped. Correlated references inside EXISTS, scalar, and LATERAL subqueries keep working; unknown qualifiers inside them are rejected when the subquery is evaluated (see #394). A plain derived table that references an earlier FROM item — for example `FROM employees e CROSS JOIN (SELECT ... WHERE ed.employee = e.id) l` — previously worked as if it were LATERAL and now fails, matching the SQL standard; add the `LATERAL` keyword to keep those queries working. Qualified wildcards are covered by the #295 entry above.
- Preserve alias lists on inherited CTE references inside scalar/EXISTS/IN subqueries, derived tables, LATERAL inputs, and subsequent CTE bodies (#210), including parenthesized references. Reject physical-table column alias lists explicitly with SQLState `42000` pending #263. Check qualified ON references against their own visible input rather than accepting the same column name from an unrelated input (#209).
- Bind column alias lists on ordinary CTE references (`FROM c AS x(a, b)`) as well as parenthesized references, including wildcard output, grouping, recursion, and joins (#210, #211). Reject invalid alias counts and duplicate aliases; cache renamed rows per materialized CTE result without retaining stale correlated or recursive data. Missing-column diagnostics use visible relation aliases, and ON conditions validate against the inputs joined so far. Join validation still occurs during execution, while nonparameterized single-input queries validate during preparation (#209).
- **Behavior change:** reject unknown columns in derived tables and CTEs instead of silently returning NULL (#209). Validate visible SQL output names, including renamed columns and empty inputs, independently of pushdown settings. Missing-column diagnostics now retain the column name and SQLState `42000` for physical and materialized inputs.
- **Behavior change:** scalar subqueries share cardinality validation across ordinary scalar expressions, grouped SELECT lists, and HAVING (#207). Multiple rows or a column count other than one raise SQLSyntaxErrorException with SQLState `42000`; column counts are checked even for empty subquery results. Empty one-column results and SQL NULL values still evaluate to NULL.
- **Behavior change:** HAVING evaluates AND/OR operands from left to right and stops when the left operand determines the result (FALSE for AND, TRUE for OR). Skipped operands, including their errors, are not evaluated; reordering conditions can expose an error (#207).
- Support scalar subqueries in grouped SELECT lists that correlate on outer grouping columns (#207). Evaluate them with each group's values, preserve NULL and grouping-set semantics, and reject correlations to ungrouped columns. Apply HAVING before scalar projections, evaluating HAVING aliases on demand and reusing their values; infer scalar types only from surviving groups and preserve BIGINT for empty COUNT subqueries. Support ORDER BY the scalar expression as well as its alias or position. Keep inner-scope name binding and scalar cardinality checks through derived tables and CTEs.
- **Behavior change:** `DATE - DATE` returns a signed calendar-day count as `Long` (JDBC `BIGINT`) instead of an internal interval, preserving numeric values through derived tables and CTEs. Reject unsupported temporal arithmetic, including `DATE + integer`, with SQLState `42000`; use explicit `INTERVAL` offsets (#205). Day differences can no longer be compared with or added to `INTERVAL` values: these operations raise `42000`; compare against numeric days instead. Recognize parenthesized and `CURRENT_DATE` differences in metadata and preserve numeric results with aliases that shadow source DATE columns.
- **Behavior change:** JDBC `setDate` and `setObject(LocalDate)` parameters now render as typed DATE literals instead of quoted strings (#205). `SELECT ?` returns `java.sql.Date`, date parameters support explicit INTERVAL offsets, and `EXTRACT` reads their date fields.
- **Behavior change:** unknown or unsupported scalar functions and unsupported expression types now raise `SQLSyntaxErrorException` with SQLState `42000` when evaluated instead of silently returning the function call's SQL text (#204). Preserve the classification through projections, filters, aggregates over scalar expressions, sorting, nested queries, and materialization; private correlated-value bindings continue to resolve typed values. Unsupported parser nodes such as `JSON_ARRAYAGG` and `AT TIME ZONE` also fail with `42000`. Unary signs continue to convert numeric text; invalid numeric text raises `SQLDataException` with SQLState `22018`, while unsupported operand types raise `42000`. Expression diagnostics replace private correlated binding placeholders with `<outer value>`, including inside nested subqueries, and NOT IN lists with signed column operands remain evaluated per row with or without predicate pushdown.
- Implement the standard scalar `NULLIF(a, b)` function using SQL equality, returning NULL for equal arguments and preserving the first value otherwise, including NULL comparisons. Reject argument counts other than two and DISTINCT, UNIQUE, or `*` modifiers with SQLState `42000` (#204). NULLIF also works over aggregate and grouping values in HAVING and SELECT (#231).
- Window-only function calls without OVER now report that an OVER clause is required, with SQLState `42000`.
- **Behavior change:** JDBC column labels for delimited identifiers no longer include their surrounding quotes (#202). Preserve SQL labels and case-sensitive lookup independently of internal Avro field and record names through CTEs, derived tables, VALUES, joins, and LATERAL. Quoted names containing spaces and unnamed computed outputs no longer fail Avro schema validation; generated internal names are unique even when labels collide and cannot be referenced as SQL aliases. Decode doubled identifier quotes only within complete delimited identifiers, preserving unaliased expression labels such as `"id" + 1`. Cache validated materialized column bindings so getters retain direct record reads. Bind unqualified join predicates by SQL lookup keys, and reject ambiguous projection and predicate references to duplicate SQL names rather than selecting an arbitrary value (also addresses the reviewed cases in #243).
- **Behavior change:** numeric casts reject non-finite inputs (`Infinity`, `-Infinity`, and `NaN`) and invalid numeric text with `SQLDataException` and SQLState `22018`, instead of exposing `NumberFormatException` or an unclassified wrapper (#203). Preserve that classification through derived tables, CTEs, scalar subqueries, and filters, including pushed join predicates; join planning also preserves existing decimal overflow errors (`22003`). Projection evaluation failures, including invalid temporal values, now reach JDBC getters as `SQLException` with their original causes. Finite inputs that overflow integer or floating-point cast targets now raise `SQLDataException` with SQLState `22003` (#238). Integer casts retain truncation toward zero before checking range; floating-point rounding and underflow behavior are unchanged.
- Decode doubled apostrophes in SQL string literals, including JDBC string parameters, JSON_OBJECT keys, and pushed comparison, IN, BETWEEN, and LIKE filters (#199). Literal decoding leaves dollar-quoted contents unchanged; pre-pass failures for dollar-quoted apostrophes and comment markers remain tracked in #226.
- **Behavior change:** JSON_OBJECT preserves evaluated key text, including keys from columns and comma-form arguments. Leading and trailing whitespace and literal quotes are retained; empty and blank keys are included instead of dropping their pairs. A key containing a single apostrophe now works instead of throwing StringIndexOutOfBoundsException (#199).
- Support set operations in derived tables, including joins and LATERAL inputs, instead of failing with an internal ClassCastException; preserve local CTE scope, aliases, ordering, row bounds, and decimal declaration validation (#198).
- Support quantified comparisons over Parquet array columns, including correlated logical arrays (#197).
- **Behavior change:** JDBC array elements now decode dates, decimals, and timestamps to their Java logical types before correlation binding or projection (#219).
  Plain binary elements also follow the scalar UTF-8 text heuristic per element: text can become `String` and other
  values `byte[]`, so a single array can contain both; element schemas marked `jparq.binary=true` stay `byte[]`.
  Nested array elements are recursively returned as `Object[]` instead of `GenericData.Array`.
- **Behavior change:** arrays and structs retain JDBC ARRAY and STRUCT metadata through derived tables, CTEs, joins, and set operations, including empty physical projections with matching source schemas (#201). Array columns read through derived tables and CTEs return `Object[]` instead of VARCHAR identity strings. Computed arrays in non-LATERAL derived tables and CTEs infer element types recursively from returned values, including logical and nested elements; empty or all-NULL elements use a nullable VARCHAR element schema.
- **Behavior change:** `getObject()` on struct columns returns Avro `GenericRecord` values instead of JSON strings, preserving fields for subsequent materialization; `getString()` still returns their textual representation (#201). Fields retain raw Avro values, such as `Utf8`, epoch-day integers, decimal `ByteBuffer`, and timestamp longs; nested fields are not recursively decoded. JSON_OBJECT and JSON_ARRAY continue to embed structs as JSON objects.
- Compare struct and array keys by content for DISTINCT, GROUP BY, and all set operators, ignoring Avro record names and array identity (#201, #218). Retain a set-operation source schema only when every branch reports the same schema; otherwise infer common array element types from the materialized values.
- Compare window PARTITION BY keys by content for structs, arrays, and binary columns, ignoring Avro record names and array identity (#201, #235). Keep each content group contiguous even when distinct keys have identical text representations.
- Evaluate `ANY`, `SOME`, and `ALL` comparisons over arrays instead of silently filtering out matching rows; preserve SQL NULL and empty-array semantics and negated predicates with pushdown enabled, and reject comparisons with two quantified operands or non-scalar array elements (#197).
- Apply derived-table column alias lists by output position across standalone inputs, joins, and LATERAL, including computed and wildcard projections; reject alias-count mismatches even for empty results, and reject duplicate column aliases at parse time with SQLState `42000` (#196).
- Reuse parsed query shapes, validated source schemas, and eligible prepared plans for correlated EXISTS, IN, scalar, quantified, and ARRAY subqueries within one owning execution (#192). Bind current outer values directly, refresh row-dependent derived/CTE/join materializations, and preserve cancellation and uncorrelated-result caching.
- **Behavior change:** correlated outer references retain their original Java types instead of being converted through SQL literals (#192). Scalar projections of an outer INTEGER can therefore return `Integer` rather than the literal-derived `Long`; NULLs and exact decimal and temporal values are preserved.
- **Behavior change:** non-LATERAL derived tables, including joined inputs, infer unknown computed column types from returned values (#191). `getObject()` returns inferred Java values such as `java.sql.Date`, `Long`, and `BigDecimal` instead of strings, preserving exact numeric aggregate behavior. Empty or all-NULL unknown-type columns fall back to VARCHAR; mixed types, such as numbers and strings in a CASE expression, may also resolve to VARCHAR with String values. Known column types remain available for empty results.
- Support `SELECT` without `FROM`, including recursive CTE anchors such as `SELECT 1`; preserve numeric computed values when materializing CTEs (#190).
- Reject missing columns and projection wildcards in SELECTs without FROM. Stream CTE materialization when types are known and release buffered rows during conversion when type inference is needed.
- Reject lossy numeric conversions during CTE materialization and recursive alignment with `SQLException` instead of truncating fractions, overflowing integers, or rounding decimal scale. Validate table-free named WINDOW and DISTINCT ON expressions; document the explicit-FROM requirement for correlated LATERAL inputs and preserve scalar/EXISTS correlations.
- **Behavior change:** FROM-backed recursive CTEs whose recursive term widens an integer anchor to fractional values now fail instead of returning string values. Use an explicitly typed anchor such as `CAST(1 AS DECIMAL(10,1))` for a recursive increment of `0.5`.
- **Behavior change:** SQL syntax rejected by JSqlParser now raises `SQLSyntaxErrorException` with SQLState `42000` instead of an ordinary `SQLException` with no SQLState. When propagating syntax or numeric SQLStates, preparation and nested-subquery context is retained in error messages and cause chains; clients matching exception types or messages should account for this change.
- **Behavior change:** `DECIMAL`, `NUMERIC`, and `NUMBER` casts with declared precision round HALF_UP to the declared scale (defaulting to zero when omitted), so `CAST(0.01 AS NUMERIC(6))` now returns `0`. Values exceeding precision after rounding, such as `CAST(123 AS DECIMAL(2,0))`, fail with SQLState `22003`. Invalid declarations (`p < 1`, `s < 0`, or `s > p`), such as `DECIMAL(2,5)`, fail during preparation with SQLState `42000`, including for NULL inputs and empty results. LATERAL decimal expressions with unknown precision now use VARCHAR to preserve values across correlated executions.
- Preserve decimal precision and scale through CTEs, derived tables, and aggregate materialization; retain exact integer conversion checks without allocating decimal objects for ordinary integer values.
- Include JParq's own LICENSE at the root of both the thin and fat JARs.
- Fix fat-JAR service descriptor merging, preserve dependency license/notice text, remove dependency module descriptors and stale JAR indexes, and preserve multi-release dependency classes. Centralize driver-aware Hadoop configuration so local Parquet reads work in isolated driver loaders with a foreign context class loader. Add packaged-artifact regression probes for discovery, metadata, all fixture values, GZIP/Snappy/ZSTD, and replacement loaders. Java 21 remains the minimum; Java 25 is best effort. Add optional SQL Workbench/J batch integration coverage. Specific SQL-client GUI workflows remain unverified; see the compatibility record.
- Reject invalid calendar dates and out-of-range clock fields in DATE, TIME, and TIMESTAMP literals and casts instead of rolling them over; retain unpadded SQL fields, valid leap days, fractional times, and ISO date-time input. This includes rejecting end-of-day `24:00:00`: `TIME '24:00:00'` and `TIMESTAMP '2024-06-30 24:00:00'` now fail instead of rolling over to midnight or the next day.
- Adapt to JSqlParser 5.4 AST changes for quantified subqueries, temporal literals, JSON functions, and type-named identifiers; preserve qualified-wildcard token positions, the blank-line parsing fallback, and bounded simple-to-complex parsing. Preserve nested ANY/ALL/SOME subquery parentheses and flexible timestamp/time literal formats. Share identifier-aware parsing with LATERAL and pushdown planning. Reject unsupported JSON_VALUE/JSON_QUERY clauses and extra paths explicitly, and reject unsupported temporal literal types such as TIMESTAMPTZ.
- Account for Parquet 1.18's conservative floating-point range pruning when page indexes lack NaN counts; equality, IN, and eligible predicates on other columns can still prune pages.
- Upgrade dependencies: avro 1.12.1 → 1.12.2, checkstyle 13.3.0 → 14.4.0, hadoop 3.4.3 → 3.5.0, jackson 2.21.1 → 2.22.4, jsqlparser 5.3 → 5.4, junit 6.0.3 → 6.1.3, parquet 1.17.0 → 1.18.1, slf4j 2.0.17 → 2.0.20, and Mockito 5.23.0 → 5.24.0.
- Upgrade Maven build plugins: spotless-maven-plugin 3.4.0 → 3.10.4, maven-compiler-plugin 3.15.0 → 3.16.0, maven-enforcer-plugin 3.6.2 → 3.7.0, extra-enforcer-rules 1.12.0 → 1.12.1, maven-failsafe-plugin 3.5.5 → 3.6.1, maven-jar-plugin 3.5.0 → 3.5.1, maven-surefire-plugin 3.5.5 → 3.6.1, versions-maven-plugin 2.21.0 → 2.23.0, jacoco-maven-plugin 0.8.14 → 0.8.16, central-publishing-maven-plugin 0.10.0 → 0.12.0.
- Deprecate the correlation rewrite and isolation overloads that ignore inner-scope columns; use the schema-aware overloads for unqualified column binding.
- Add opt-in `datasetLayout=hf` multi-file tables for named Hugging Face shards and numeric directory layouts, with strict discovery, lazy schema validation, per-shard pushdown, and aggregated CLI diagnostics; the default `none` layout preserves single-file discovery.
- Reuse shard validation within each prepared statement and discover the catalog once per column-metadata request; report incompatible shard schemas with the differing field path.
- Honor `Statement.cancel()` during aggregation, sorting, join loading, and nested execution, as well as in-flight JDBC `next()` calls. Cancellation returns without waiting for an active physical read and the executing call throws `SQLException`; cleanup follows the current physical read, which with a pushed-down filter can span a shard.
- Report query cancellation with SQLState `57014`, preserve the original cancellation exception through correlated-subquery evaluation, and keep the outer result and cancellation state active between subquery calls.
- Preserve IN precedence for subqueries and value lists throughout derived tables, CTEs, set operations, joins, HAVING, and computed expressions. Evaluate correlated IN with each outer row's values and analyze uncorrelated IN only once per predicate node.
- Resolve unqualified subquery columns against inner inputs before falling back to the outer row or HAVING group, consistently across IN, EXISTS, scalar, and ANY/ALL subqueries; retain these outer dependencies during projection pushdown.
- Bind information_schema subquery columns using their fixed schemas without catalog scans; keep unqualified names in the inner scope when its input columns cannot be determined.
- Preserve WITH declarations inside parenthesized subqueries and derived tables, so local CTE names take precedence over physical tables and inherited CTEs; continue rejecting duplicate declarations in one WITH scope.
- Preserve filters and computed projections in derived tables over CTEs, including joined derived inputs.
- Keep SQL `USER()`/`DATABASE()` contexts isolated during cross-thread cancellation and make result-set closure idempotent.
- **Behavior change:** unreadable table schemas now fail when a statement is prepared, including in the default `none` layout, instead of continuing without pushdown.
- Make CLI `/describe` resolve literal schema/table names before querying column metadata, escaping JDBC wildcards so similarly named tables cannot mix columns or cause unrelated validation failures.
- Support Hugging Face optimized Parquet files written with content-defined chunking and page indexes, verified with committed PyArrow 21.0.0 fixtures and physical page-pruning tests.
- Fix predicate pushdown for SQL NULL negations, date and timestamp bounds, column-name casing, fractional integer bounds, and out-of-range numeric literals.
- Push supported `AND` terms independently, add NULL checks and string-prefix `LIKE` ranges, and support logical-type bounds in `BETWEEN` and `IN`.
- Enable predicate pushdown with `DISTINCT` and safe single-table join conditions; retain the full post-join filter.
- Read only required columns with `ORDER BY`, retaining sort, alias, ordinal, and correlated-subquery dependencies.
- Read nanosecond and local timestamps and float16 values; preserve logical types in JDBC metadata without reading data rows.
- Add `predicatePushdown` and `projectionPushdown` connection properties (both default to `true`), reported by CLI `/info` and statement pushdown diagnostics.
- CLI `/describe` now reports row groups, row counts, and page-index availability.
- Boolean columns can be used directly as predicates (`WHERE active`, `NOT active`, `CASE WHEN active`, and `HAVING active` on grouping columns); non-Boolean predicates are rejected.
- Support `IS [NOT] TRUE/FALSE` in WHERE, HAVING, and Boolean projections.
- Evaluate `BETWEEN` through the SQL conjunction truth table, including NULL bounds.
- Order floating-point values consistently in comparisons, `IN`, `BETWEEN`, quantified predicates, `IS [NOT] DISTINCT FROM`, `ORDER BY`, `MIN`, and `MAX`, which no longer throw for `NaN` or infinities.
- Fix duplicate first rows in queries with window functions and no outer `ORDER BY` or `OFFSET`, which also affected `LIMIT` and aggregates over such queries.
- Execute derived-table sorting and row bounds only in their own query scope, fixing correlated sorting when the qualifier matches the base table name; preserve inner aliases that shadow outer qualifiers.
- Preserve computed Boolean types and SQL NULL values through derived tables, CTEs, and top-level set operations; keep metadata stable for empty and exhausted results.
- Resolve computed join metadata against qualified source columns; preserve the combined schema for empty joins independently of predicate pushdown and exclude hidden predicate inputs from wildcard output.
- Support `IS [NOT] UNKNOWN` in predicates, Boolean projections, and HAVING.
- Apply CTE ordering, DISTINCT, and row bounds only in their own query scope; preserve materialized values and column aliases in wildcard projections, including empty results.
- Evaluate DISTINCT over computed projections after window calculation and before final ordering and row bounds; retain unselected navigation-window inputs during projection pushdown.
- Honor explicit `NULLS FIRST` and `NULLS LAST` in set-operation ordering for labels, ordinals, and expressions.
- **Behavior change:** predicates involving NULL follow SQL three-valued logic. WHERE, JOIN ON, HAVING, CASE WHEN, Boolean projections, and quantified subqueries preserve UNKNOWN until the selection boundary, so negations and NOT IN on nullable columns may return fewer rows. This applies to predicates evaluated by the Java engine and to predicates pushed down to Parquet.
- **Behavior change:** comparisons with `NaN` and infinities return TRUE or FALSE instead of UNKNOWN. Values are ordered `-Infinity` < finite < `+Infinity` < `NaN` (`NaN = NaN`, `-0.0 = 0.0`), `NaN` sorts above all numbers, and results no longer depend on the `predicatePushdown` setting. On `FLOAT` and `DOUBLE` columns only `<`, `<=`, `=`, `IN`, and `BETWEEN` against non-zero literals exactly representable in the column type are pushed to Parquet. Known limitation: `DISTINCT`/`GROUP BY` keep `-0.0` and `0.0` separate.
- **Behavior change:** microsecond and nanosecond timestamps retain full precision. Equality and range comparisons that previously matched due to millisecond truncation may return different rows.
- **Behavior change:** sampled tables disable predicate pushdown so `TABLESAMPLE` runs before `WHERE`. Repeatable sample membership is independent of the pushdown setting.
- Resolve `ORDER BY` ordinals to select-list positions and preserve exact numeric literals beyond the signed-long range.

### 1.3.0, 2026-03-14
- com.fasterxml.jackson.core:jackson-databind ......... 2.20.1 -> 2.21.1
- org.apache.hadoop:hadoop-common ....................... 3.4.2 -> 3.4.3
- org.apache.hadoop:hadoop-mapreduce-client-core ........ 3.4.2 -> 3.4.3
- org.apache.parquet:parquet-avro ..................... 1.16.0 -> 1.17.0
- org.apache.parquet:parquet-hadoop ................... 1.16.0 -> 1.17.0
- org.apache.parquet:parquet-variant .................. 1.16.0 -> 1.17.0
- org.junit.jupiter:junit-jupiter ....................... 6.0.1 -> 6.0.3
- org.mockito:mockito-core ............................ 5.20.0 -> 5.23.0
- improved JDBC compliance for supported statement creation overloads, statement closed-state reporting, and connection validation
- replaced unsupported connection factory sentinel values with proper JDBC exceptions and wrapper behavior
- aligned driver, CLI, and metadata version reporting with manifest-derived runtime metadata
- expanded Parquet pushdown observability with documented `PushdownInfo` reporting and broader pruning coverage tests
- `JParqStatement` no longer exposes its accidental `BasicThreadFactory.Builder` inheritance; downstream code should not rely on that implementation detail

### 1.2.0, 2025-12-08
- add support for batch execution in prepared statements
- Implemented full positional parameter binding for prepared statements with safe literal rendering to block SQL injection.
- add support for named parameters in prepared statements
- several minor bug fixes and improvements
- improved test coverage and add more edge case tests

### 1.1.0, 2025-12-06
- create a fat jar so the driver can be used in tools that require adding a jar to the classpath
- optimize dependency footprint by excluding more transitive dependencies
- improved schema support
  - parquet files in the root dir will have the schema PUBLIC
  - subdirectories correspond to a schema
- Improve test coverage to >= 80%
- Improve metadata support and accuracy
- refactored function support for increased coherence and reduced coupling
- add function mapping from jdbc escape syntax to sql standard function names for numeric, string, datetime, and system functions
- several minor bug fixes and improvements
- Improved support for quoted identifiers throughout the codebase
- added a cli interface for interactive querying

### 1.0.0, 2025-11-24
- Additional Derived Tables support: 
  - LATERAL derived tables
  - VALUES table constructors
  - Support TABLE wrapper for UNNEST table functions
- Complete set-operation coverage.
  - INTERSECT ALL
  - EXCEPT ALL
  - Support for nested set operations
- Add simple schema validation
- Bug fixes to UNNEST, CTE, EXCEPT
- Add SQL compliance test suite to verify that all works 
- support || operator for string and binary concatenations
- support for explicit NULLS FIRST and NULLS LAST in ORDER BY

### 0.11.0, 2025-11-14
- Add ARRAY constructor function support
- Fix column names and types in ResultSetMetaData
- Adhere JParqDatabaseMetaData specifications for getColumns and getTables methods to the JDBC standard
- Add support for derived tables
  - UNNEST with and without ordinality

### 0.10.0, 2025-11-12
- Add support for grouping sets, rollup, and cube in the GROUP BY clause
- Add support for qualified wildcards (table.*) in SELECT statements
- Add support for the ARRAY constructor function to create array literals

### 0.9.0, 2025-11-09
- Add support for Windowing functions i.e:
   - Ranking functions
      - ROW_NUMBER, RANK, DENSE_RANK, PERCENT_RANK, CUME_DIST, NTILE
   -  Aggregate window functions
      - SUM, AVG, MIN, MAX, COUNT
   - Analytic Value/Navigation Functions
      -  LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE
- Add support for JOIN USING clause

### 0.8.0, 2025-11-02
- Add support for CTE (Common Table Expressions)

### 0.7.0, 2025-11-02
- Add support for self joins.
- Add support for UNION, and UNION ALL
- Add support for INTERSECT and EXCEPT

## 0.6.0, 2025-11-01
- Add support for INNER, LEFT, RIGHT, FULL, and CROSS Join

## 0.5.0, 2025-10-31
The following Additional SQL statements are now supported:
- `OFFSET` and `LIMIT` support
- `DISTINCT` support
- Functions support
  - Date functions
  - Aggregate functions (count, sum, avg, max, min)
  - CAST support
  - coalesce (The COALESCE() function returns the first non-null value in a list.)
  - String functions (all SQL standard string function supported)
  - Numeric functions (abs, ceil, floor, round, sqrt, truncate, mod, power, exp, log, rand, sign, sin, cos, tan, asin, acos, atan, atan2, degrees, radians)
- comments (line --) and block (/* */)
- Subquery support
  - In the SELECT, FROM, WHERE, and HAVING Clause
- `GROUP BY` support
  - `COUNT(*)` aggregation
  - `HAVING` clause with conditions
  - support aggregation functions and case statements in the `GROUP BY` and `SELECT` clause
- exists support 
- any and all support

## 0.1.0, 2025-10-25
The following SQL statements are supported:
- `SELECT` with support for
  - `*` to select all columns
  - alias support for columns and tables
- `SELECT` statements with `WHERE` supporting:
  - `BETWEEN`, `IN`, `LIKE` operators
  - `AND`, `OR`, `NOT` logical operators
  - Comparison operators: `=`, `!=`, `<`, `>`, `<=`, `>=`
  - Null checks: `IS NULL`, `IS NOT NULL`
- `ORDER BY` clause with multiple columns and `ASC`/`DESC` options
