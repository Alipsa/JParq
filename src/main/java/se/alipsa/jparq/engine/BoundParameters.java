package se.alipsa.jparq.engine;

/**
 * Marks executions that compare or subtract JDBC bound parameters. JParq
 * renders a bound value as a literal of its Java type and does not derive a
 * declared type for the parameter yet (#751), so a bound {@link java.sql.Date}
 * against a TIMESTAMP column reaches the engine as DATE paired with TIMESTAMP.
 * Rejecting such mixed-field operands (ISO/IEC 9075-2:2011, 4.6.2; #375) would
 * break the common JDBC idiom of binding a narrower temporal value, so while
 * this mark is active the engine keeps the pre-#375 promotion rules for bound
 * values instead of raising SQLState 42000.
 *
 * <p>
 * The mark covers the whole execution of a parameterized statement, including
 * prepare-time evaluation of the rendered statement, nested statements, and
 * lazily read rows, and follows the thread-local scope pattern of
 * {@link se.alipsa.jparq.engine.function.StatementTime}: it is opened at every
 * execution and result-set boundary and lifted when that scope closes. A
 * parameterized execution relaxes the mixed-field check for the whole
 * execution, not only for the operands rendered from parameters, because the
 * rendered SQL no longer records which literals came from parameters; deriving
 * parameter types and casting bound values is tracked in #751.
 */
public final class BoundParameters {
  private static final ThreadLocal<Boolean> ACTIVE = new ThreadLocal<>();
  private static final Scope NO_OP = new Scope(null, false);

  private BoundParameters() {
  }

  /**
   * Reports whether the current thread evaluates a parameterized execution.
   *
   * @return whether bound parameters are active on this thread
   */
  public static boolean active() {
    return Boolean.TRUE.equals(ACTIVE.get());
  }

  /**
   * Opens the mark for one execution unless the execution has no bound
   * parameters.
   *
   * @param cancellation
   *          execution state shared with nested work, or null outside execution
   * @return scope restoring the calling thread's previous mark; a no-op scope
   *         when the execution has no bound parameters
   */
  public static Scope openFor(QueryCancellation cancellation) {
    if (cancellation == null || !cancellation.boundParameters()) {
      return NO_OP;
    }
    Boolean previous = ACTIVE.get();
    ACTIVE.set(true);
    return new Scope(previous, true);
  }

  /** Restores the calling thread's previous mark. */
  public static final class Scope implements AutoCloseable {
    private final Boolean previous;
    private final boolean restore;

    /**
     * Retains the mark to restore.
     *
     * @param previous
     *          enclosing execution's mark, or null
     * @param restore
     *          whether closing this scope restores thread state
     */
    private Scope(Boolean previous, boolean restore) {
      this.previous = previous;
      this.restore = restore;
    }

    /** Restores the previous mark and removes unused thread state. */
    @Override
    public void close() {
      if (!restore) {
        return;
      }
      if (previous == null) {
        ACTIVE.remove();
      } else {
        ACTIVE.set(previous);
      }
    }
  }
}
