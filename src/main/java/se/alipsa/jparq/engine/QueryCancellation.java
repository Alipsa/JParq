package se.alipsa.jparq.engine;

import java.io.IOException;
import java.sql.SQLException;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import se.alipsa.jparq.engine.function.StatementTime;

/**
 * Shares cancellation across planning, execution, nested queries, and returned
 * results. Also owns the datetime snapshot for that execution.
 */
public final class QueryCancellation {
  /** SQLState identifying a canceled query. */
  public static final String SQL_STATE = "57014";
  private static final String CANCELED_MESSAGE = "Statement was canceled";
  private final Set<RecordReader> readers = new HashSet<>();
  private volatile boolean canceled;
  private volatile boolean boundParameters;
  private final StatementTime statementTime = new StatementTime();

  /**
   * Returns the datetime snapshot shared by this execution and its nested work.
   *
   * @return statement datetime snapshot
   */
  public StatementTime statementTime() {
    return statementTime;
  }

  /**
   * Returns whether this execution renders JDBC bound parameters as literals of
   * their Java types.
   *
   * @return whether bound parameters are part of this execution
   */
  public boolean boundParameters() {
    return boundParameters;
  }

  /**
   * Marks this execution as evaluating JDBC bound parameters. JParq does not
   * derive a declared type for a bound parameter yet (#751), so the execution
   * keeps the pre-#375 promotion rules for mixed-field datetime operands instead
   * of rejecting them (#375). The mark must be set before the execution and its
   * result sets open their thread-local scopes.
   */
  public void markBoundParameters() {
    boundParameters = true;
  }

  /**
   * Creates the JDBC exception used at every cancellation boundary.
   *
   * @return cancellation exception with SQLState 57014
   */
  public static SQLException canceledException() {
    return new SQLException(CANCELED_MESSAGE, SQL_STATE);
  }

  /**
   * Finds a marked cancellation through evaluator and subquery wrappers.
   *
   * @param failure
   *          exception chain to inspect
   * @return the original cancellation exception, if present
   */
  public static Optional<SQLException> findCancellation(Throwable failure) {
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    Throwable current = failure;
    while (current != null && visited.add(current)) {
      if (current instanceof SQLException sql && SQL_STATE.equals(sql.getSQLState())) {
        return Optional.of(sql);
      }
      current = current.getCause();
    }
    return Optional.empty();
  }

  /**
   * Rejects continued execution after a cancellation request.
   *
   * @throws SQLException
   *           if this execution was canceled
   */
  public void checkCanceled() throws SQLException {
    if (canceled) {
      throw canceledException();
    }
  }

  /**
   * Registers an input and checks cancellation before and after every read.
   *
   * @param reader
   *          input whose ownership is transferred to the returned wrapper
   * @return cancelable input retaining any join column mappings
   * @throws SQLException
   *           if cancellation already occurred
   */
  public RecordReader track(RecordReader reader) throws SQLException {
    var tracked = new Input(reader);
    synchronized (this) {
      if (!canceled) {
        readers.add(tracked);
        return tracked;
      }
    }
    try {
      tracked.close();
    } catch (IOException exception) {
      throw new SQLException(CANCELED_MESSAGE, SQL_STATE, exception);
    }
    throw canceledException();
  }

  /**
   * Publishes cancellation and closes registered inputs outside the state lock.
   *
   * @throws SQLException
   *           if an input cannot be closed
   */
  public void cancel() throws SQLException {
    List<RecordReader> inputs;
    synchronized (this) {
      canceled = true;
      inputs = List.copyOf(readers);
    }
    SQLException failure = null;
    for (RecordReader input : inputs) {
      try {
        input.close();
      } catch (IOException exception) {
        if (failure == null) {
          failure = new SQLException("Failed to close canceled input", SQL_STATE, exception);
        } else {
          failure.addSuppressed(exception);
        }
      }
    }
    if (failure != null) {
      throw failure;
    }
  }

  /** Checks cancellation at physical and materialized reader boundaries. */
  private final class Input implements RecordReader, ColumnMappingProvider {
    private final RecordReader delegate;
    private final AtomicBoolean closed = new AtomicBoolean();

    /**
     * Wraps one owned input.
     *
     * @param delegate
     *          input reader
     */
    private Input(RecordReader delegate) {
      this.delegate = delegate;
    }

    @Override
    public GenericRecord read() throws IOException {
      checkReadCanceled();
      GenericRecord row = delegate.read();
      checkReadCanceled();
      return row;
    }

    /**
     * Reports cancellation through the reader interface instead of returning EOF.
     *
     * @throws IOException
     *           if the execution was canceled
     */
    private void checkReadCanceled() throws IOException {
      if (canceled) {
        throw new IOException(CANCELED_MESSAGE, canceledException());
      }
    }

    @Override
    public Schema schema() {
      return delegate.schema();
    }

    @Override
    public void close() throws IOException {
      if (closed.compareAndSet(false, true)) {
        synchronized (QueryCancellation.this) {
          readers.remove(this);
        }
        delegate.close();
      }
    }

    @Override
    public Map<String, Map<String, String>> qualifierColumnMapping() {
      return delegate instanceof ColumnMappingProvider provider ? provider.qualifierColumnMapping() : Map.of();
    }

    @Override
    public Map<String, String> unqualifiedColumnMapping() {
      return delegate instanceof ColumnMappingProvider provider ? provider.unqualifiedColumnMapping() : Map.of();
    }
  }
}
