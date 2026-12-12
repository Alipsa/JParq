package jparq.engine;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.apache.parquet.filter2.predicate.Statistics;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.PrimitiveComparator;
import org.junit.jupiter.api.Test;
import se.alipsa.jparq.engine.CharacterPredicate;

/**
 * Checks raw UTF-8 equality, safe statistics bounds, and deterministic
 * character predicates.
 */
class CharacterPredicateTest {
  /**
   * Equality removes only trailing ASCII spaces and retains non-ASCII and control
   * characters.
   */
  @Test
  void equalityUsesUtf8Bytes() {
    for (String text : List.of("", "a", "😀", "a\t", "a\u00a0")) {
      var predicate = new CharacterPredicate(text + " ", "=");
      assertTrue(predicate.keep(Binary.fromString(text)));
      assertTrue(predicate.keep(Binary.fromString(text + "  ")));
      assertFalse(predicate.keep(Binary.fromString(text + "!")));
      assertFalse(predicate.keep(Binary.fromString(text + "\u0001")));
      assertFalse(predicate.keep(null));
    }
  }

  /**
   * Equality bounds retain padded matches and reject groups outside their
   * containing binary interval.
   */
  @Test
  void equalityStatisticsAreConservative() {
    var predicate = new CharacterPredicate("a  ", "=");
    assertTrue(predicate.canDrop(bounds("", "`")));
    assertTrue(predicate.canDrop(bounds("a!", "z")));
    for (String text : List.of("a", "a ", "a   ", "a\u0001", "a \u0001")) {
      assertFalse(predicate.canDrop(bounds(text, text)), text);
    }
    assertFalse(predicate.inverseCanDrop(bounds("a", "a ")));
    assertFalse(new CharacterPredicate("a", "<").canDrop(bounds("z", "zz")));
    assertTrue(new CharacterPredicate("a", ">").keep(Binary.fromString("a!")));
  }

  /** Equivalent predicates have stable diagnostics and value equality. */
  @Test
  void diagnosticsAndEqualityAreStable() {
    var first = new CharacterPredicate("O'Brien ", "=");
    var second = new CharacterPredicate("O'Brien", "=");
    assertEquals("character = 'O''Brien'", first.toString());
    assertEquals(first, second);
    assertEquals(first.hashCode(), second.hashCode());
    assertNotEquals(first, new CharacterPredicate("O'Brien", "<>"));
    assertNotEquals(first, new CharacterPredicate("other", "="));
    assertNotEquals(first, null);
  }

  /**
   * Creates the unsigned UTF-8 bounds used by Parquet character statistics.
   *
   * @param min
   *          lower bound
   * @param max
   *          upper bound
   * @return comparison statistics
   */
  private Statistics<Binary> bounds(String min, String max) {
    return new Statistics<>(Binary.fromString(min), Binary.fromString(max),
        PrimitiveComparator.UNSIGNED_LEXICOGRAPHICAL_BINARY_COMPARATOR);
  }
}
