package se.alipsa.jparq.engine;

/**
 * Default character collation, comparing shorter operands as if padded with
 * U+0020.
 */
public final class PadSpaceCollation {
  /** Prevents utility construction. */
  private PadSpaceCollation() {
  }

  /**
   * Compares character strings with virtual trailing spaces without changing
   * their values.
   *
   * @param left
   *          non-null left operand
   * @param right
   *          non-null right operand
   * @return negative, zero, or positive according to the padded character order
   */
  public static int compare(String left, String right) {
    int length = Math.max(left.length(), right.length());
    for (int index = 0; index < length; index++) {
      char first = index < left.length() ? left.charAt(index) : ' ';
      char second = index < right.length() ? right.charAt(index) : ' ';
      if (first != second) {
        return Character.compare(first, second);
      }
    }
    return 0;
  }

  /**
   * Builds a hash key consistent with character equality, removing only trailing
   * U+0020 spaces.
   *
   * @param text
   *          non-null character value
   * @return equality key, reusing the input when no spaces are removed
   */
  public static String key(String text) {
    int end = text.length();
    while (end > 0 && text.charAt(end - 1) == ' ') {
      end--;
    }
    return end == text.length() ? text : text.substring(0, end);
  }
}
