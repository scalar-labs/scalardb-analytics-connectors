package com.scalar.db.analytics.connector;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * The names a namespace or table list matches: every name, or a set of names, each matched exactly
 * as the source reports it, without case folding or patterns ("Metadata requests" in the connector
 * contract). A filter of no names matches none.
 */
public final class NameFilter {
  private static final NameFilter ALL = new NameFilter(null);

  /** The names, or null for every name. */
  private final Set<String> names;

  private NameFilter(Set<String> names) {
    this.names = names;
  }

  /** Returns the filter that matches every name. */
  public static NameFilter all() {
    return ALL;
  }

  /** Returns the filter that matches exactly these names. */
  public static NameFilter of(String... names) {
    return of(Arrays.asList(Objects.requireNonNull(names, "names")));
  }

  /** Returns the filter that matches exactly these names. */
  public static NameFilter of(Collection<String> names) {
    Set<String> copy = new LinkedHashSet<>();
    for (String name : Objects.requireNonNull(names, "names")) {
      copy.add(Objects.requireNonNull(name, "a name is null"));
    }
    return new NameFilter(Collections.unmodifiableSet(copy));
  }

  /** Returns the names matched, or empty for the filter that matches every name. */
  public Optional<Set<String>> names() {
    return Optional.ofNullable(names);
  }

  /** Returns the names as the JNI library receives them: null for every name. */
  String[] toArray() {
    return names == null ? null : names.toArray(new String[0]);
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof NameFilter && Objects.equals(names, ((NameFilter) other).names);
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(names);
  }

  @Override
  public String toString() {
    return names == null ? "NameFilter.all()" : "NameFilter" + names;
  }
}
