package ru.dimension.db.model.filter;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.function.Predicate;
import lombok.Getter;
import ru.dimension.db.model.CompareFunction;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.service.mapping.FloatingPointFormat;

@Getter
public class CompositeFilter {
  private final List<FilterCondition> conditions;
  private final LogicalOperator operator;
  private final transient Predicate<String[]> combinedPredicate;

  public CompositeFilter(List<FilterCondition> conditions, LogicalOperator operator) {
    this.conditions = conditions;
    this.operator = operator;
    this.combinedPredicate = createCombinedPredicate();
  }

  private Predicate<String[]> createCombinedPredicate() {
    if (conditions == null || conditions.isEmpty()) {
      return values -> true; // No filtering
    }

    List<Predicate<String[]>> predicates = new ArrayList<>();
    for (int i = 0; i < conditions.size(); i++) {
      final int index = i;
      FilterCondition condition = conditions.get(i);
      CType cType = condition.getCProfile() != null && condition.getCProfile().getCsType() != null
          ? condition.getCProfile().getCsType().getCType() : null;
      CompareFunction function = condition.getCompareFunction();
      String[] data = condition.getFilterData();
      boolean matchAll = data == null || data.length == 0;
      String[] expected = matchAll ? new String[0] : Arrays.stream(data)
          .filter(Objects::nonNull)
          .map(f -> prepare(f, function, cType))
          .toArray(String[]::new);
      predicates.add(values -> {
        if (values == null || index >= values.length) {
          return false;
        }
        if (matchAll) {
          return true;
        }
        String value = values[index];
        return value != null
            && matches(FloatingPointFormat.format(value, cType), expected, function);
      });
    }

    if (operator == LogicalOperator.AND) {
      return predicates.stream().reduce(Predicate::and).orElse(values -> true);
    } else {
      return predicates.stream().reduce(Predicate::or).orElse(values -> true);
    }
  }

  public boolean test(String[] values) {
    if (values == null) {
      return conditions == null || conditions.isEmpty();
    }
    return combinedPredicate.test(values);
  }

  private static String prepare(String filter, CompareFunction function, CType cType) {
    if (function != CompareFunction.CONTAIN) {
      return FloatingPointFormat.format(filter, cType);
    }
    boolean scientific = filter.indexOf('E') >= 0 || filter.indexOf('e') >= 0;
    return (scientific ? FloatingPointFormat.format(filter, cType) : filter).toLowerCase(Locale.ROOT);
  }

  private static boolean matches(String value, String[] expected, CompareFunction function) {
    return switch (function) {
      case EQUAL -> Arrays.asList(expected).contains(value);
      case CONTAIN -> {
        String lower = value.toLowerCase(Locale.ROOT);
        yield Arrays.stream(expected).anyMatch(lower::contains);
      }
      default -> throw new IllegalArgumentException("Unsupported CompareFunction: " + function);
    };
  }
}
