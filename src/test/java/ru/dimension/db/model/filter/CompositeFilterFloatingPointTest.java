package ru.dimension.db.model.filter;

import java.util.List;
import org.junit.jupiter.api.Test;
import ru.dimension.db.metadata.DataType;
import ru.dimension.db.model.CompareFunction;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CSType;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.model.profile.cstype.SType;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * String comparison of FLOAT/DOUBLE filter values must not depend on how the value is stored:
 * a RAW double may arrive as scientific notation ("1.740759767E9"), an ENUM-backed value as a
 * plain number ("1740759767"), and a saved filter value may use either form.
 */
public class CompositeFilterFloatingPointTest {

  private static CProfile numberProfile(CType cType) {
    return CProfile.builder()
        .colId(1)
        .colName("WAIT_CLASS_ID")
        .colDbTypeName("NUMBER")
        .csType(CSType.builder().sType(SType.RAW).dType(DataType.NUMBER).cType(cType).build())
        .build();
  }

  private static CompositeFilter condition(CProfile profile, String filterValue) {
    return new CompositeFilter(
        List.of(new FilterCondition(profile, new String[]{filterValue}, CompareFunction.EQUAL)),
        LogicalOperator.AND);
  }

  private static CompositeFilter contain(CProfile profile, String filterValue) {
    return new CompositeFilter(
        List.of(new FilterCondition(profile, new String[]{filterValue}, CompareFunction.CONTAIN)),
        LogicalOperator.AND);
  }

  @Test
  public void savedFilterMatchesRawScientificAndEnumPlainValues() {
    CProfile profile = numberProfile(CType.DOUBLE);

    for (String filterValue : new String[]{"1740759767", "1740759767.0", "1.740759767E9"}) {
      CompositeFilter filter = condition(profile, filterValue);
      assertTrue(filter.test(new String[]{"1.740759767E9"}), "RAW value, filter " + filterValue);
      assertTrue(filter.test(new String[]{"1740759767"}), "ENUM value, filter " + filterValue);
      assertTrue(filter.test(new String[]{"1740759767.0"}), "canonical value, filter " + filterValue);
    }
  }

  @Test
  public void otherValueStillDoesNotMatch() {
    CProfile profile = numberProfile(CType.DOUBLE);

    CompositeFilter filter = condition(profile, "1740759767");

    assertFalse(filter.test(new String[]{"1740759768"}));
    assertFalse(filter.test(new String[]{"1740759768.0"}));
  }

  @Test
  public void nonNumericTypesAreComparedVerbatim() {
    CProfile profile = CProfile.builder()
        .colId(1)
        .colName("S")
        .colDbTypeName("VARCHAR")
        .csType(CSType.builder().sType(SType.RAW).dType(DataType.VARCHAR).cType(CType.STRING).build())
        .build();

    CompositeFilter filter = condition(profile, "abc");

    assertTrue(filter.test(new String[]{"abc"}));
    assertFalse(filter.test(new String[]{"abd"}));
  }

  @Test
  public void containMatchesPartOfRawScientificAndEnumValues() {
    CProfile profile = numberProfile(CType.DOUBLE);

    for (String filterValue : new String[]{"410830", "7767", "083077"}) {
      CompositeFilter filter = contain(profile, filterValue);
      assertTrue(filter.test(new String[]{"4.108307767E9"}), "RAW value, contains " + filterValue);
      assertTrue(filter.test(new String[]{"4108307767"}), "ENUM value, contains " + filterValue);
      assertTrue(filter.test(new String[]{"4108307767.0"}), "canonical value, contains " + filterValue);
    }

    assertTrue(contain(profile, "4.108307767E9").test(new String[]{"4108307767.0"}));
    assertFalse(contain(profile, "9999").test(new String[]{"4.108307767E9"}));
  }
}
