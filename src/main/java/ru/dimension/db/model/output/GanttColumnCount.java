package ru.dimension.db.model.output;

import java.util.HashMap;
import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Builder.Default;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@NoArgsConstructor
@Data
@Builder(toBuilder = true)
@EqualsAndHashCode(onlyExplicitlyIncluded = true)
public class GanttColumnCount {

  @EqualsAndHashCode.Include
  private String key;

  @Default
  private Map<String, Integer> gantt = new HashMap<>();
}
