package ru.dimension.db.handler;

import java.util.Objects;
import lombok.extern.log4j.Log4j2;
import ru.dimension.db.model.MetaModel;

@Log4j2
public class MetaModelHandler {

  public static byte getNextInternalTableId(MetaModel metaModel) {
    int max = metaModel.getMetadata().values().stream()
        .map(MetaModel.TableMetadata::getTableId)
        .filter(Objects::nonNull)
        .mapToInt(Byte::intValue)
        .max()
        .orElse(Byte.MIN_VALUE - 1);

    if (max >= Byte.MAX_VALUE) {
      throw new IllegalStateException(
          "No free table id: the highest allocated id (" + Byte.MAX_VALUE + ") is reached");
    }

    return (byte) (max + 1);
  }
}
