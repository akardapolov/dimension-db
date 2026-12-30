package ru.dimension.db.handler;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import ru.dimension.db.model.MetaModel;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Table id allocation must not wrap silently: after the last free id
 * it must fail loudly instead of reusing an id of an existing table.
 */
public class MetaModelHandlerTest {

  private MetaModel metaModelWith(int... tableIds) {
    MetaModel metaModel = new MetaModel();
    Map<String, MetaModel.TableMetadata> metadata = new HashMap<>();
    int i = 0;
    for (int id : tableIds) {
      metadata.put("table" + i++, new MetaModel.TableMetadata().setTableId((byte) id));
    }
    metaModel.setMetadata(metadata);
    return metaModel;
  }

  @Test
  public void emptyModelAllocatesFirstId() {
    assertEquals(Byte.MIN_VALUE, MetaModelHandler.getNextInternalTableId(metaModelWith()));
  }

  @Test
  public void allocatesNextFreeId() {
    byte next = MetaModelHandler.getNextInternalTableId(metaModelWith(-128, -127, -108));
    assertEquals(-107, next);
  }

  @Test
  public void allocatesAcrossByteWrap() {
    byte next = MetaModelHandler.getNextInternalTableId(metaModelWith(-1, 0));
    assertEquals(1, next);
  }

  @Test
  public void throwsWhenAllIdsAllocated() {
    MetaModel metaModel = metaModelWith(Byte.MAX_VALUE);
    assertThrows(IllegalStateException.class,
                 () -> MetaModelHandler.getNextInternalTableId(metaModel));
  }

  @Test
  public void nullTableIdIsIgnored() {
    MetaModel metaModel = new MetaModel();
    metaModel.setMetadata(new HashMap<>(
        Map.of("a", new MetaModel.TableMetadata().setTableId((byte) 5))));
    metaModel.getMetadata().put("b", new MetaModel.TableMetadata());

    assertEquals(6, MetaModelHandler.getNextInternalTableId(metaModel));
  }
}
