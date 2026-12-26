package ru.dimension.db.storage.format;

import lombok.Builder;
import lombok.Getter;
import ru.dimension.db.storage.Converter;
import ru.dimension.db.storage.EnumDAO;
import ru.dimension.db.storage.HistogramDAO;
import ru.dimension.db.storage.RawDAO;
import ru.dimension.db.storage.format.registry.StorageReaderRegistry;
import ru.dimension.db.storage.format.registry.StorageWriterRegistry;

@Getter
@Builder
public class StorageContext {
  private final byte tableId;
  private final long blockId;
  private final long[] timestamps;
  private final RawDAO rawDAO;
  private final EnumDAO enumDAO;
  private final HistogramDAO histogramDAO;
  private final Converter converter;
  private final boolean compressionEnabled;

  /**
    * Rows already stored in the block (two batches may share the same blockId). Non-zero when
    * the block exists and the new batch is appended to it; histogram runs are shifted by it.
    */
  @Builder.Default
  private final int existingBlockRowCount = 0;

  private final StorageReaderRegistry readRegistry;
  private final StorageWriterRegistry writeRegistry;
}
