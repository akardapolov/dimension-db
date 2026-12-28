package ru.dimension.db.storage.bdb.entity.column;

import com.sleepycat.persist.model.Entity;
import com.sleepycat.persist.model.PrimaryKey;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import ru.dimension.db.metadata.CompressType;
import ru.dimension.db.storage.bdb.entity.ColumnKey;

@Entity
@AllArgsConstructor
@NoArgsConstructor
@Data
@Builder
public class HColumn {

  @PrimaryKey
  private ColumnKey columnKey;

  @Builder.Default
  private CompressType compressionType = CompressType.NONE;

  private int[][] data;

  private byte[] keysCompressed;

  private byte[] valuesCompressed;
}
