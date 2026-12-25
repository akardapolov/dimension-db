package ru.dimension.db.storage.bdb.impl;

import com.sleepycat.persist.EntityStore;
import com.sleepycat.persist.PrimaryIndex;
import java.io.IOException;
import lombok.extern.log4j.Log4j2;
import org.xerial.snappy.Snappy;
import ru.dimension.db.metadata.CompressType;
import ru.dimension.db.storage.EnumDAO;
import ru.dimension.db.storage.bdb.QueryBdbApi;
import ru.dimension.db.storage.bdb.entity.ColumnKey;
import ru.dimension.db.storage.bdb.entity.column.EColumn;

@Log4j2
public class EnumBdbImpl extends QueryBdbApi implements EnumDAO {

  private final PrimaryIndex<ColumnKey, EColumn> primaryIndexEnumColumn;

  public EnumBdbImpl(EntityStore store) {
    this.primaryIndexEnumColumn = store.getPrimaryIndex(ColumnKey.class, EColumn.class);
  }

  @Override
  public EColumn putEColumn(byte tableId,
                            long blockId,
                            int colId,
                            int[] values,
                            byte[] data,
                            boolean compression)
      throws IOException {
    ColumnKey columnKey = ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build();

    EColumn eColumn = new EColumn();
    eColumn.setColumnKey(columnKey);
    eColumn.setCompressionType(compression ? CompressType.BYTE : CompressType.NONE);
    eColumn.setValues(values);
    eColumn.setDataByte(compression ? Snappy.compress(data) : data);

    EColumn existing = this.primaryIndexEnumColumn.get(columnKey);
    if (existing != null) {
      if (!enumColumnEquals(existing, eColumn)) {
        throw new IllegalStateException(
            "Enum block already exists with different data: tableId=" + tableId
                + ", blockId=" + blockId + ", colId=" + colId);
      }
      return existing;
    }

    if (!this.primaryIndexEnumColumn.putNoOverwrite(eColumn)) {
      throw new IllegalStateException(
          "Enum block already exists: tableId=" + tableId + ", blockId=" + blockId + ", colId=" + colId);
    }

    return eColumn;
  }

  private static boolean enumColumnEquals(EColumn a, EColumn b) {
    return a.getCompressionType() == b.getCompressionType()
        && java.util.Arrays.equals(a.getValues(), b.getValues())
        && java.util.Arrays.equals(a.getDataByte(), b.getDataByte());
  }

  @Override
  public EColumn getEColumnValues(byte tableId,
                                  long blockId,
                                  int colId) {
    EColumn eColumn =
        this.primaryIndexEnumColumn.get(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build());

    if (eColumn == null) {
      throw new IllegalStateException(
          "No enum block found for t::b::c -> " + tableId + "::" + blockId + "::" + colId);
    }

    if (isNotBlockCompressed(eColumn)) {
      return eColumn;
    }

    byte[] unCompressed;
    try {
      unCompressed = Snappy.uncompress(eColumn.getDataByte());
    } catch (IOException e) {
      throw new RuntimeException(
          "Failed to uncompress enum block for t::b::c -> " + tableId + "::" + blockId + "::" + colId, e);
    }
    eColumn.setDataByte(unCompressed);

    return eColumn;
  }
}
