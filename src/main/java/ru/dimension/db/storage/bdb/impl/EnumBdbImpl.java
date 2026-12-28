package ru.dimension.db.storage.bdb.impl;

import com.sleepycat.persist.EntityStore;
import com.sleepycat.persist.PrimaryIndex;
import java.io.IOException;
import java.util.Objects;
import lombok.extern.log4j.Log4j2;
import org.xerial.snappy.Snappy;
import ru.dimension.db.metadata.CompressType;
import ru.dimension.db.storage.EnumDAO;
import ru.dimension.db.storage.bdb.QueryBdbApi;
import ru.dimension.db.storage.bdb.entity.ColumnKey;
import ru.dimension.db.storage.bdb.entity.column.EColumn;
import ru.dimension.db.storage.helper.EnumHelper;
import ru.dimension.db.util.CachedLastLinkedHashMap;

/**
 * ENUM blocks follow the same duplicate-blockId policy as {@link RawBdbImpl}: identical content
 * is an idempotent no-op, different content of the same block is merged (values appended).
 */
@Log4j2
public class EnumBdbImpl extends QueryBdbApi implements EnumDAO {

  private static final int MAX_ENUM_VALUES = 256;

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

    if (this.primaryIndexEnumColumn.putNoOverwrite(eColumn)) {
      return eColumn;
    }

    EColumn existing = this.primaryIndexEnumColumn.get(columnKey);
    if (existing == null) {
      throw new IllegalStateException(
          "Enum block already exists but cannot be read: tableId=" + tableId
              + ", blockId=" + blockId + ", colId=" + colId);
    }
    if (Objects.equals(existing, eColumn)) {
      return existing;
    }
    if (existing.getCompressionType() != eColumn.getCompressionType()) {
      throw new IllegalStateException(
          "Cannot merge enum block with different compression types (" + existing.getCompressionType()
              + " vs " + eColumn.getCompressionType() + "): " + columnKey);
    }

    EColumn merged = mergeEColumn(existing, eColumn, values, data);
    this.primaryIndexEnumColumn.put(merged);
    return merged;
  }

  /**
   * Decodes both blocks to dictionary indexes, concatenates them and re-encodes with a
   * dictionary that keeps the existing entries first (codes are issued from
   * {@code Byte.MIN_VALUE} in insertion order, same as {@link EnumHelper#getByteValue}).
   */
  private EColumn mergeEColumn(EColumn existing, EColumn fresh, int[] freshValues, byte[] freshData)
      throws IOException {
    int[] existingValues = decodeIndexes(existing);
    int[] appendedValues = new int[freshValues.length == 0 ? 0 : freshData.length];
    for (int i = 0; i < appendedValues.length; i++) {
      appendedValues[i] = freshValues[freshData[i] - Byte.MIN_VALUE];
    }

    CachedLastLinkedHashMap<Integer, Byte> dictionary = new CachedLastLinkedHashMap<>();
    for (int value : existingValues) {
      dictionary.putIfAbsent(value, (byte) (Byte.MIN_VALUE + dictionary.size()));
    }
    byte[] merged = new byte[existingValues.length + appendedValues.length];
    for (int i = 0; i < existingValues.length; i++) {
      merged[i] = dictionary.get(existingValues[i]);
    }
    for (int i = 0; i < appendedValues.length; i++) {
      int value = appendedValues[i];
      Byte code = dictionary.get(value);
      if (code == null) {
        if (dictionary.size() >= MAX_ENUM_VALUES) {
          throw new IllegalStateException(
              "Merged enum block exceeds " + MAX_ENUM_VALUES + " distinct values: "
                  + existing.getColumnKey());
        }
        code = (byte) (Byte.MIN_VALUE + dictionary.size());
        dictionary.put(value, code);
      }
      merged[existingValues.length + i] = code;
    }

    int[] dictionaryValues = new int[dictionary.size()];
    int i = 0;
    for (Integer value : dictionary.keySet()) {
      dictionaryValues[i++] = value;
    }

    CompressType compression = fresh.getCompressionType();
    EColumn result = new EColumn();
    result.setColumnKey(existing.getColumnKey());
    result.setCompressionType(compression);
    result.setValues(dictionaryValues);
    result.setDataByte(CompressType.BYTE.equals(compression) ? Snappy.compress(merged) : merged);
    return result;
  }

  /** Dictionary indexes of a block as stored (codes are relative to {@code Byte.MIN_VALUE}). */
  private int[] decodeIndexes(EColumn eColumn) {
    byte[] data;
    if (isNotBlockCompressed(eColumn)) {
      data = eColumn.getDataByte();
    } else {
      try {
        data = Snappy.uncompress(eColumn.getDataByte());
      } catch (IOException e) {
        throw new RuntimeException(
            "Failed to uncompress enum block for " + eColumn.getColumnKey(), e);
      }
    }
    if (data == null || eColumn.getValues() == null) {
      return new int[0];
    }
    int[] indexes = new int[data.length];
    for (int i = 0; i < data.length; i++) {
      indexes[i] = EnumHelper.getIndexValue(eColumn.getValues(), data[i]);
    }
    return indexes;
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
