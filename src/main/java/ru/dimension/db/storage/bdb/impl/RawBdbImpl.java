package ru.dimension.db.storage.bdb.impl;

import com.sleepycat.persist.EntityCursor;
import com.sleepycat.persist.EntityStore;
import com.sleepycat.persist.PrimaryIndex;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import lombok.extern.log4j.Log4j2;
import org.xerial.snappy.Snappy;
import ru.dimension.db.metadata.CompressType;
import ru.dimension.db.model.GranularityFunction;
import ru.dimension.db.model.GroupFunction;
import ru.dimension.db.model.OrderBy;
import ru.dimension.db.model.PercentileFunction;
import ru.dimension.db.model.filter.CompositeFilter;
import ru.dimension.db.model.output.GanttColumnCount;
import ru.dimension.db.model.output.GanttColumnSum;
import ru.dimension.db.model.output.StackedColumn;
import ru.dimension.db.model.profile.CProfile;
import ru.dimension.db.model.profile.cstype.CType;
import ru.dimension.db.sql.BatchResultSet;
import ru.dimension.db.storage.RawDAO;
import ru.dimension.db.storage.bdb.QueryBdbApi;
import ru.dimension.db.storage.bdb.entity.ColumnKey;
import ru.dimension.db.storage.bdb.entity.Metadata;
import ru.dimension.db.storage.bdb.entity.MetadataKey;
import ru.dimension.db.storage.bdb.entity.column.RColumn;
import ru.dimension.db.service.mapping.Mapper;
import ru.dimension.db.util.CachedLastLinkedHashMap;

@Log4j2
public class RawBdbImpl extends QueryBdbApi implements RawDAO {

  /**
   * Two batches may start with the same timestamp, i.e. share the same blockId. Re-writing
   * identical content is an idempotent no-op (retry after a failure); different content is merged
   * into the existing block (values are appended), so nothing is lost. The same policy is applied
   * by {@link EnumBdbImpl} and {@link HistogramBdbImpl}; the caller ({@code StoreServiceImpl})
   * keeps the storage type of every column identical to the existing block.
   *
   * <p>Concurrent writers to the same table must be serialized by the caller (one writer per table):
   * the read-modify-write of a merge is not transactional.
   */
  private final PrimaryIndex<MetadataKey, Metadata> primaryIndex;
  private final PrimaryIndex<ColumnKey, RColumn> primaryIndexDataColumn;

  private static final int MIGRATION_PROGRESS_EVERY = 5000;

  public RawBdbImpl(EntityStore store) {
    this.primaryIndex = store.getPrimaryIndex(MetadataKey.class, Metadata.class);
    this.primaryIndexDataColumn = store.getPrimaryIndex(ColumnKey.class, RColumn.class);
  }

  /** Block merge: unions the column lists of two block headers. */
  private static Metadata mergeMetadata(Metadata existing, Metadata fresh) {
    LinkedHashMap<Integer, Byte> rawColumns = new LinkedHashMap<>();
    int[] oldIds = existing.getRawColIds() == null ? new int[0] : existing.getRawColIds();
    byte[] oldKeys = existing.getRawCTypeKeys() == null ? new byte[0] : existing.getRawCTypeKeys();
    for (int i = 0; i < oldIds.length; i++) {
      rawColumns.put(oldIds[i], i < oldKeys.length ? oldKeys[i] : 0);
    }
    int[] newIds = fresh.getRawColIds() == null ? new int[0] : fresh.getRawColIds();
    byte[] newKeys = fresh.getRawCTypeKeys() == null ? new byte[0] : fresh.getRawCTypeKeys();
    for (int i = 0; i < newIds.length; i++) {
      rawColumns.putIfAbsent(newIds[i], i < newKeys.length ? newKeys[i] : 0);
    }

    int[] rawColIds = rawColumns.keySet().stream().mapToInt(Integer::intValue).toArray();
    byte[] rawCTypeKeys = new byte[rawColIds.length];
    int i = 0;
    for (Byte key : rawColumns.values()) {
      rawCTypeKeys[i++] = key;
    }

    return Metadata.builder()
        .metadataKey(existing.getMetadataKey())
        .rawCTypeKeys(rawCTypeKeys)
        .rawColIds(rawColIds)
        .enumColIds(union(existing.getEnumColIds(), fresh.getEnumColIds()))
        .histogramColIds(union(existing.getHistogramColIds(), fresh.getHistogramColIds()))
        .build();
  }

  private static int[] union(int[] a, int[] b) {
    LinkedHashSet<Integer> set = new LinkedHashSet<>();
    if (a != null) for (int v : a) set.add(v);
    if (b != null) for (int v : b) set.add(v);
    return set.stream().mapToInt(Integer::intValue).toArray();
  }

  /**
   * Strict insert first; only a lost race (or a second batch with the same blockId) pays
   * for the extra read. {@code RColumn} is a Lombok {@code @Data} class: its equals compares
   * arrays with {@code Arrays.equals}, so {@link Objects#equals} is array-aware.
   */
  private void putColumn(RColumn rColumn) {
    ColumnKey key = rColumn.getColumnKey();
    if (!this.primaryIndexDataColumn.putNoOverwrite(rColumn)) {
      RColumn existing = this.primaryIndexDataColumn.get(key);
      if (existing == null) {
        throw new IllegalStateException(
            "Block column already exists but cannot be read: tableId=" + key.getTableId()
                + ", blockId=" + key.getBlockId() + ", colId=" + key.getColId());
      }
      if (Objects.equals(existing, rColumn)) {
        return;
      }
      this.primaryIndexDataColumn.put(mergeRColumn(existing, rColumn));
    }
  }

  /**
   * Block merge: appends the fresh column values to the existing ones. Both columns must
   * have the same compression type (it is a per-table setting); compressed columns are
   * decompressed, concatenated and re-compressed; strings are merged with their
   * code-point length arrays.
   */
  private RColumn mergeRColumn(RColumn existing, RColumn fresh) {
    CompressType type = compressionTypeOf(fresh);
    if (type != compressionTypeOf(existing)) {
      throw new IllegalStateException(
          "Cannot merge block column with different compression types ("
              + compressionTypeOf(existing) + " vs " + type + "): tableId="
              + existing.getColumnKey().getTableId() + ", blockId=" + existing.getColumnKey().getBlockId()
              + ", colId=" + existing.getColumnKey().getColId());
    }
    RColumn.RColumnBuilder builder = RColumn.builder()
        .columnKey(existing.getColumnKey())
        .compressionType(type);
    try {
      switch (type) {
        case STRING -> {
          String[] merged = concatArrays(rawStrings(existing), rawStrings(fresh), new String[0]);
          int[] lengths = new int[merged.length];
          StringBuilder sb = new StringBuilder();
          for (int i = 0; i < merged.length; i++) {
            lengths[i] = (int) merged[i].codePoints().count();
            sb.append(merged[i]);
          }
          builder.dataInt(lengths);
          builder.dataByte(Snappy.compress(sb.toString()));
        }
        case INT -> builder.dataByte(Snappy.compress(
            concatArrays(rawInts(existing), rawInts(fresh), new int[0])));
        case LONG -> builder.dataByte(Snappy.compress(
            concatArrays(rawLongs(existing), rawLongs(fresh), new long[0])));
        case FLOAT -> {
          float[] merged = concatArrays(rawFloats(existing), rawFloats(fresh), new float[0]);
          double[] doubles = new double[merged.length];
          for (int i = 0; i < merged.length; i++) {
            doubles[i] = merged[i];
          }
          builder.dataByte(Snappy.compress(doubles));
        }
        case DOUBLE -> builder.dataByte(Snappy.compress(
            concatArrays(rawDoubles(existing), rawDoubles(fresh), new double[0])));
        default -> {
          // Uncompressed (NONE) blocks keep exactly one typed array; both sides must carry the same type
          requireSameField(existing, fresh);
          if (existing.getDataByte() != null) {
            builder.dataByte(concatArrays(rawBytes(existing), rawBytes(fresh), new byte[0]));
          } else if (existing.getDataInt() != null) {
            builder.dataInt(concatArrays(rawInts(existing), rawInts(fresh), new int[0]));
          } else if (existing.getDataLong() != null) {
            builder.dataLong(concatArrays(rawLongs(existing), rawLongs(fresh), new long[0]));
          } else if (existing.getDataFloat() != null) {
            builder.dataFloat(concatArrays(rawFloats(existing), rawFloats(fresh), new float[0]));
          } else if (existing.getDataDouble() != null) {
            builder.dataDouble(concatArrays(rawDoubles(existing), rawDoubles(fresh), new double[0]));
          } else if (existing.getDataString() != null) {
            builder.dataString(concatArrays(rawStrings(existing), rawStrings(fresh), new String[0]));
          } else {
            throw new IllegalStateException("Empty block column cannot be merged: " + existing.getColumnKey());
          }
        }
      }
    } catch (IOException e) {
      ColumnKey key = existing.getColumnKey();
      throw new RuntimeException("Failed to merge block columns: tableId=" + key.getTableId()
          + ", blockId=" + key.getBlockId() + ", colId=" + key.getColId(), e);
    }
    return builder.build();
  }

  private static CompressType compressionTypeOf(RColumn c) {
    return c.getCompressionType() == null ? CompressType.NONE : c.getCompressionType();
  }

  /**
   * Uncompressed RColumns hold exactly one typed array. A merge of two different types
   * would interleave unrelated rows, so it is rejected.
   */
  private static void requireSameField(RColumn existing, RColumn fresh) {
    boolean eByte = existing.getDataByte() != null, fByte = fresh.getDataByte() != null;
    boolean eInt = existing.getDataInt() != null, fInt = fresh.getDataInt() != null;
    boolean eLong = existing.getDataLong() != null, fLong = fresh.getDataLong() != null;
    boolean eFloat = existing.getDataFloat() != null, fFloat = fresh.getDataFloat() != null;
    boolean eDouble = existing.getDataDouble() != null, fDouble = fresh.getDataDouble() != null;
    boolean eString = existing.getDataString() != null, fString = fresh.getDataString() != null;
    if (eByte != fByte || eInt != fInt || eLong != fLong || eFloat != fFloat
        || eDouble != fDouble || eString != fString) {
      throw new IllegalStateException(
          "Cannot merge block columns of different value types: tableId="
              + existing.getColumnKey().getTableId() + ", blockId=" + existing.getColumnKey().getBlockId()
              + ", colId=" + existing.getColumnKey().getColId());
    }
  }

  private byte[] rawBytes(RColumn c) {
    return c.getDataByte() == null ? new byte[0] : c.getDataByte();
  }

  private int[] rawInts(RColumn c) {
    if (c.getDataInt() != null) {
      return c.getDataInt();
    }
    if (c.getDataByte() != null && CompressType.INT.equals(c.getCompressionType())) {
      try {
        return Snappy.uncompressIntArray(c.getDataByte());
      } catch (IOException e) {
        throw new RuntimeException("Failed to decompress int column for merge", e);
      }
    }
    if (c.getDataByte() != null) {
      throw new IllegalStateException("Unexpected compressed int column layout: " + c.getColumnKey());
    }
    return new int[0];
  }

  private long[] rawLongs(RColumn c) {
    if (c.getDataLong() != null) {
      return c.getDataLong();
    }
    if (c.getDataByte() != null && CompressType.LONG.equals(c.getCompressionType())) {
      try {
        return Snappy.uncompressLongArray(c.getDataByte());
      } catch (IOException e) {
        throw new RuntimeException("Failed to decompress long column for merge", e);
      }
    }
    if (c.getDataByte() != null) {
      throw new IllegalStateException("Unexpected compressed long column layout: " + c.getColumnKey());
    }
    return new long[0];
  }

  private float[] rawFloats(RColumn c) {
    if (c.getDataFloat() != null) {
      return c.getDataFloat();
    }
    if (c.getDataByte() != null && CompressType.FLOAT.equals(c.getCompressionType())) {
      try {
        return convertDoubleArrayToFloatArray(Snappy.uncompressDoubleArray(c.getDataByte()));
      } catch (IOException e) {
        throw new RuntimeException("Failed to decompress float column for merge", e);
      }
    }
    if (c.getDataByte() != null) {
      throw new IllegalStateException("Unexpected compressed float column layout: " + c.getColumnKey());
    }
    return new float[0];
  }

  private double[] rawDoubles(RColumn c) {
    if (c.getDataDouble() != null) {
      return c.getDataDouble();
    }
    if (c.getDataByte() != null && CompressType.DOUBLE.equals(c.getCompressionType())) {
      try {
        return Snappy.uncompressDoubleArray(c.getDataByte());
      } catch (IOException e) {
        throw new RuntimeException("Failed to decompress double column for merge", e);
      }
    }
    if (c.getDataByte() != null) {
      throw new IllegalStateException("Unexpected compressed double column layout: " + c.getColumnKey());
    }
    return new double[0];
  }

  private String[] rawStrings(RColumn c) {
    if (c.getDataString() != null) {
      return c.getDataString();
    }
    if (c.getDataByte() != null && CompressType.STRING.equals(c.getCompressionType())
        && c.getDataInt() != null) {
      String uncompressed;
      try {
        uncompressed = Snappy.uncompressString(c.getDataByte());
      } catch (IOException e) {
        throw new RuntimeException("Failed to decompress string column for merge", e);
      }
      String[] result = new String[c.getDataInt().length];
      int pos = 0;
      for (int i = 0; i < c.getDataInt().length; i++) {
        int next = uncompressed.offsetByCodePoints(pos, c.getDataInt()[i]);
        result[i] = uncompressed.substring(pos, next);
        pos = next;
      }
      return result;
    }
    if (c.getDataByte() != null || c.getDataInt() != null) {
      // data without the code-point lengths (or vice versa) cannot be decoded: refuse to lose rows
      throw new IllegalStateException("Unexpected compressed string column layout: " + c.getColumnKey());
    }
    return new String[0];
  }

  private static int[] concatArrays(int[] a, int[] b, int[] ignored) {
    int[] result = new int[a.length + b.length];
    System.arraycopy(a, 0, result, 0, a.length);
    System.arraycopy(b, 0, result, a.length, b.length);
    return result;
  }

  private static long[] concatArrays(long[] a, long[] b, long[] ignored) {
    long[] result = new long[a.length + b.length];
    System.arraycopy(a, 0, result, 0, a.length);
    System.arraycopy(b, 0, result, a.length, b.length);
    return result;
  }

  private static float[] concatArrays(float[] a, float[] b, float[] ignored) {
    float[] result = new float[a.length + b.length];
    System.arraycopy(a, 0, result, 0, a.length);
    System.arraycopy(b, 0, result, a.length, b.length);
    return result;
  }

  private static double[] concatArrays(double[] a, double[] b, double[] ignored) {
    double[] result = new double[a.length + b.length];
    System.arraycopy(a, 0, result, 0, a.length);
    System.arraycopy(b, 0, result, a.length, b.length);
    return result;
  }

  private static byte[] concatArrays(byte[] a, byte[] b, byte[] ignored) {
    byte[] result = new byte[a.length + b.length];
    System.arraycopy(a, 0, result, 0, a.length);
    System.arraycopy(b, 0, result, a.length, b.length);
    return result;
  }

  private static String[] concatArrays(String[] a, String[] b, String[] ignored) {
    String[] result = new String[a.length + b.length];
    System.arraycopy(a, 0, result, 0, a.length);
    System.arraycopy(b, 0, result, a.length, b.length);
    return result;
  }

  @Override
  public void putMetadata(byte tableId,
                          long blockId,
                          byte[] rawCTypeKeys,
                          int[] rawColIds,
                          int[] enumColIds,
                          int[] histogramColIds) {
    Metadata metadata = new Metadata(MetadataKey.builder()
        .tableId(tableId)
        .blockId(blockId)
        .build(), rawCTypeKeys, rawColIds, enumColIds, histogramColIds);

    Metadata existing = this.primaryIndex.get(metadata.getMetadataKey());
    if (existing != null) {
      if (Objects.equals(existing, metadata)) {
        return;
      }
      // Block merge: the second batch may carry extra columns — extend the header
      this.primaryIndex.put(mergeMetadata(existing, metadata));
      return;
    }

    if (!this.primaryIndex.putNoOverwrite(metadata)) {
      throw new IllegalStateException(
          "Block metadata already exists: tableId=" + tableId + ", blockId=" + blockId);
    }
  }

  public int migrateIntColumnsToDouble(byte tableId,
                                       Set<Integer> colIds) {
    int migratedBlocks = 0;
    MetadataKey begin = MetadataKey.builder().tableId(tableId).blockId(Long.MIN_VALUE).build();
    MetadataKey end = MetadataKey.builder().tableId(tableId).blockId(Long.MAX_VALUE).build();

    try (EntityCursor<Metadata> cursor = this.primaryIndex.entities(begin, true, end, true)) {
      for (Metadata metadata = cursor.first(); metadata != null; metadata = cursor.next()) {
        long blockId = metadata.getMetadataKey().getBlockId();
        try {
          if (mutateMetadataIntColumns(metadata, colIds)) {
            cursor.update(metadata);
            migratedBlocks++;
            if (migratedBlocks % MIGRATION_PROGRESS_EVERY == 0) {
              log.info("Migrating tableId={}: {} blocks converted so far", tableId, migratedBlocks);
            }
          }
        } catch (Exception e) {
          throw new RuntimeException("Failed to migrate INT column of tableId=" + tableId
              + ", blockId=" + blockId, e);
        }
      }
    }

    return migratedBlocks;
  }

  private boolean mutateMetadataIntColumns(Metadata metadata,
                                           Set<Integer> colIds) {
    int[] rawColIds = metadata.getRawColIds() == null ? new int[0] : metadata.getRawColIds();
    byte[] rawCTypeKeys = metadata.getRawCTypeKeys() == null ? new byte[0] : metadata.getRawCTypeKeys();
    boolean changed = false;
    byte tableId = metadata.getMetadataKey().getTableId();
    long blockId = metadata.getMetadataKey().getBlockId();

    for (int i = 0; i < rawColIds.length && i < rawCTypeKeys.length; i++) {
      int colId = rawColIds[i];
      if (!colIds.contains(colId) || rawCTypeKeys[i] != CType.INT.getKey()) {
        continue;
      }
      migrateColumnToDouble(tableId, blockId, colId);
      rawCTypeKeys[i] = CType.DOUBLE.getKey();
      changed = true;
    }

    if (changed) {
      metadata.setRawCTypeKeys(rawCTypeKeys);
    }

    return changed;
  }

  private void migrateColumnToDouble(byte tableId,
                                     long blockId,
                                     int colId) {
    ColumnKey columnKey = ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build();
    RColumn column = this.primaryIndexDataColumn.get(columnKey);
    if (column == null) {
      return;
    }

    CompressType layout = compressionTypeOf(column);
    if (layout == CompressType.DOUBLE
        || (layout == CompressType.NONE && column.getDataDouble() != null)) {
      return;
    }

    boolean plainInt = layout == CompressType.NONE && column.getDataInt() != null;
    boolean packedInt = layout == CompressType.INT && column.getDataByte() != null;
    if (!plainInt && !packedInt) {
      throw new IllegalStateException("Unexpected layout of INT column: " + columnKey
          + " (compressionType=" + layout + ")");
    }

    int[] ints = rawInts(column);
    double[] doubles = new double[ints.length];
    for (int i = 0; i < ints.length; i++) {
      doubles[i] = ints[i] == Mapper.INT_NULL ? Mapper.DOUBLE_NULL : ints[i];
    }

    boolean compressed = column.getCompressionType() != null
        && column.getCompressionType() != CompressType.NONE;
    RColumn migrated;
    if (compressed) {
      try {
        migrated = RColumn.builder()
            .columnKey(columnKey)
            .compressionType(CompressType.DOUBLE)
            .dataByte(Snappy.compress(doubles))
            .build();
      } catch (IOException e) {
        throw new RuntimeException("Failed to compress migrated column " + columnKey, e);
      }
    } else {
      migrated = RColumn.builder()
          .columnKey(columnKey)
          .compressionType(column.getCompressionType())
          .dataDouble(doubles)
          .build();
    }

    this.primaryIndexDataColumn.put(migrated);
  }

  @Override
  public void putByte(byte tableId,
                      long blockId,
                      int[] mapping,
                      byte[][] data) {
    for (int i = 0; i < mapping.length; i++) {
      putColumn(
          RColumn.builder()
              .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(mapping[i]).build())
              .dataByte(data[i]).build());
    }
  }

  @Override
  public void putInt(byte tableId,
                     long blockId,
                     int[] mapping,
                     int[][] data) {
    for (int i = 0; i < mapping.length; i++) {
      putColumn(
          RColumn.builder()
              .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(mapping[i]).build())
              .dataInt(data[i]).build());
    }
  }

  @Override
  public void putLong(byte tableId,
                      long blockId,
                      int[] mapping,
                      long[][] data) {
    for (int i = 0; i < mapping.length; i++) {
      putColumn(
          RColumn.builder()
              .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(mapping[i]).build())
              .dataLong(data[i]).build());
    }
  }

  @Override
  public void putFloat(byte tableId,
                       long blockId,
                       int[] mapping,
                       float[][] data) {
    for (int i = 0; i < mapping.length; i++) {
      putColumn(
          RColumn.builder()
              .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(mapping[i]).build())
              .dataFloat(data[i]).build());
    }
  }

  @Override
  public void putDouble(byte tableId,
                        long blockId,
                        int[] mapping,
                        double[][] data) {
    for (int i = 0; i < mapping.length; i++) {
      putColumn(
          RColumn.builder()
              .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(mapping[i]).build())
              .dataDouble(data[i]).build());
    }
  }

  @Override
  public void putString(byte tableId,
                        long blockId,
                        int[] mapping,
                        String[][] data) {
    for (int i = 0; i < mapping.length; i++) {
      putColumn(
          RColumn.builder()
              .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(mapping[i]).build())
              .dataString(data[i]).build());
    }
  }

  @Override
  public void putEnum(byte tableId,
                      long blockId,
                      int[] mapping,
                      byte[][] data) {
    for (int i = 0; i < mapping.length; i++) {
      putColumn(
          RColumn.builder()
              .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(mapping[i]).build())
              .dataByte(data[i]).build());
    }
  }

  @Override
  public void putCompressed(byte tableId,
                            long blockId,
                            List<Integer> rawDataTimeStampMapping,
                            List<List<Long>> rawDataTimestamp,
                            List<Integer> rawDataIntMapping,
                            List<List<Integer>> rawDataInt,
                            List<Integer> rawDataLongMapping,
                            List<List<Long>> rawDataLong,
                            List<Integer> rawDataFloatMapping,
                            List<List<Float>> rawDataFloat,
                            List<Integer> rawDataDoubleMapping,
                            List<List<Double>> rawDataDouble,
                            List<Integer> rawDataStringMapping,
                            List<List<String>> rawDataString)
      throws IOException {

    for (int i = 0; i < rawDataTimeStampMapping.size(); i++) {
      putColumn(
          RColumn.builder().columnKey(
                  ColumnKey.builder().tableId(tableId).blockId(blockId).colId(rawDataTimeStampMapping.get(i)).build())
              .compressionType(CompressType.LONG)
              .dataByte(Snappy.compress(rawDataTimestamp.get(i).stream().mapToLong(j -> j).toArray())).build());
    }

    for (int i = 0; i < rawDataIntMapping.size(); i++) {
      putColumn(
          RColumn.builder().columnKey(
                  ColumnKey.builder().tableId(tableId).blockId(blockId).colId(rawDataIntMapping.get(i)).build())
              .compressionType(CompressType.INT)
              .dataByte(Snappy.compress(rawDataInt.get(i).stream().mapToInt(j -> j).toArray())).build());
    }

    for (int i = 0; i < rawDataLongMapping.size(); i++) {
      putColumn(
          RColumn.builder().columnKey(
                  ColumnKey.builder().tableId(tableId).blockId(blockId).colId(rawDataLongMapping.get(i)).build())
              .compressionType(CompressType.LONG)
              .dataByte(Snappy.compress(rawDataLong.get(i).stream().mapToLong(j -> j).toArray())).build());
    }

    for (int i = 0; i < rawDataFloatMapping.size(); i++) {
      putColumn(
          RColumn.builder().columnKey(
                  ColumnKey.builder().tableId(tableId).blockId(blockId).colId(rawDataFloatMapping.get(i)).build())
              .compressionType(CompressType.FLOAT)
              .dataByte(Snappy.compress(rawDataFloat.get(i).stream().mapToDouble(j -> j).toArray()))
              .build());
    }

    for (int i = 0; i < rawDataDoubleMapping.size(); i++) {
      putColumn(
          RColumn.builder().columnKey(
                  ColumnKey.builder().tableId(tableId).blockId(blockId).colId(rawDataDoubleMapping.get(i)).build())
              .compressionType(CompressType.DOUBLE)
              .dataByte(Snappy.compress(rawDataDouble.get(i).stream().mapToDouble(j -> j).toArray()))
              .build());
    }

    for (int i = 0; i < rawDataStringMapping.size(); i++) {
      int[] lengthArray = rawDataString.get(i).stream()
          .mapToInt(s -> (int) s.codePoints().count())
          .toArray();

      putColumn(
          RColumn.builder().columnKey(
                  ColumnKey.builder().tableId(tableId).blockId(blockId).colId(rawDataStringMapping.get(i)).build())
              .compressionType(CompressType.STRING)
              .dataInt(lengthArray)
              .dataByte(Snappy.compress(String.join("", rawDataString.get(i))))
              .build());
    }
  }

  @Override
  public void putCompressed(byte tableId,
                            long blockId,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataTimeStampMapping,
                            List<List<Long>> rawDataTimestamp,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataIntMapping,
                            List<List<Integer>> rawDataInt,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataLongMapping,
                            List<List<Long>> rawDataLong,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataFloatMapping,
                            List<List<Float>> rawDataFloat,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataDoubleMapping,
                            List<List<Double>> rawDataDouble,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataStringMapping,
                            List<List<String>> rawDataString) {

    rawDataTimeStampMapping.forEach((colId, i) -> {
      try {
      putColumn(
            RColumn.builder().columnKey(
                    ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                .compressionType(CompressType.LONG)
                .dataByte(Snappy.compress(rawDataTimestamp.get(i).stream().mapToLong(j -> j).toArray())).build());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });

    rawDataIntMapping.forEach((colId, i) -> {
      try {
      putColumn(
            RColumn.builder().columnKey(
                    ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                .compressionType(CompressType.INT)
                .dataByte(Snappy.compress(rawDataInt.get(i).stream().mapToInt(j -> j).toArray()))
                .build());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });

    rawDataLongMapping.forEach((colId, i) -> {
      try {
      putColumn(
            RColumn.builder().columnKey(
                    ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                .compressionType(CompressType.LONG)
                .dataByte(Snappy.compress(rawDataLong.get(i).stream().mapToLong(j -> j).toArray()))
                .build());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });

    rawDataFloatMapping.forEach((colId, i) -> {
      try {
      putColumn(
            RColumn.builder().columnKey(
                    ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                .compressionType(CompressType.FLOAT)
                .dataByte(Snappy.compress(rawDataFloat.get(i).stream().mapToDouble(j -> j).toArray()))
                .build());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });

    rawDataDoubleMapping.forEach((colId, i) -> {
      try {
      putColumn(
            RColumn.builder().columnKey(
                    ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                .compressionType(CompressType.DOUBLE)
                .dataByte(Snappy.compress(rawDataDouble.get(i).stream().mapToDouble(j -> j).toArray()))
                .build());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });

    rawDataStringMapping.forEach((colId, i) -> {
      try {
        int[] lengthArray = rawDataString.get(i).stream()
            .mapToInt(s -> (int) s.codePoints().count())
            .toArray();

      putColumn(
            RColumn.builder().columnKey(
                    ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                .compressionType(CompressType.STRING)
                .dataInt(lengthArray)
                .dataByte(Snappy.compress(String.join("", rawDataString.get(i))))
                .build());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });
  }

  @Override
  public void putCompressed(byte tableId,
                            long blockId,
                            CachedLastLinkedHashMap<Integer, Integer> rawDataTimeStampMapping,
                            List<List<Long>> rawDataTimestamp) {
    rawDataTimeStampMapping.forEach((colId, i) -> {
      try {
        this.putColumn(
            RColumn.builder().columnKey(
                    ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                .compressionType(CompressType.LONG)
                .dataByte(Snappy.compress(rawDataTimestamp.get(i).stream().mapToLong(j -> j).toArray())).build());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });
  }

  @Override
  public void putCompressed(byte tableId,
                            long blockId,
                            Map<CType, Map<Integer, List<Object>>> rawDataByType) {
    for (Map.Entry<CType, Map<Integer, List<Object>>> typeEntry : rawDataByType.entrySet()) {
      CType cType = typeEntry.getKey();
      for (Map.Entry<Integer, List<Object>> colEntry : typeEntry.getValue().entrySet()) {
        int colId = colEntry.getKey();
        List<Object> dataList = colEntry.getValue();

        try {
          switch (cType) {
            case INT -> {
              int[] intArray = dataList.stream()
                  .mapToInt(o -> (o == null) ? ru.dimension.db.service.mapping.Mapper.INT_NULL
                                            : ((Number) o).intValue())
                  .toArray();
              byte[] compressedInts = Snappy.compress(intArray);
              putColumn(
                  RColumn.builder()
                      .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                      .compressionType(CompressType.INT)
                      .dataByte(compressedInts)
                      .build());
            }
            case LONG -> {
              long[] longArray = dataList.stream()
                  .mapToLong(o -> (o == null) ? ru.dimension.db.service.mapping.Mapper.LONG_NULL
                                              : ((Number) o).longValue())
                  .toArray();
              byte[] compressedLongs = Snappy.compress(longArray);
              putColumn(
                  RColumn.builder()
                      .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                      .compressionType(CompressType.LONG)
                      .dataByte(compressedLongs)
                      .build());
            }
            case FLOAT -> {
              double[] doubleArrayForFloats = new double[dataList.size()];
              for (int i = 0; i < dataList.size(); i++) {
                Object o = dataList.get(i);
                doubleArrayForFloats[i] = (o == null)
                    ? ru.dimension.db.service.mapping.Mapper.FLOAT_NULL
                    : ((Number) o).floatValue();
              }
              byte[] compressedFloats = Snappy.compress(doubleArrayForFloats);
              putColumn(
                  RColumn.builder()
                      .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                      .compressionType(CompressType.FLOAT)
                      .dataByte(compressedFloats)
                      .build());
            }
            case DOUBLE -> {
              double[] doubleArray = dataList.stream()
                  .mapToDouble(o -> (o == null) ? ru.dimension.db.service.mapping.Mapper.DOUBLE_NULL
                                                : ((Number) o).doubleValue())
                  .toArray();
              byte[] compressedDoubles = Snappy.compress(doubleArray);
              putColumn(
                  RColumn.builder()
                      .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                      .compressionType(CompressType.DOUBLE)
                      .dataByte(compressedDoubles)
                      .build());
            }
            case STRING -> {
              List<String> stringList = (List<String>) (List<?>) dataList;
              int[] lengthArray = stringList.stream()
                  .mapToInt(s -> (int) (s == null ? "" : s).codePoints().count())
                  .toArray();
              String concatenated = stringList.stream()
                  .map(s -> s == null ? "" : s)
                  .collect(java.util.stream.Collectors.joining());
              byte[] compressedString = Snappy.compress(concatenated);
              putColumn(
                  RColumn.builder()
                      .columnKey(ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build())
                      .compressionType(CompressType.STRING)
                      .dataInt(lengthArray)
                      .dataByte(compressedString)
                      .build());
            }
            default -> throw new IllegalArgumentException(
                "Unsupported CType for compressed write: " + cType + " (colId=" + colId + ")");
          }
        } catch (IOException e) {
          throw new RuntimeException("Compression error for column " + colId, e);
        }
      }
    }
  }

  @Override
  public byte[] getRawByte(byte tableId,
                           long blockId,
                           int colId) {
    RColumn rColumn = loadColumn(tableId, blockId, colId, "byte");
    if (rColumn == null) return new byte[0];
    return isNotBlockCompressed(rColumn)
        ? requireField(rColumn, rColumn.getDataByte(), "byte[]")
        : uncompress(rColumn, "byte", Snappy::uncompress);
  }

  @Override
  public int[] getRawInt(byte tableId,
                         long blockId,
                         int colId) {
    RColumn rColumn = loadColumn(tableId, blockId, colId, "int");
    if (rColumn == null) return new int[0];
    return isNotBlockCompressed(rColumn)
        ? requireField(rColumn, rColumn.getDataInt(), "int[]")
        : uncompress(rColumn, "int", Snappy::uncompressIntArray);
  }

  @Override
  public long[] getRawLong(byte tableId,
                           long blockId,
                           int colId) {
    RColumn rColumn = loadColumn(tableId, blockId, colId, "long");
    if (rColumn == null) return new long[0];
    return isNotBlockCompressed(rColumn)
        ? requireField(rColumn, rColumn.getDataLong(), "long[]")
        : uncompress(rColumn, "long", Snappy::uncompressLongArray);
  }

  @Override
  public float[] getRawFloat(byte tableId,
                             long blockId,
                             int colId) {
    RColumn rColumn = loadColumn(tableId, blockId, colId, "float");
    if (rColumn == null) return new float[0];
    return isNotBlockCompressed(rColumn)
        ? requireField(rColumn, rColumn.getDataFloat(), "float[]")
        : uncompress(rColumn, "float", b -> convertDoubleArrayToFloatArray(Snappy.uncompressDoubleArray(b)));
  }

  @Override
  public double[] getRawDouble(byte tableId,
                               long blockId,
                               int colId) {
    RColumn rColumn = loadColumn(tableId, blockId, colId, "double");
    if (rColumn == null) return new double[0];
    return isNotBlockCompressed(rColumn)
        ? requireField(rColumn, rColumn.getDataDouble(), "double[]")
        : uncompress(rColumn, "double", Snappy::uncompressDoubleArray);
  }

  @Override
  public String[] getRawString(byte tableId,
                               long blockId,
                               int colId) {
    RColumn rColumn = loadColumn(tableId, blockId, colId, "string");
    if (rColumn == null) return new String[0];
    if (isNotBlockCompressed(rColumn)) {
      return requireField(rColumn, rColumn.getDataString(), "String[]");
    }
    return uncompress(rColumn, "string", bytes -> {
      String uncompressString = Snappy.uncompressString(bytes);
      int[] lengths = requireField(rColumn, rColumn.getDataInt(), "code-point lengths");
      List<String> dataString = new ArrayList<>(lengths.length);
      int pos = 0;
      for (int length : lengths) {
        int next = uncompressString.offsetByCodePoints(pos, length);
        dataString.add(uncompressString.substring(pos, next));
        pos = next;
      }
      return getStringFromList(dataString);
    });
  }

  /**
   * @return the stored column, or {@code null} when the block does not hold this column.
   *     Absence is a legitimate state: a column added to the table after the block was written
   *     has no data in older blocks, so callers get an empty array (see {@code getRaw*}).
   */
  private RColumn loadColumn(byte tableId, long blockId, int colId, String kind) {
    RColumn rColumn = this.primaryIndexDataColumn.get(
        ColumnKey.builder().tableId(tableId).blockId(blockId).colId(colId).build());
    if (rColumn == null) {
      log.debug("No data found for {} t::b::c -> {}::{}::{}", kind, tableId, blockId, colId);
    }
    return rColumn;
  }

  /** An uncompressed column keeps its value in exactly one typed field; a missing one is corruption. */
  private static <T> T requireField(RColumn rColumn, T field, String expected) {
    if (field == null) {
      throw new IllegalStateException("Raw column " + rColumn.getColumnKey()
                                        + " is expected to hold " + expected + " but the field is empty");
    }
    return field;
  }

  @FunctionalInterface
  private interface SnappyReader<T> {
    T read(byte[] bytes) throws IOException;
  }

  private <T> T uncompress(RColumn rColumn, String kind, SnappyReader<T> reader) {
    try {
      return reader.read(requireField(rColumn, rColumn.getDataByte(), "compressed bytes"));
    } catch (Exception e) {
      throw new RuntimeException("Failed to read raw " + kind + " column t::b::c -> "
          + rColumn.getColumnKey().getTableId() + "::" + rColumn.getColumnKey().getBlockId()
          + "::" + rColumn.getColumnKey().getColId(), e);
    }
  }

  @Override
  public List<Long> getListBlockIds(byte tableId,
                                    long begin,
                                    long end) {
    List<Long> list = new ArrayList<>();

    MetadataKey beginMK = MetadataKey.builder().tableId(tableId).blockId(begin).build();
    MetadataKey endMK = MetadataKey.builder().tableId(tableId).blockId(end).build();
    EntityCursor<Metadata> cursor = doRangeQuery(this.primaryIndex, beginMK, true, endMK, true);

    try (cursor) {
      for (Metadata metadata : cursor) {
        list.add(metadata.getMetadataKey().getBlockId());
      }
    } catch (Exception e) {
      throw new RuntimeException("Failed to list block ids for tableId=" + tableId, e);
    }

    return list;
  }

  @Override
  public EntityCursor<Metadata> getMetadataEntityCursor(MetadataKey begin,
                                                        MetadataKey end) {
    return doRangeQuery(this.primaryIndex, begin, true, end, true);
  }

  @Override
  public Metadata getMetadata(MetadataKey metadataKey) {
    Metadata metadata = this.primaryIndex.get(metadataKey);

    if (metadata == null) {
      throw new IllegalStateException("No metadata found for key -> " + metadataKey);
    }

    return metadata;
  }

  public String[] getStringFromList(List<String> list) {
    String[] stringArray = new String[list.size()];
    int index = 0;
    for (String b : list) {
      stringArray[index++] = b;
    }
    return stringArray;
  }

  @Override
  public long getPreviousBlockId(byte tableId,
                                 long blockId) {
    return getLastBlockIdLocal(tableId, Long.MIN_VALUE, blockId);
  }

  @Override
  public long getFirstBlockId(byte tableId,
                              int tsColId,
                              long begin,
                              long end) {
    return getFirstBlockIdLocal(tableId, begin, end);
  }

  @Override
  public long getLastBlockId(byte tableId) {
    return getLastBlockIdLocal(tableId, Long.MIN_VALUE, Long.MAX_VALUE);
  }

  /**
   * The block that started before {@code begin} but holds rows inside
   * [begin, end] is considered as well.
   *
   * Note: despite the name, the returned value is the greatest timestamp found in the
   * range (not a block id). Callers treat it as the last known timestamp.
   */
  @Override
  public long getLastBlockId(byte tableId,
                             int tsColId,
                             long begin,
                             long end) {
    List<Long> candidates = new ArrayList<>();
    if (begin > Long.MIN_VALUE) {
      Long prev = lastBlockIdOrNull(tableId, Long.MIN_VALUE, begin - 1);
      if (prev != null) {
        candidates.add(prev);
      }
    }

    MetadataKey beginMK = MetadataKey.builder().tableId(tableId).blockId(begin).build();
    MetadataKey endMK = MetadataKey.builder().tableId(tableId).blockId(end).build();

    try (EntityCursor<MetadataKey> cursor = this.primaryIndex.keys(beginMK, true, endMK, true)) {
      for (MetadataKey metadataKey : cursor) {
        candidates.add(metadataKey.getBlockId());
      }
    }

    Collections.reverse(candidates);
    for (long candidateBlockId : candidates) {
      long[] timestamps = getRawLong(tableId, candidateBlockId, tsColId);
      long maxInRange = Long.MIN_VALUE;
      for (long ts : timestamps) {
        if (ts >= begin && ts <= end && ts > maxInRange) {
          maxInRange = ts;
        }
      }
      if (maxInRange != Long.MIN_VALUE) {
        return maxInRange;
      }
    }

    return 0L;
  }

  @Override
  public List<StackedColumn> getStacked(String tableName,
                                        CProfile tsCProfile,
                                        CProfile cProfile,
                                        GroupFunction groupFunction,
                                        CompositeFilter compositeFilter,
                                        long begin,
                                        long end) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public List<StackedColumn> getStackedRegular(String tableName,
                                               CProfile cProfile,
                                               GroupFunction groupFunction,
                                               CompositeFilter compositeFilter,
                                               int limit) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public List<StackedColumn> getStackedPercentile(String tableName,
                                                  CProfile tsCProfile,
                                                  CProfile cProfile,
                                                  GroupFunction groupFunction,
                                                  PercentileFunction percentileFunction,
                                                  GranularityFunction granularityFunction,
                                                  CompositeFilter compositeFilter,
                                                  long begin,
                                                  long end) {
    throw new RuntimeException("Not supported — Berkeley DB percentile is handled at the service layer");
  }

  @Override
  public List<GanttColumnCount> getGanttCount(String tableName,
                                              CProfile tsCProfile,
                                              CProfile firstGrpBy,
                                              CProfile secondGrpBy,
                                              CompositeFilter compositeFilter,
                                              long begin,
                                              long end) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public List<GanttColumnCount> getGanttCountRegular(String tableName,
                                                     CProfile firstGrpBy,
                                                     CProfile secondGrpBy,
                                                     CompositeFilter compositeFilter,
                                                     int limit) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public List<GanttColumnSum> getGanttSum(String tableName,
                                          CProfile tsCProfile,
                                          CProfile firstGrpBy,
                                          CProfile secondGrpBy,
                                          CompositeFilter compositeFilter,
                                          long begin,
                                          long end) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public List<GanttColumnSum> getGanttSumRegular(String tableName,
                                                 CProfile firstGrpBy,
                                                 CProfile secondGrpBy,
                                                 CompositeFilter compositeFilter,
                                                 int limit) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public List<String> getDistinct(String tableName,
                                  CProfile tsCProfile,
                                  CProfile cProfile,
                                  OrderBy orderBy,
                                  CompositeFilter compositeFilter,
                                  int limit,
                                  long begin,
                                  long end) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public List<String> getDistinctRegular(String tableName,
                                         CProfile cProfile,
                                         OrderBy orderBy,
                                         CompositeFilter compositeFilter,
                                         int limit) {
    throw new RuntimeException("Not supported");
  }

  @Override
  public BatchResultSet getBatchResultSet(String tableName,
                                          long begin,
                                          long end,
                                          int fetchSize,
                                          List<CProfile> cProfiles) {
    throw new RuntimeException("Not supported");
  }

  /** Smallest blockId in [{@code begin}, {@code end}], {@code Long.MAX_VALUE} when there is none. */
  private long getFirstBlockIdLocal(byte tableId,
                                    long begin,
                                    long end) {
    MetadataKey beginMK = MetadataKey.builder().tableId(tableId).blockId(begin).build();
    MetadataKey endMK = MetadataKey.builder().tableId(tableId).blockId(end).build();

    try (EntityCursor<MetadataKey> cursor = this.primaryIndex.keys(beginMK, true, endMK, true)) {
      MetadataKey first = cursor.first();
      return first != null ? first.getBlockId() : Long.MAX_VALUE;
    } catch (Exception e) {
      throw new RuntimeException("Failed to find first block id for tableId=" + tableId, e);
    }
  }

  /** Greatest blockId in [{@code begin}, {@code end}], {@code 0} when there is none. */
  private long getLastBlockIdLocal(byte tableId,
                                   long begin,
                                   long end) {
    Long last = lastBlockIdOrNull(tableId, begin, end);
    return last != null ? last : 0L;
  }

  /** @return greatest blockId in [{@code begin}, {@code end}] or {@code null} when there is none. */
  private Long lastBlockIdOrNull(byte tableId,
                                 long begin,
                                 long end) {
    MetadataKey beginMK = MetadataKey.builder().tableId(tableId).blockId(begin).build();
    MetadataKey endMK = MetadataKey.builder().tableId(tableId).blockId(end).build();

    try (EntityCursor<MetadataKey> cursor = this.primaryIndex.keys(beginMK, true, endMK, true)) {
      MetadataKey last = cursor.last();
      return last != null ? last.getBlockId() : null;
    } catch (Exception e) {
      throw new RuntimeException(
          "Failed to find last block id for tableId=" + tableId + " in [" + begin + ", " + end + "]", e);
    }
  }
}
