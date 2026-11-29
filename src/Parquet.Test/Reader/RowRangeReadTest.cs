using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Parquet.Data;
using Parquet.Encodings;
using Parquet.Extensions;
using Parquet.Schema;
using Xunit;

namespace Parquet.Test.Reader;

/// <summary>
/// Reading a row range of a column. row_ranges.v1.parquet and row_ranges.v2.parquet: pyarrow 23.0.1, 2000 rows in one
/// row group, snappy, data_page_size=512 and write_batch_size=16 for many small pages, data page V1 and V2:
/// <code>
/// n = 2000
/// lists = [None if i % 11 == 0 else [] if i % 13 == 0 else [None if (i + j) % 9 == 0 else i * 100 + j for j in range(i % 25)] for i in range(n)]
/// table = pa.table({
///     "id": pa.array(range(n), pa.int64()),
///     "n": pa.array([None if i % 7 == 0 else i for i in range(n)], pa.int32()),
///     "s": pa.array([None if i % 5 == 0 else f"cat_{i % 20}" for i in range(n)], pa.string()),
///     "p": pa.array([None if i % 6 == 0 else f"value_{i}" for i in range(n)], pa.string()),
///     "l": pa.array(lists, pa.list_(pa.int32())),
///     "st": pa.array([None if i % 8 == 0 else {"a": i, "b": None if i % 3 == 0 else f"b{i}"} for i in range(n)],
///                    pa.struct([("a", pa.int32()), ("b", pa.string())])),
///     "m": pa.array([None if i % 10 == 0 else [(f"k{j}", i + j) for j in range(i % 4)] for i in range(n)],
///                   pa.map_(pa.string(), pa.int32())),
/// })
/// for version in ["1.0", "2.0"]:
///     pq.write_table(table, f"row_ranges.v{version[0]}.parquet", data_page_version=version, data_page_size=512,
///                    write_batch_size=16, use_dictionary=["s", "m.key_value.key"], compression="snappy")
/// </code>
/// </summary>
public class RowRangeReadTest : TestBase {

    public static IEnumerable<object[]> Columns() =>
        from file in new[] { "row_ranges.v1.parquet", "row_ranges.v2.parquet" }
        from column in new[] { "id", "n", "s", "p", "l/list/element", "st/a", "st/b", "m/key_value/key", "m/key_value/value" }
        select new object[] { file, column };

    [Theory]
    [MemberData(nameof(Columns))]
    public async Task Matches_full_read(string file, string column) {
        await using ParquetReader reader = await ParquetReader.CreateAsync(OpenTestFile(file));
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
        DataField field = reader.Schema.DataFields.Single(f => f.Path.ToString() == column);
        int rows = (int)rgr.RowCount;
        Column all;
        using(RawColumnData full = await rgr.ReadRawColumnDataBaseAsync(field))
            all = Column.From(full, field, trimValues: true);

        var ranges = new List<(long Offset, int Count)> { (0, 0), (0, 1), (0, rows), (rows - 1, 1), (rows - 3, 100), (rows, 5) };
        for(int offset = 0; offset < rows; offset += 97)
            ranges.Add((offset, 61));

        foreach((long offset, int count) in ranges) {
            using RawColumnData range = await rgr.ReadRawColumnDataBaseAsync(field, offset, count);
            AssertEqual(all.Rows(offset, count, field), Column.From(range, field, trimValues: false), $"rows {offset}+{count}");
        }
    }

    /// <summary>
    /// The test files come from many writers (pyarrow, Spark, Impala, parquet-mr, DuckDB and others).
    /// </summary>
    [Fact]
    public async Task Matches_full_read_on_every_test_file() {
        var failures = new List<string>();
        int checkedColumns = 0, skipped = 0;
        foreach(string path in Directory.GetFiles("data", "*.parquet")) {
            string file = Path.GetFileName(path);
            ParquetReader reader;
            try {
                reader = await ParquetReader.CreateAsync(OpenTestFile(file));
            } catch {
                skipped++;
                continue;
            }
            await using(reader) {
                for(int g = 0; g < reader.RowGroupCount; g++) {
                    using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(g);
                    int rows = (int)rgr.RowCount;
                    foreach(DataField field in reader.Schema.DataFields) {
                        Column all;
                        try {
                            using RawColumnData full = await rgr.ReadRawColumnDataBaseAsync(field);
                            all = Column.From(full, field, trimValues: true);
                        } catch {
                            skipped++;
                            continue;   // the full read doesn't work either, nothing to compare to
                        }
                        checkedColumns++;
                        // small ranges at the start, middle and end; whole columns are covered by the tests above
                        var ranges = new List<(long, int)> { (0, 1), (rows / 3, 50), (rows / 2, 1000), (Math.Max(0, rows - 1), 1) };
                        foreach((long offset, int count) in ranges) {
                            try {
                                using RawColumnData range = await rgr.ReadRawColumnDataBaseAsync(field, offset, count);
                                Column expected = all.Rows(offset, count, field);
                                Column actual = Column.From(range, field, trimValues: false);
                                if(!expected.Values.SequenceEqual(actual.Values) || !expected.Dls.SequenceEqual(actual.Dls) || !expected.Rls.SequenceEqual(actual.Rls))
                                    failures.Add($"{file} rg{g} {field.Path} rows {offset}+{count}: mismatch");
                            } catch(Exception ex) {
                                failures.Add($"{file} rg{g} {field.Path} rows {offset}+{count}: {ex.GetType().Name} {ex.Message}");
                            }
                        }
                    }
                }
            }
        }
        Assert.True(failures.Count == 0, $"{checkedColumns} columns checked, {skipped} skipped\n" + string.Join("\n", failures.Take(40)));
        Assert.True(checkedColumns > 600, $"only {checkedColumns} columns checked");
    }

    private static void AssertEqual(Column expected, Column actual, string rows) {
        Assert.True(expected.Values.SequenceEqual(actual.Values), $"values of {rows}");
        Assert.True(expected.Dls.SequenceEqual(actual.Dls), $"definition levels of {rows}");
        Assert.True(expected.Rls.SequenceEqual(actual.Rls), $"repetition levels of {rows}");
    }

    [Theory]
    [InlineData("row_ranges.v1.parquet", "p")]
    [InlineData("row_ranges.v2.parquet", "p")]
    [InlineData("row_ranges.v2.parquet", "l/list/element")]   // V2 pages know their row count, also for lists
    public async Task Reads_only_the_pages_holding_the_rows(string file, string column) {
        var stream = new CountingStream(OpenTestFile(file));
        await using ParquetReader reader = await ParquetReader.CreateAsync(stream);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
        DataField field = reader.Schema.DataFields.Single(f => f.Path.ToString() == column);

        stream.BytesRead = 0;
        using(await rgr.ReadRawColumnDataBaseAsync(field)) { }
        long fullRead = stream.BytesRead;

        stream.BytesRead = 0;
        using(await rgr.ReadRawColumnDataBaseAsync(field, rgr.RowCount - 10, 10)) { }

        // the page headers are still read, but those are tiny next to the pages
        Assert.True(stream.BytesRead < fullRead / 4, $"{stream.BytesRead} bytes read, {fullRead} for the whole column");
    }

    /// <summary>
    /// Some writers (e.g. older parquet-mr) end V1 pages of repeated columns in the middle of a row. pyarrow and DuckDB
    /// don't, so this builds such a file: a list column in three V1 pages, the last two starting in the middle of a row.
    /// </summary>
    [Fact]
    public async Task Pages_starting_in_the_middle_of_a_row() {
        // list<int?> levels: definition 0 = null list, 1 = empty list, 2 = null element, 3 = value
        const int rows = 60;
        var rls = new List<int>();
        var dls = new List<int>();
        var values = new List<int>();
        for(int i = 0; i < rows; i++) {
            if(i % 9 == 4 || i % 10 == 7) {
                rls.Add(0);
                dls.Add(i % 9 == 4 ? 0 : 1);
                continue;
            }
            for(int j = 0; j <= i % 6; j++) {
                rls.Add(j == 0 ? 0 : 1);
                dls.Add((i + j) % 4 == 0 ? 2 : 3);
                if(dls[^1] == 3)
                    values.Add((i * 100) + j);
            }
        }
        int[] pageStarts = [rls.IndexOf(1, rls.Count / 3), rls.IndexOf(1, rls.Count * 2 / 3)];
        byte[] file = await MakeV1ListFile(rls.ToArray(), dls.ToArray(), values.ToArray(), pageStarts, rows);

        await using ParquetReader reader = await ParquetReader.CreateAsync(new MemoryStream(file));
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
        DataField field = reader.Schema.DataFields[0];
        Column all;
        using(RawColumnData full = await rgr.ReadRawColumnDataBaseAsync(field))
            all = Column.From(full, field, trimValues: true);
        Assert.Equal(rls, all.Rls);
        Assert.Equal(dls, all.Dls);

        for(int offset = 0; offset <= rows; offset++) {
            foreach(int count in new[] { 0, 1, 2, 7, rows }) {
                using RawColumnData range = await rgr.ReadRawColumnDataBaseAsync(field, offset, count);
                AssertEqual(all.Rows(offset, count, field), Column.From(range, field, trimValues: false), $"rows {offset}+{count}");
            }
        }
    }

    /// <summary>
    /// Writes a file with a single list&lt;int?&gt; column, in uncompressed V1 pages starting at
    /// <paramref name="pageStarts"/>, with the footer of a file our writer made for the same schema.
    /// </summary>
    private static async Task<byte[]> MakeV1ListFile(int[] rls, int[] dls, int[] values, int[] pageStarts, int rows) {
        var schema = new ParquetSchema(new ListField("l", new DataField<int?>("element")));
        DataField field = schema.DataFields[0];
        using var template = new MemoryStream();
        await using(ParquetWriter writer = await ParquetWriter.CreateAsync(schema, template)) {
            using ParquetRowGroupWriter rgw = writer.CreateRowGroup();
            await rgw.WriteAsync<int>(field, new int?[] { 1 }, new[] { 0 });
        }
        template.Position = 0;
        Meta.FileMetaData meta;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(template))
            meta = reader.Metadata!;

        using var ms = new MemoryStream();
        ms.Write("PAR1"u8);
        int[] bounds = [0, .. pageStarts, rls.Length];
        int valueIndex = 0;
        for(int p = 0; p < bounds.Length - 1; p++) {
            int start = bounds[p], count = bounds[p + 1] - start;
            using var page = new MemoryStream();
            RleBitpackedHybridEncoder.EncodeWithLength(page, field.MaxRepetitionLevel.GetBitWidth(), rls.AsSpan(start, count));
            RleBitpackedHybridEncoder.EncodeWithLength(page, field.MaxDefinitionLevel.GetBitWidth(), dls.AsSpan(start, count));
            for(int i = start; i < start + count; i++) {
                if(dls[i] == field.MaxDefinitionLevel)
                    page.Write(BitConverter.GetBytes(values[valueIndex++]));
            }
            var ph = new Meta.PageHeader {
                Type = Meta.PageType.DATA_PAGE,
                UncompressedPageSize = (int)page.Length,
                CompressedPageSize = (int)page.Length,
                DataPageHeader = new Meta.DataPageHeader {
                    NumValues = count,
                    Encoding = Meta.Encoding.PLAIN,
                    DefinitionLevelEncoding = Meta.Encoding.RLE,
                    RepetitionLevelEncoding = Meta.Encoding.RLE
                }
            };
            ph.Write(new Meta.Proto.ThriftCompactProtocolWriter(ms));
            page.WriteTo(ms);
        }

        long chunkSize = ms.Length - 4;
        Meta.RowGroup rg = meta.RowGroups[0];
        Meta.ColumnMetaData cmd = rg.Columns[0].MetaData!;
        cmd.Codec = Meta.CompressionCodec.UNCOMPRESSED;
        cmd.Encodings = [Meta.Encoding.PLAIN, Meta.Encoding.RLE];
        cmd.NumValues = rls.Length;
        cmd.DataPageOffset = 4;
        cmd.DictionaryPageOffset = null;
        cmd.Statistics = null;
        cmd.EncodingStats = null;
        cmd.SizeStatistics = null;
        cmd.TotalCompressedSize = cmd.TotalUncompressedSize = chunkSize;
        rg.Columns[0].FileOffset = 4;
        rg.NumRows = meta.NumRows = rows;
        rg.TotalByteSize = chunkSize;
        rg.FileOffset = 4;
        rg.TotalCompressedSize = chunkSize;

        long footerStart = ms.Length;
        meta.Write(new Meta.Proto.ThriftCompactProtocolWriter(ms));
        ms.Write(BitConverter.GetBytes((int)(ms.Length - footerStart)));
        ms.Write("PAR1"u8);
        return ms.ToArray();
    }

    [Fact]
    public async Task Typed_read() {
        await using ParquetReader reader = await ParquetReader.CreateAsync(OpenTestFile("row_ranges.v1.parquet"));
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);

        using RawColumnData<long> ids = await rgr.ReadRawColumnDataAsync<long>(reader.Schema.DataFields[0], 1500, 3);

        Assert.Equal(new long[] { 1500, 1501, 1502 }, ids.Values.ToArray());
    }

    [Fact]
    public async Task Rejects_offset_past_the_end() {
        await using ParquetReader reader = await ParquetReader.CreateAsync(OpenTestFile("row_ranges.v1.parquet"));
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            async () => await rgr.ReadRawColumnDataAsync<long>(reader.Schema.DataFields[0], rgr.RowCount + 1, 1));
    }

    /// <summary>
    /// Values (as strings, to compare any type), definition and repetition levels of a column.
    /// </summary>
    private record Column(string[] Values, int[] Dls, int[] Rls) {

        public static Column From(RawColumnData data, DataField field, bool trimValues) {
            int[] dls = data.DefinitionLevelsMemoryOrNull?.ToArray() ?? [];
            int[] rls = data.RepetitionLevelsMemoryOrNull?.ToArray() ?? [];
            string[] values = data switch {
                RawColumnData<long> d => d.Values.ToArray().Select(v => v.ToString()).ToArray(),
                RawColumnData<int> d => d.Values.ToArray().Select(v => v.ToString()).ToArray(),
                RawColumnData<ReadOnlyMemory<char>> d => d.Values.ToArray().Select(v => v.ToString()).ToArray(),
                RawColumnData<ReadOnlyMemory<byte>> d => d.Values.ToArray().Select(v => Convert.ToHexString(v.Span)).ToArray(),
                _ => AnyValues(data)
            };
            // a full read's value buffer is as long as the column, nulls included
            if(trimValues && field.MaxDefinitionLevel > 0)
                values = values.Take(dls.Count(dl => dl == field.MaxDefinitionLevel)).ToArray();
            return new Column(values, dls, rls);
        }

        private static string[] AnyValues(RawColumnData data) {
            object memory = data.GetType()
                .GetProperty("ValuesMemory", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                .GetValue(data)!;
            var array = (Array)memory.GetType().GetMethod("ToArray")!.Invoke(memory, null)!;
            return array.Cast<object>().Select(v => v.ToString()!).ToArray();
        }

        /// <summary>
        /// Cuts the entries of rows [offset, offset + count) out of the whole column.
        /// </summary>
        public Column Rows(long offset, int count, DataField field) {
            int entries = Math.Max(Dls.Length, Math.Max(Rls.Length, Values.Length));
            var rowOfEntry = new long[entries];
            long row = -1;
            for(int i = 0; i < entries; i++) {
                if(Rls.Length == 0 || Rls[i] == 0)
                    row++;
                rowOfEntry[i] = row;
            }
            int start = Array.FindIndex(rowOfEntry, r => r >= offset);
            if(start < 0)
                start = entries;
            int stop = Array.FindIndex(rowOfEntry, r => r >= offset + count);
            if(stop < 0)
                stop = entries;
            stop = Math.Max(start, stop);

            int valueStart = start, valueCount = stop - start;
            if(Dls.Length > 0) {
                valueStart = Dls.Take(start).Count(dl => dl == field.MaxDefinitionLevel);
                valueCount = Dls.Skip(start).Take(stop - start).Count(dl => dl == field.MaxDefinitionLevel);
            }
            return new Column(
                Values.Skip(valueStart).Take(valueCount).ToArray(),
                Dls.Skip(start).Take(stop - start).ToArray(),
                Rls.Skip(start).Take(stop - start).ToArray());
        }
    }

    private sealed class CountingStream : Stream {
        private readonly Stream _inner;
        public CountingStream(Stream inner) => _inner = inner;
        public long BytesRead { get; set; }
        public override int Read(byte[] buffer, int offset, int count) {
            int read = _inner.Read(buffer, offset, count);
            BytesRead += read;
            return read;
        }
        public override bool CanRead => true;
        public override bool CanSeek => true;
        public override bool CanWrite => false;
        public override long Length => _inner.Length;
        public override long Position { get => _inner.Position; set => _inner.Position = value; }
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => _inner.Seek(offset, origin);
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        protected override void Dispose(bool disposing) {
            if(disposing)
                _inner.Dispose();
            base.Dispose(disposing);
        }
    }
}
