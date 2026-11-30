using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Parquet.Data;
using Parquet.Encodings;
using Parquet.Extensions;
using Parquet.Meta;
using Parquet.Meta.Proto;
using Parquet.Schema;
using Parquet.Serialization;
using Xunit;

namespace Parquet.Test;

/// <summary>
/// The writer writes an offset index for every column chunk, with the location and first row of each data page, and
/// row range reads find their pages through it.
/// </summary>
public class OffsetIndexTest : TestBase {

    class Row {
        public int Id { get; set; }
        public string? S { get; set; }
        public List<int?>? L { get; set; }
    }

    private static List<Row> MakeRows(int count, int seed = 0) => Enumerable.Range(seed, count).Select(i => new Row {
        Id = i,
        S = i % 5 == 0 ? null : "cat_" + (i % 17),
        L = i % 11 == 0 ? null : Enumerable.Range(0, i % 6).Select(j => (i + j) % 4 == 0 ? (int?)null : i + j).ToList()
    }).ToList();

    private static ParquetOptions MakeOptions() {
        var options = new ParquetOptions {
            DataPageRowCountLimit = 1000,
            CompressionMethod = CompressionMethod.None
        };
        options.ColumnEncodingHints["Id"] = EncodingHint.DeltaBinaryPacked;
        options.ColumnEncodingHints["S"] = EncodingHint.Dictionary;
        return options;
    }

    [Fact]
    public async Task Offset_index_locates_every_data_page() {
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(MakeRows(10_500), ms, MakeOptions());

        ms.Position = 0;
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true);
        RowGroup rg = reader.Metadata!.RowGroups[0];
        long chunksEnd = rg.Columns.Max(c => c.FileOffset + c.MetaData!.TotalCompressedSize);
        for(int c = 0; c < rg.Columns.Count; c++) {
            ColumnChunk chunk = rg.Columns[c];
            DataField field = reader.Schema.DataFields[c];
            OffsetIndex index = ReadOffsetIndex(ms, chunk);

            // the indexes are after the row group and before the footer
            Assert.True(chunk.OffsetIndexOffset >= chunksEnd);

            List<(long Offset, int Size, PageHeader Header, int Rows)> pages =
                ReadPages(ms, chunk, field.MaxRepetitionLevel);
            (long Offset, int Size, PageHeader Header, int Rows)[] dataPages =
                pages.Where(p => p.Header.Type == PageType.DATA_PAGE).ToArray();
            Assert.Equal(11, dataPages.Length);
            Assert.Equal(dataPages.Length, index.PageLocations.Count);

            long firstRow = 0;
            for(int i = 0; i < dataPages.Length; i++) {
                PageLocation location = index.PageLocations[i];
                Assert.Equal(dataPages[i].Offset, location.Offset);
                Assert.Equal(dataPages[i].Size, location.CompressedPageSize);
                Assert.Equal(firstRow, location.FirstRowIndex);
                firstRow += dataPages[i].Rows;
            }
            Assert.Equal(10_500, firstRow);

            // the data page offset is the first data page, and the dictionary has its own offset
            Assert.Equal(dataPages[0].Offset, chunk.MetaData!.DataPageOffset);
            if(field.Name == "S") {
                Assert.Equal(PageType.DICTIONARY_PAGE, pages[0].Header.Type);
                Assert.Equal(pages[0].Offset, chunk.MetaData.DictionaryPageOffset);
                Assert.Equal(chunk.FileOffset, chunk.MetaData.DictionaryPageOffset);
            } else {
                Assert.Null(chunk.MetaData.DictionaryPageOffset);
                Assert.Equal(chunk.FileOffset, chunk.MetaData.DataPageOffset);
            }
        }
    }

    [Fact]
    public async Task Single_page_chunks_have_an_offset_index() {
        var field = new DataField<int>("id");
        using var ms = new MemoryStream();
        await using(ParquetWriter writer = await ParquetWriter.CreateAsync(new ParquetSchema(field), ms,
            new ParquetOptions { DataPageSize = int.MaxValue, DataPageRowCountLimit = int.MaxValue })) {
            using ParquetRowGroupWriter rg = writer.CreateRowGroup();
            await rg.WriteAsync<int>(field, Enumerable.Range(0, 50_000).ToArray());
        }

        ms.Position = 0;
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true);
        ColumnChunk chunk = reader.Metadata!.RowGroups[0].Columns[0];
        PageLocation location = Assert.Single(ReadOffsetIndex(ms, chunk).PageLocations);
        Assert.Equal(chunk.MetaData!.DataPageOffset, location.Offset);
        Assert.Equal(chunk.MetaData.TotalCompressedSize, location.CompressedPageSize);
        Assert.Equal(0, location.FirstRowIndex);
    }

    [Fact]
    public async Task Row_range_reads_only_read_the_pages_holding_the_rows() {
        using var ms = new MemoryStream();
        List<Row> rows = MakeRows(10_500);
        await ParquetSerializer.SerializeAsync(rows, ms, MakeOptions());

        var tracking = new ReadTrackingStream(ms);
        await using ParquetReader reader = await ParquetReader.CreateAsync(tracking);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
        for(int c = 0; c < reader.Schema.DataFields.Length; c++) {
            ColumnChunk chunk = reader.Metadata!.RowGroups[0].Columns[c];
            List<PageLocation> locations = ReadOffsetIndex(ms, chunk).PageLocations;

            // rows 5,500 to 5,599 are in the sixth data page
            tracking.Reads.Clear();
            using RawColumnData data = await rgr.ReadRawColumnDataBaseAsync(reader.Schema.DataFields[c], 5_500, 100);

            long chunkStart = chunk.FileOffset;
            long chunkEnd = chunkStart + chunk.MetaData!.TotalCompressedSize;
            long firstDataPage = locations[0].Offset;
            long sixthPage = locations[5].Offset, seventhPage = locations[6].Offset;
            foreach((long start, long end) in tracking.Reads.Where(r => r.Start < chunkEnd && r.End > chunkStart)) {
                // inside the chunk, only the dictionary page and the sixth data page are read
                bool dictionary = start >= chunkStart && end <= firstDataPage;
                bool sixth = start >= sixthPage && end <= seventhPage;
                Assert.True(dictionary || sixth, $"column {c} read [{start}, {end}) outside the pages holding the rows");
            }
        }
    }

    [Fact]
    public async Task Row_range_reads_through_the_offset_index_match_a_full_read() {
        using var ms = new MemoryStream();
        List<Row> rows = MakeRows(10_500);
        await ParquetSerializer.SerializeAsync(rows, ms, MakeOptions());
        await AssertRangesMatchAsync(ms, 0);
    }

    [Fact]
    public async Task Row_range_reads_fall_back_to_the_page_headers_without_a_usable_offset_index() {
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(MakeRows(10_500), ms, MakeOptions());

        // zeros parse as an offset index with no pages
        ms.Position = 0;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true)) {
            foreach(ColumnChunk chunk in reader.Metadata!.RowGroups[0].Columns) {
                ms.Position = chunk.OffsetIndexOffset!.Value;
                ms.Write(new byte[chunk.OffsetIndexLength!.Value]);
            }
        }
        await AssertRangesMatchAsync(ms, 0);
    }

    [Fact]
    public async Task Appending_keeps_the_offset_indexes_of_the_existing_row_groups() {
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(MakeRows(10_500), ms, MakeOptions());
        ms.Position = 0;
        ParquetOptions append = MakeOptions();
        append.Append = true;
        await ParquetSerializer.SerializeAsync(MakeRows(4_200, seed: 100_000), ms, append);

        ms.Position = 0;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true)) {
            Assert.Equal(2, reader.RowGroupCount);
            foreach(RowGroup rg in reader.Metadata!.RowGroups) {
                foreach(ColumnChunk chunk in rg.Columns) {
                    PageLocation first = ReadOffsetIndex(ms, chunk).PageLocations[0];
                    Assert.Equal(chunk.MetaData!.DataPageOffset, first.Offset);
                }
            }
        }
        await AssertRangesMatchAsync(ms, 0);
        await AssertRangesMatchAsync(ms, 1);
    }

    /// <summary>
    /// Row range reads use the offset index pyarrow writes, whose page locations follow the same conventions as the
    /// ones Parquet.Net writes: a page starts at its header, its size includes the header, and pages start at a new row.
    /// The files were written by pyarrow 23.0.1, with 3,000 rows of an int32 "Id", a dictionary encoded string "S"
    /// (null every 5th row, else "cat_{i % 17}") and a list of int32 "L" (null every 11th row, else i % 6 elements
    /// i + j, null where (i + j) % 4 == 0), with:
    /// <code>
    /// pq.write_table(table, path, compression="none", write_page_index=True, data_page_size=256, write_batch_size=100,
    ///                data_page_version=version, use_dictionary=["S"])
    /// </code>
    /// </summary>
    [Theory]
    [InlineData("pyarrow_offset_index_v1.parquet", PageType.DATA_PAGE)]
    [InlineData("pyarrow_offset_index_v2.parquet", PageType.DATA_PAGE_V2)]
    public async Task Row_range_reads_use_a_pyarrow_offset_index(string fileName, PageType pageType) {
        using var ms = new MemoryStream();
        using(Stream file = OpenTestFile(fileName))
            await file.CopyToAsync(ms);

        ms.Position = 0;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true)) {
            RowGroup rg = reader.Metadata!.RowGroups[0];
            for(int c = 0; c < rg.Columns.Count; c++) {
                ColumnChunk chunk = rg.Columns[c];
                DataField field = reader.Schema.DataFields[c];
                List<PageLocation> locations = ReadOffsetIndex(ms, chunk).PageLocations;
                (long Offset, int Size, PageHeader Header, int Rows)[] dataPages =
                    ReadPages(ms, chunk, field.MaxRepetitionLevel).Where(p => p.Header.Type == pageType).ToArray();

                Assert.True(dataPages.Length > 5, $"column {field.Name} has only {dataPages.Length} pages");
                Assert.Equal(dataPages.Length, locations.Count);
                long firstRow = 0;
                for(int i = 0; i < dataPages.Length; i++) {
                    Assert.Equal(dataPages[i].Offset, locations[i].Offset);
                    Assert.Equal(dataPages[i].Size, locations[i].CompressedPageSize);
                    Assert.Equal(firstRow, locations[i].FirstRowIndex);
                    firstRow += dataPages[i].Rows;
                }
                Assert.Equal(3_000, firstRow);
            }
        }

        await AssertRangesMatchAsync(ms, 0);
    }

    /// <summary>
    /// Row range reads of every column of a row group return the same levels and values as a full read.
    /// </summary>
    private static async Task AssertRangesMatchAsync(MemoryStream ms, int rowGroup) {
        ms.Position = 0;
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(rowGroup);
        long rowCount = rgr.RowCount;
        foreach(DataField field in reader.Schema.DataFields) {
            if(field.ClrType == typeof(string) || field.ClrType == typeof(ReadOnlyMemory<char>))
                await AssertRangesMatchAsync<ReadOnlyMemory<char>>(rgr, field, v => new string(v.Span));
            else
                await AssertRangesMatchAsync<int>(rgr, field, v => v);
        }
    }

    private static async Task AssertRangesMatchAsync<T>(ParquetRowGroupReader rgr, DataField field, Func<T, object> toValue)
        where T : struct {
        long rowCount = rgr.RowCount;
        using RawColumnData<T> full = await rgr.ReadRawColumnDataAsync<T>(field);
        List<string> fullRows = SplitRows(full, field, toValue);
        Assert.Equal(rowCount, fullRows.Count);
        foreach((long offset, int count) in new[] {
            (0L, 1), (999L, 2), (1000L, 1000), (2_500L, 1_100), (rowCount - 1, 1), (rowCount - 1_500, 1_500) }) {
            using RawColumnData<T> range = await rgr.ReadRawColumnDataAsync<T>(field, offset, count);
            Assert.Equal(fullRows.Skip((int)offset).Take(count), SplitRows(range, field, toValue));
        }
    }

    /// <summary>
    /// Splits raw column data into rows, each written as its (repetition level, definition level, value) entries.
    /// </summary>
    private static List<string> SplitRows<T>(RawColumnData<T> data, DataField field, Func<T, object> toValue)
        where T : struct {
        int[]? rls = field.MaxRepetitionLevel > 0 ? data.RepetitionLevels.ToArray() : null;
        int[]? dls = field.MaxDefinitionLevel > 0 ? data.DefinitionLevels.ToArray() : null;
        T[] values = data.Values.ToArray();
        int entries = rls?.Length ?? dls?.Length ?? values.Length;

        var rows = new List<string>();
        var row = new System.Text.StringBuilder();
        int value = 0;
        for(int i = 0; i < entries; i++) {
            if(i > 0 && (rls == null || rls[i] == 0)) {
                rows.Add(row.ToString());
                row.Clear();
            }
            int dl = dls?[i] ?? 0;
            bool defined = dls == null || dl == field.MaxDefinitionLevel;
            row.Append($"({rls?[i]},{dl},{(defined ? toValue(values[value++]) : "null")})");
        }
        if(entries > 0)
            rows.Add(row.ToString());
        // a full read's values buffer has room for every entry, so it can be longer than the defined values
        Assert.True(value <= values.Length);
        return rows;
    }

    private static OffsetIndex ReadOffsetIndex(MemoryStream ms, ColumnChunk chunk) {
        Assert.NotNull(chunk.OffsetIndexOffset);
        Assert.NotNull(chunk.OffsetIndexLength);
        byte[] bytes = new byte[chunk.OffsetIndexLength!.Value];
        ms.Position = chunk.OffsetIndexOffset!.Value;
        ms.ReadExactly(bytes);
        return OffsetIndex.Read(new ThriftCompactProtocolReader(new MemoryStream(bytes)));
    }

    /// <summary>
    /// The pages of an uncompressed column chunk in file order: where each starts, its size including the header, its
    /// header and its row count.
    /// </summary>
    private static List<(long Offset, int Size, PageHeader Header, int Rows)> ReadPages(MemoryStream ms,
        ColumnChunk chunk, int maxRl) {
        ColumnMetaData meta = chunk.MetaData!;
        Assert.Equal(CompressionCodec.UNCOMPRESSED, meta.Codec);
        var pages = new List<(long, int, PageHeader, int)>();
        long offset = meta.DictionaryPageOffset ?? meta.DataPageOffset;
        long values = 0;
        while(values < meta.NumValues) {
            ms.Position = offset;
            PageHeader ph = PageHeader.Read(new ThriftCompactProtocolReader(ms));
            byte[] data = new byte[ph.CompressedPageSize];
            ms.ReadExactly(data);
            int rows = 0;
            if(ph.Type == PageType.DATA_PAGE) {
                int count = ph.DataPageHeader!.NumValues;
                values += count;
                rows = count;
                if(maxRl > 0) {
                    // V1 levels: a 4 byte length, then the RLE/bit packed hybrid levels
                    int[] rls = new int[count];
                    RleBitpackedHybridEncoder.Decode(data.AsSpan(4, BitConverter.ToInt32(data, 0)), maxRl.GetBitWidth(), rls, count);
                    rows = rls.Count(rl => rl == 0);
                }
            } else if(ph.Type == PageType.DATA_PAGE_V2) {
                values += ph.DataPageHeaderV2!.NumValues;
                rows = ph.DataPageHeaderV2.NumRows;
            }
            pages.Add((offset, (int)(ms.Position - offset), ph, rows));
            offset = ms.Position;
        }
        return pages;
    }

    /// <summary>
    /// A read-only stream that records the byte ranges read from it.
    /// </summary>
    private sealed class ReadTrackingStream : Stream {
        private readonly Stream _inner;
        public readonly List<(long Start, long End)> Reads = new();

        public ReadTrackingStream(Stream inner) => _inner = inner;

        public override int Read(byte[] buffer, int offset, int count) {
            long start = _inner.Position;
            int read = _inner.Read(buffer, offset, count);
            if(read > 0)
                Reads.Add((start, start + read));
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
    }
}
