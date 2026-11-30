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
/// The writer splits column chunks into data pages of about <see cref="ParquetOptions.DataPageSize"/> bytes and at
/// most <see cref="ParquetOptions.DataPageRowCountLimit"/> rows, each starting at a row boundary.
/// </summary>
public class PageSplittingTest : TestBase {

    private static readonly ParquetOptions SinglePage = new() {
        DataPageSize = int.MaxValue,
        DataPageRowCountLimit = int.MaxValue
    };

    [Fact]
    public async Task Rows_are_split_by_the_row_count_limit() {
        var field = new DataField<int>("id");
        int[] ids = Enumerable.Range(0, 100_000).ToArray();
        using MemoryStream ms = await WriteAsync(new ParquetSchema(field), async rg => await rg.WriteAsync<int>(field, ids));

        List<PageHeader> pages = await ReadDataPageHeadersAsync(ms, 0);
        Assert.Equal(5, pages.Count);
        Assert.All(pages, p => Assert.Equal(20_000, p.DataPageHeader!.NumValues));

        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
        Assert.Equal(ids, await ReadValuesAsync<int>(rgr, reader.Schema.DataFields[0]));

        // the chunk's statistics cover all pages, the page headers only carry their null count
        DataColumnStatistics stats = rgr.GetStatistics(reader.Schema.DataFields[0])!;
        Assert.Equal((0L, 0, 99_999), (stats.NullCount, stats.MinValue, stats.MaxValue));
        Assert.All(pages, p => {
            Assert.Equal(0, p.DataPageHeader!.Statistics!.NullCount);
            Assert.Null(p.DataPageHeader.Statistics.MinValue);
        });
    }

    [Fact]
    public async Task Rows_are_split_by_size() {
        var field = new DataField<string>("s");
        string[] values = Enumerable.Range(0, 5000).Select(i => i.ToString().PadRight(1000, 'x')).ToArray();
        using MemoryStream ms = await WriteAsync(new ParquetSchema(field), async rg => await rg.WriteAsync(field, values),
            new ParquetOptions { CompressionMethod = CompressionMethod.None });

        // about 5 MB of values in pages of about 1 MB
        List<PageHeader> pages = await ReadDataPageHeadersAsync(ms, 0);
        Assert.InRange(pages.Count, 4, 6);
        Assert.All(pages, p => Assert.InRange(p.UncompressedPageSize, 1, ParquetOptions.DefaultDataPageSize + 2000));

        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
        Assert.Equal(values, await ReadStringValuesAsync(rgr, reader.Schema.DataFields[0]));
    }

    [Fact]
    public async Task Single_page_when_disabled() {
        var field = new DataField<int>("id");
        using MemoryStream ms = await WriteAsync(new ParquetSchema(field),
            async rg => await rg.WriteAsync<int>(field, Enumerable.Range(0, 100_000).ToArray()), SinglePage);

        // as before pages were split: one page, with the chunk's statistics in its header
        PageHeader page = Assert.Single(await ReadDataPageHeadersAsync(ms, 0));
        Assert.Equal(100_000, page.DataPageHeader!.NumValues);
        Assert.NotNull(page.DataPageHeader.Statistics!.MinValue);
    }

    [Fact]
    public void Options_must_be_positive() {
        Assert.Throws<ArgumentOutOfRangeException>(() => new ParquetOptions { DataPageSize = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new ParquetOptions { DataPageRowCountLimit = -1 });
    }

    /// <summary>
    /// Each type and encoding, split into pages that don't line up with the nulls, against the same data written in
    /// one page: values and chunk statistics must be the same.
    /// </summary>
    [Fact]
    public async Task Every_type_and_encoding_matches_a_single_page() {
        const int n = 50_000;
        var schema = new ParquetSchema(
            new DataField<bool>("b"),
            new DataField<int>("i"),
            new DataField<int?>("i_delta"),
            new DataField<long?>("l"),
            new DataField<double>("d_split"),
            new DataField<DateTime?>("dt"),
            new DataField<decimal?>("dec"),
            new DataField<Guid>("g"),
            new DataField<string>("s"),
            new DataField<string>("s_dict"),
            new DataField<byte[]>("bin"));
        DataField[] f = schema.DataFields;

        bool[] b = Enumerable.Range(0, n).Select(i => i % 3 == 0).ToArray();
        int[] ints = Enumerable.Range(0, n).Select(i => (i * 7919) % 100_003 - 50_000).ToArray();
        // rows 20,000 to 29,999 are all null, so a page in the middle has no values
        int?[] delta = Enumerable.Range(0, n).Select(i => (i is >= 20_000 and < 30_000) || i % 5 == 0 ? (int?)null : i).ToArray();
        long?[] longs = Enumerable.Range(0, n).Select(i => i % 4 == 0 ? (long?)null : (long)i * 1_000_000_007L).ToArray();
        double[] doubles = Enumerable.Range(0, n).Select(i => Math.Sin(i) * 1000).ToArray();
        DateTime?[] dates = Enumerable.Range(0, n).Select(i => i % 6 == 0 ? (DateTime?)null : new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddMinutes(i * 37 % 100_000)).ToArray();
        decimal?[] decs = Enumerable.Range(0, n).Select(i => i % 7 == 0 ? (decimal?)null : (i - 25_000) / 100m).ToArray();
        Guid[] guids = Enumerable.Range(0, n).Select(i => new Guid(i, (short)i, (short)(i >> 3), 1, 2, 3, 4, 5, 6, 7, 8)).ToArray();
        string?[] strings = Enumerable.Range(0, n).Select(i => i % 9 == 0 ? null : "value_" + (i * 31 % n)).ToArray();
        string?[] dict = Enumerable.Range(0, n).Select(i => i % 8 == 0 ? null : "cat_" + (i % 20)).ToArray();
        byte[]?[] bins = Enumerable.Range(0, n).Select(i => i % 10 == 0 ? null : BitConverter.GetBytes(i)).ToArray();

        async Task Write(ParquetRowGroupWriter rg) {
            await rg.WriteAsync<bool>(f[0], b);
            await rg.WriteAsync<int>(f[1], ints);
            await rg.WriteAsync<int>(f[2], delta);
            await rg.WriteAsync<long>(f[3], longs);
            await rg.WriteAsync<double>(f[4], doubles);
            await rg.WriteAsync<DateTime>(f[5], dates);
            await rg.WriteAsync<decimal>(f[6], decs);
            await rg.WriteAsync<Guid>(f[7], guids);
            await rg.WriteAsync(f[8], strings);
            await rg.WriteAsync(f[9], dict);
            await rg.WriteAsync(f[10], bins);
        }

        ParquetOptions Options(int pageSize, int rowLimit) {
            var o = new ParquetOptions { DataPageSize = pageSize, DataPageRowCountLimit = rowLimit };
            o.ColumnEncodingHints["i_delta"] = EncodingHint.DeltaBinaryPacked;
            o.ColumnEncodingHints["d_split"] = EncodingHint.ByteSplitStream;
            o.ColumnEncodingHints["s_dict"] = EncodingHint.Dictionary;
            return o;
        }

        using MemoryStream split = await WriteAsync(schema, Write, Options(ParquetOptions.DefaultDataPageSize, 7_000));
        using MemoryStream single = await WriteAsync(schema, Write, Options(int.MaxValue, int.MaxValue));

        for(int c = 0; c < f.Length; c++) {
            Assert.True((await ReadDataPageHeadersAsync(split, c)).Count >= 8, $"{f[c].Name} is split");
            Assert.Single(await ReadDataPageHeadersAsync(single, c));
        }

        // the page of nulls in the delta encoded column is PLAIN, its neighbours are delta encoded
        List<PageHeader> deltaPages = await ReadDataPageHeadersAsync(split, 2);
        Assert.Contains(deltaPages, p => p.DataPageHeader!.NumValues > 0 && p.DataPageHeader.Statistics!.NullCount == p.DataPageHeader.NumValues
            && p.DataPageHeader.Encoding == Encoding.PLAIN);
        Assert.Contains(deltaPages, p => p.DataPageHeader!.Encoding == Encoding.DELTA_BINARY_PACKED);
        Assert.Single(await ReadPageHeadersAsync(split, 9), p => p.Type == PageType.DICTIONARY_PAGE);

        await using ParquetReader rs = await ParquetReader.CreateAsync(split);
        await using ParquetReader r1 = await ParquetReader.CreateAsync(single);
        using ParquetRowGroupReader gs = rs.OpenRowGroupReader(0);
        using ParquetRowGroupReader g1 = r1.OpenRowGroupReader(0);
        DataField[] rf = rs.Schema.DataFields;

        Assert.Equal(b, await ReadValuesAsync<bool>(gs, rf[0]));
        Assert.Equal(ints, await ReadValuesAsync<int>(gs, rf[1]));
        Assert.Equal(delta, await ReadNullableValuesAsync<int>(gs, rf[2]));
        Assert.Equal(longs, await ReadNullableValuesAsync<long>(gs, rf[3]));
        Assert.Equal(doubles, await ReadValuesAsync<double>(gs, rf[4]));
        Assert.Equal(dates, await ReadNullableValuesAsync<DateTime>(gs, rf[5]));
        Assert.Equal(decs, await ReadNullableValuesAsync<decimal>(gs, rf[6]));
        Assert.Equal(guids, await ReadValuesAsync<Guid>(gs, rf[7]));
        Assert.Equal(strings, await ReadStringValuesAsync(gs, rf[8]));
        Assert.Equal(dict, await ReadStringValuesAsync(gs, rf[9]));
        var binsBack = new ReadOnlyMemory<byte>?[n];
        await gs.ReadAsync(rf[10], binsBack.AsMemory());
        Assert.Equal(bins, binsBack.Select(x => x?.ToArray()).ToArray());

        for(int c = 0; c < rf.Length; c++) {
            DataColumnStatistics expected = g1.GetStatistics(r1.Schema.DataFields[c])!;
            DataColumnStatistics actual = gs.GetStatistics(rf[c])!;
            Assert.Equal((expected.NullCount, expected.MinValue, expected.MaxValue), (actual.NullCount, actual.MinValue, actual.MaxValue));
        }
    }

    class ListRow {
        public int Id { get; set; }
        public List<int?>? Values { get; set; }
        public List<List<string>>? Nested { get; set; }
    }

    [Fact]
    public async Task Lists_are_split_at_row_boundaries() {
        List<ListRow> rows = Enumerable.Range(0, 30_000).Select(i => new ListRow {
            Id = i,
            Values = i % 11 == 0 ? null : Enumerable.Range(0, i % 9).Select(j => (i + j) % 5 == 0 ? (int?)null : i * 10 + j).ToList(),
            Nested = i % 13 == 0 ? null : Enumerable.Range(0, i % 3).Select(j => Enumerable.Range(0, (i + j) % 4).Select(k => $"{i}.{j}.{k}").ToList()).ToList()
        }).ToList();

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(rows, ms, new ParquetOptions { DataPageRowCountLimit = 1000, CompressionMethod = CompressionMethod.None });

        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true)) {
            foreach(DataField field in reader.Schema.DataFields.Where(df => df.MaxRepetitionLevel > 0)) {
                int column = Array.IndexOf(reader.Schema.DataFields, field);
                List<(PageHeader Header, int[] Rls)> pages = await ReadRepetitionLevelsAsync(ms, column, field.MaxRepetitionLevel);
                Assert.Equal(30, pages.Count);
                // every page starts a new row
                Assert.All(pages, p => Assert.Equal(0, p.Rls[0]));
                Assert.All(pages, p => Assert.Equal(1000, p.Rls.Count(rl => rl == 0)));
            }
        }

        ms.Position = 0;
        IList<ListRow> back = (await ParquetSerializer.DeserializeAsync<ListRow>(ms)).Data;
        Assert.Equivalent(rows, back, strict: true);
    }

    [Fact]
    public async Task Row_range_reads_match_a_full_read() {
        var field = new DataField<int?>("n");
        int?[] values = Enumerable.Range(0, 100_000).Select(i => i % 3 == 0 ? (int?)null : i).ToArray();
        using MemoryStream ms = await WriteAsync(new ParquetSchema(field), async rg => await rg.WriteAsync<int>(field, values));

        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
        DataField df = reader.Schema.DataFields[0];
        foreach((long offset, int count) in new[] { (0L, 1), (19_999L, 2), (45_000L, 100), (39_990L, 20_020), (99_999L, 1) }) {
            using RawColumnData<int> range = await rgr.ReadRawColumnDataAsync<int>(df, offset, count);
            Assert.Equal(values.Skip((int)offset).Take(count), range.NullableValues.ToArray());
        }
    }

    private static async Task<MemoryStream> WriteAsync(ParquetSchema schema, Func<ParquetRowGroupWriter, Task> write,
        ParquetOptions? options = null) {
        var ms = new MemoryStream();
        await using(ParquetWriter writer = await ParquetWriter.CreateAsync(schema, ms, options)) {
            using ParquetRowGroupWriter rg = writer.CreateRowGroup();
            await write(rg);
            rg.CompleteValidate();
        }
        ms.Position = 0;
        return ms;
    }

    /// <summary>
    /// The page headers of a column chunk in the first row group, in file order.
    /// </summary>
    private static async Task<List<PageHeader>> ReadPageHeadersAsync(MemoryStream ms, int column) {
        long position = ms.Position;
        ms.Position = 0;
        var pages = new List<PageHeader>();
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true)) {
            ColumnMetaData meta = reader.Metadata!.RowGroups[0].Columns[column].MetaData!;
            long offset = meta.DictionaryPageOffset ?? meta.DataPageOffset;
            long values = 0;
            while(values < meta.NumValues) {
                ms.Position = offset;
                PageHeader ph = PageHeader.Read(new ThriftCompactProtocolReader(ms));
                offset = ms.Position + ph.CompressedPageSize;
                values += ph.DataPageHeader?.NumValues ?? 0;
                pages.Add(ph);
            }
        }
        ms.Position = position;
        return pages;
    }

    private static async Task<List<PageHeader>> ReadDataPageHeadersAsync(MemoryStream ms, int column) =>
        (await ReadPageHeadersAsync(ms, column)).Where(p => p.Type == PageType.DATA_PAGE).ToList();

    /// <summary>
    /// The repetition levels of each data page of an uncompressed column chunk in the first row group.
    /// </summary>
    private static async Task<List<(PageHeader, int[])>> ReadRepetitionLevelsAsync(MemoryStream ms, int column, int maxRl) {
        long position = ms.Position;
        ms.Position = 0;
        var pages = new List<(PageHeader, int[])>();
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true)) {
            ColumnMetaData meta = reader.Metadata!.RowGroups[0].Columns[column].MetaData!;
            Assert.Equal(CompressionCodec.UNCOMPRESSED, meta.Codec);
            long offset = meta.DictionaryPageOffset ?? meta.DataPageOffset;
            long values = 0;
            while(values < meta.NumValues) {
                ms.Position = offset;
                PageHeader ph = PageHeader.Read(new ThriftCompactProtocolReader(ms));
                byte[] data = new byte[ph.CompressedPageSize];
                ms.ReadExactly(data);
                offset = ms.Position;
                if(ph.Type != PageType.DATA_PAGE)
                    continue;

                int count = ph.DataPageHeader!.NumValues;
                values += count;
                // V1 levels: a 4 byte length, then the RLE/bit packed hybrid levels
                int length = BitConverter.ToInt32(data, 0);
                int[] rls = new int[count];
                RleBitpackedHybridEncoder.Decode(data.AsSpan(4, length), maxRl.GetBitWidth(), rls, count);
                pages.Add((ph, rls));
            }
        }
        ms.Position = position;
        return pages;
    }
}
