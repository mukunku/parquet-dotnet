using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Parquet.Data;
using Parquet.Schema;
using Xunit;

namespace Parquet.Test;

/// <summary>
/// A full column read returns only the defined values, like a row range read. It used to return a values buffer with
/// room for every entry, whose tail held leftovers from the buffer pool.
/// </summary>
public class FullReadValuesTest : TestBase {

    private static async Task<MemoryStream> WriteAsync() {
        var filler = new DataField<int>("filler");
        var nullable = new DataField<int?>("nullable");
        var required = new DataField<int>("required");
        var list = new DataField<int?>("list");     // list elements, see the repetition levels below
        var ms = new MemoryStream();
        await using(ParquetWriter writer = await ParquetWriter.CreateAsync(new ParquetSchema(filler, nullable, required,
            new ListField("l", list)), ms)) {
            using ParquetRowGroupWriter rg = writer.CreateRowGroup();
            await rg.WriteAsync<int>(filler, Enumerable.Repeat(42, 1000).ToArray());
            await rg.WriteAsync<int>(nullable, Enumerable.Range(0, 1000).Select(i => i % 2 == 0 ? (int?)null : i).ToArray());
            await rg.WriteAsync<int>(required, Enumerable.Range(0, 1000).ToArray());
            // 1000 rows of two elements each, every third element null
            int?[] elements = Enumerable.Range(0, 2000).Select(i => i % 3 == 0 ? (int?)null : i).ToArray();
            int[] rls = Enumerable.Range(0, 2000).Select(i => i % 2).ToArray();
            await rg.WriteAsync<int>(list, elements, rls);
            rg.CompleteValidate();
        }
        ms.Position = 0;
        return ms;
    }

    [Fact]
    public async Task Full_read_values_hold_only_the_defined_values() {
        using MemoryStream ms = await WriteAsync();
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);

        // fill the buffer pool with another column's values first, which used to show up in the tail
        using(RawColumnData filler = await rgr.ReadRawColumnDataBaseAsync(reader.Schema.DataFields[0])) { }
        using var full = (RawColumnData<int>)await rgr.ReadRawColumnDataBaseAsync(reader.Schema.DataFields[1]);

        Assert.Equal(1000, full.DefinitionLevels.Length);
        Assert.Equal(Enumerable.Range(0, 1000).Where(i => i % 2 == 1), full.Values.ToArray());
    }

    [Fact]
    public async Task Full_and_row_range_reads_return_the_same() {
        using MemoryStream ms = await WriteAsync();
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
        foreach(DataField field in reader.Schema.DataFields) {
            using var full = (RawColumnData<int>)await rgr.ReadRawColumnDataBaseAsync(field);
            using RawColumnData<int> range = await rgr.ReadRawColumnDataAsync<int>(field, 0, (int)rgr.RowCount);

            Assert.Equal(range.Values.ToArray(), full.Values.ToArray());
            if(field.MaxDefinitionLevel > 0) {
                Assert.Equal(range.DefinitionLevels.ToArray(), full.DefinitionLevels.ToArray());
                Assert.Equal(range.NullableValues, full.NullableValues);
            }
            if(field.Name == "list") {
                // levels above the value (the list) are counted too: null elements are null, the rest have values
                Assert.Equal(Enumerable.Range(0, 2000).Select(i => i % 3 == 0 ? (int?)null : i), full.NullableValues);
            }
            if(field.MaxRepetitionLevel > 0)
                Assert.Equal(range.RepetitionLevels.ToArray(), full.RepetitionLevels.ToArray());
        }
    }

    /// <summary>
    /// Reading into your own buffers is unchanged: the defined values are packed at the front of a buffer with room
    /// for every entry, and the rest of it is left alone. ParquetViewer relies on this.
    /// </summary>
    [Fact]
    public async Task ReadRawAsync_packs_the_defined_values_at_the_front_of_your_buffer() {
        using MemoryStream ms = await WriteAsync();
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);

        int[] values = Enumerable.Repeat(-1, 1000).ToArray();
        int[] dls = new int[1000];
        await rgr.ReadRawAsync<int>(reader.Schema.DataFields[1], values, dls, null);

        Assert.Equal(Enumerable.Range(0, 1000).Where(i => i % 2 == 1), values.Take(500));
        Assert.All(values.Skip(500), v => Assert.Equal(-1, v));
        Assert.Equal(Enumerable.Range(0, 1000).Select(i => i % 2), dls);
    }
}
