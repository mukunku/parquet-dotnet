using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Parquet.Serialization;
using Parquet.Test.Xunit;
using Xunit;
using F = System.IO.File;

namespace Parquet.Test.Integration;

/// <summary>
/// pyarrow reads column chunks split into many pages: delta encoded and dictionary encoded pages, pages of nulls and
/// lists split at row boundaries.
/// </summary>
public class PageSplittingTest : IntegrationBase {

    class Row {
        public int Id { get; set; }
        public long? N { get; set; }
        public string? S { get; set; }
        public List<int?>? L { get; set; }
    }

    [PyArrowFact]
    public async Task PyArrow_reads_split_pages() {
        List<Row> rows = Enumerable.Range(0, 30_000).Select(i => new Row {
            Id = i,
            N = (i is >= 3000 and < 5000) || i % 7 == 0 ? null : i * 3L,
            S = i % 5 == 0 ? null : "cat_" + (i % 17),
            L = i % 11 == 0 ? null : Enumerable.Range(0, i % 6).Select(j => (i + j) % 4 == 0 ? (int?)null : i + j).ToList()
        }).ToList();

        var options = new ParquetOptions { DataPageRowCountLimit = 1000 };
        options.ColumnEncodingHints["Id"] = EncodingHint.DeltaBinaryPacked;
        options.ColumnEncodingHints["N"] = EncodingHint.DeltaBinaryPacked;
        options.ColumnEncodingHints["S"] = EncodingHint.Dictionary;

        string fileName = Path.GetFullPath($"{nameof(PageSplittingTest)}.parquet");
        if(F.Exists(fileName))
            F.Delete(fileName);
        await ParquetSerializer.SerializeAsync(rows, fileName, options);

        string json = ExecPyArrowToJson(fileName)!;
        using JsonDocument doc = JsonDocument.Parse(json);
        JsonElement[] back = doc.RootElement.EnumerateArray().ToArray();
        Assert.Equal(rows.Count, back.Length);
        for(int i = 0; i < rows.Count; i++) {
            Row expected = rows[i];
            JsonElement actual = back[i];
            Assert.Equal(expected.Id, actual.GetProperty("Id").GetInt32());
            Assert.Equal(expected.N, actual.GetProperty("N").ValueKind == JsonValueKind.Null ? null : actual.GetProperty("N").GetInt64());
            Assert.Equal(expected.S, actual.GetProperty("S").GetString());
            JsonElement l = actual.GetProperty("L");
            Assert.Equal(expected.L, l.ValueKind == JsonValueKind.Null
                ? null
                : l.EnumerateArray().Select(e => e.ValueKind == JsonValueKind.Null ? (int?)null : e.GetInt32()).ToList());
        }
    }
}
