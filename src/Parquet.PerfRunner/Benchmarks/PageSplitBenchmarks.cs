using BenchmarkDotNet.Attributes;
using Parquet.Data;
using Parquet.Schema;

namespace Parquet.PerfRunner.Benchmarks;

/// <summary>
/// Full column reads of the same data written as one page per column chunk (before 6.4.0) and split into pages of
/// about 1 MB and at most 20,000 rows (the 6.4.0 default).
/// </summary>
[SimpleJob(warmupCount: 3, iterationCount: 15)]
[MemoryDiagnoser]
[MarkdownExporter]
public class PageSplitBenchmarks {

    private const int Rows = 2_000_000;

    [Params("int", "double?", "string", "dict")]
    public string Column = "int";

    [Params("single", "split")]
    public string Pages = "split";

    private byte[] _file = [];

    [GlobalSetup]
    public async Task SetupAsync() {
        DataField field = Column switch {
            "int" => new DataField<int>("c"),
            "double?" => new DataField<double?>("c"),
            _ => new DataField<string>("c")
        };
        var options = Pages == "single"
            ? new ParquetOptions { DataPageSize = int.MaxValue, DataPageRowCountLimit = int.MaxValue }
            : new ParquetOptions();
        options.ColumnEncodingHints["c"] = Column == "dict" ? EncodingHint.Dictionary : EncodingHint.Default;

        using var ms = new MemoryStream();
        await using(ParquetWriter writer = await ParquetWriter.CreateAsync(new ParquetSchema(field), ms, options)) {
            using ParquetRowGroupWriter rg = writer.CreateRowGroup();
            switch(Column) {
                case "int":
                    await rg.WriteAsync<int>(field, Enumerable.Range(0, Rows).ToArray());
                    break;
                case "double?":
                    await rg.WriteAsync<double>(field, Enumerable.Range(0, Rows).Select(i => i % 10 == 0 ? (double?)null : i * 0.5).ToArray());
                    break;
                case "string":
                    await rg.WriteAsync(field, Enumerable.Range(0, Rows).Select(i => "value_" + i).ToArray());
                    break;
                default:
                    await rg.WriteAsync(field, Enumerable.Range(0, Rows).Select(i => "cat_" + (i % 50)).ToArray());
                    break;
            }
            rg.CompleteValidate();
        }
        _file = ms.ToArray();
    }

    [Benchmark]
    public async Task ReadColumn() {
        using var ms = new MemoryStream(_file);
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
        using RawColumnData data = await rgr.ReadRawColumnDataBaseAsync(reader.Schema.DataFields[0]);
    }
}
