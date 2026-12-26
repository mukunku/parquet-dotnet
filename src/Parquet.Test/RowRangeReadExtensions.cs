using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Parquet.Data;
using Parquet.Schema;

namespace Parquet.Test;

static class RowRangeReadExtensions {

    /// <summary>
    /// Calls <see cref="ParquetRowGroupReader.ReadRawColumnDataAsync{T}(DataField, long, int, CancellationToken)"/> with
    /// the field's CLR type, for tests that read columns of every type.
    /// </summary>
    public static async Task<RawColumnData> ReadRowRangeAsync(this ParquetRowGroupReader reader, DataField field, long rowOffset, int rowCount) {
        MethodInfo method = typeof(ParquetRowGroupReader)
            .GetMethods(BindingFlags.Instance | BindingFlags.Public)
            .Single(m => m.Name == nameof(ParquetRowGroupReader.ReadRawColumnDataAsync) && m.GetParameters().Length == 4)
            .MakeGenericMethod(field.ClrType);

        object? valueTask = method.Invoke(reader, [field, rowOffset, rowCount, CancellationToken.None]);
        return (RawColumnData)await (dynamic)valueTask!;
    }
}
