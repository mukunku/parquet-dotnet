using Parquet.Schema;

namespace Parquet;

/// <summary>
/// Declares that the rows of a row group are sorted by this column, see <see cref="ParquetWriter.SortingColumns"/>.
/// Parquet.Net does not sort or check the data: readers that trust this metadata (e.g. DataFusion) can return wrong
/// results if the data is not actually sorted this way.
/// </summary>
/// <param name="Field">The column the rows are sorted by. Must be a data field of the writer's schema.</param>
/// <param name="Descending">True when sorted in descending order, false for ascending.</param>
/// <param name="NullsFirst">True when nulls come before non-null values, false when they come after.</param>
public record ParquetSortingColumn(DataField Field, bool Descending = false, bool NullsFirst = false);
