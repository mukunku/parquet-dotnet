using System;

namespace Parquet.Serialization.Attributes;

/// <summary>
/// Specifies that <see cref="TimeSpan"/> field should be serialized with microseconds precision (not default milliseconds).
/// </summary>
[AttributeUsage(AttributeTargets.Property, AllowMultiple = false)]
[Obsolete("This attribute has no effect anymore and will be removed in a future release.")]
public class ParquetMicroSecondsTimeAttribute : Attribute {
}
