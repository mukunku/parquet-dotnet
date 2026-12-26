# 6.4.0-preview.1

## New
- `ParquetRowGroupReader.ReadRawColumnDataAsync(field, rowOffset, rowCount)` reads a range of rows of a column and decodes only the pages that hold them, to jump to a part of a large row group, like a page of rows in a viewer, without reading whole columns. It's not meant for reading a whole row group in chunks: each call finds the column's pages again, so read each column once instead. `ReadRawColumnDataBaseAsync` does the same when the type is only known at runtime. ([#570](../issues/570.md))
- The writer splits each column chunk into data pages of about 1 MB and at most 20,000 rows, like pyarrow and parquet-mr, instead of writing it as one page. Row range reads then only decode the pages that hold the rows, here and in other readers that use the offset index. `ParquetOptions.DataPageSize` and `ParquetOptions.DataPageRowCountLimit` change the limits. ([#570](../issues/570.md))
- The writer writes an offset index for every column chunk, the part of the page index that has where each data page starts and its first row, like parquet-mr and Spark. `ReadRawColumnDataAsync(field, rowOffset, rowCount)` uses it, from these files and from other writers' files, to go straight to the pages holding the rows instead of reading the page headers from the start, and V1 pages of list columns are no longer decompressed to count their rows. Readers that select rows by position can use it too. Skipping pages with a filter also needs the page min/max of a column index, which isn't written yet. ([#570](../issues/570.md))

## Improvements
- Writing a column needs less extra memory: values are encoded and compressed one page at a time instead of the whole column chunk at once.

## Bugs fixed
- Writing a column chunk of more than 2 GB failed with `ArgumentOutOfRangeException` "minimumLength ('-1568659289') must be a non-negative value", because the whole chunk was encoded as one page and its size counted in 32 bits.
- Dictionary encoded column chunks didn't set `dictionary_page_offset`, and their `data_page_offset` pointed at the dictionary page instead of the first data page. pyarrow reported `has_dictionary_page` as false for them.
- `ReadRawColumnDataBaseAsync(field)` returned `Values` with room for every entry of a nullable column, nulls included: after the defined values came leftovers from the buffer pool, such as values of a column read earlier, so code that looped over `Values` got extra, wrong values. `Values` now holds only the defined values, as with the new row range read. `FileMerger` used these values: `MergeRowGroupsAsync` put values in the wrong rows after a source with nulls, and `MergeFilesAsync` wrote the leftovers into the merged file's data pages and statistics, so the rows read back correctly but the column's min/max could be wrong.
- `RawColumnData.NullableValues` of list and struct columns only treated definition level 0 as null, so an empty list, a null element or a null struct above the value took the next entry's value, and every value after it was off by one. It now returns null for every entry below the column's maximum definition level.

## Breaking changes
- Files have several data pages per column chunk where they had one, and page headers only carry their null count instead of the chunk's statistics, which stay in the column chunk metadata. Files are about the same size. Parquet.Net 6.0.0 to 6.0.2 misread dictionary encoded columns with more than one data page (fixed in 6.0.3), so they misread these files too. To write one page per column chunk as before, set `DataPageSize` and `DataPageRowCountLimit` to `int.MaxValue`.
- For a nullable column, `ReadRawColumnDataBaseAsync(field)` returns fewer `Values` than before: only the defined ones (see bugs fixed). Use the definition levels, or `NullableValues`, for the number of entries. `ReadRawAsync` into your own buffers is unchanged.

# 6.3.0

## New
- `ParquetRowGroupWriter.WriteAllPartsAsync` has an overload that takes custom column metadata, like `WriteAsync` already did. The existing overload is unchanged. ([#794](../issues/794.md))
- `ParquetWriter.SortingColumns` declares which columns the rows are sorted by, written to the metadata of each row group created after it is set, like pyarrow's `sorting_columns`. Some readers, e.g. DataFusion, use it to skip sorting. Parquet.Net does not sort or check the data, so only declare an order the rows really have. ([#614](../issues/614.md))

## Improvements
- Class deserializer reads required columns into properties it treats as nullable, such as `string`, class, struct and list properties, without `[ParquetRequired]`. Files from pyarrow, Spark and other writers often have required columns, and reading them used to fail with "class definition level (1) does not match file's definition level (0)". Reading an optional column into a required property still fails, as the column can contain nulls. ([#434](../issues/434.md), [#535](../issues/535.md), [#613](../issues/613.md))

## Bugs fixed
- Columns inside lists and maps could not be read from data page V2 files, which pyarrow writes with `data_page_version="2.0"`. Reading failed with "The method or operation is not implemented", because the V2 page reader stopped right after reading the repetition levels.
- `ParquetSerializer.DeserializeAsync` with `rowGroupIndex` allocated its result list for the rows of the whole file instead of just that row group, which could run out of memory on large files. Files with more than `int.MaxValue` rows also failed up front, trying to allocate a list of that size. ([#764](../issues/764.md))
- Reading strings into `string` (class serializer, untyped deserialization) took up to twice as long and allocated twice as much memory as 5.x, because every value was decoded and then copied again. Dictionary encoded columns were hit hardest: 5.x shared one string per dictionary value, 6.x made a copy for every row. Decoded `ReadOnlyMemory<char>` values are now backed by strings, so they turn into a `string` without a copy, and rows with the same dictionary value share one instance again. Code reading `ReadOnlyMemory<char>` itself can do the same with `MemoryMarshal.TryGetString`. ([#797](../issues/797.md))
- `ParquetSerializer.SerializeAsync` without `ParquetOptions.RowGroupSize` enumerated its input once per column. A lazy sequence, such as rows streamed from a database with `yield return`, ran again for every column, and if it returned different data the columns of a row could come from different reads. The input is now enumerated once. ([#552](../issues/552.md))
- `ParquetSerializer.SerializeAsync` and `SerializeUntypedAsync` without `ParquetOptions.RowGroupSize` wrote all rows into a single row group, holding them all in memory, although `ParquetOptions.DefaultRowGroupSize` (1,000,000 rows) is documented as the default. See breaking changes.
- Class serializer wrote `TimeSpan` properties as a struct of `TimeSpan`'s own properties (`Ticks`, `Days`, `TotalHours` and so on) that could not be read back. See breaking changes. ([#533](../issues/533.md))
- Class deserializer could not read dictionaries whose values are classes, structs or lists, e.g. `Dictionary<string, MyClass>` with two or more properties, or `Dictionary<string, List<int>>`. Reading failed with a `NullReferenceException` on the second column of the value, because the map released its entries as soon as every key had a value.
- Class and untyped deserialization could not read lists of dictionaries, e.g. `List<Dictionary<string, T>>`, failing with "Unable to cast object of type 'Dictionary' to type 'ParquetMap'". ([#594](../issues/594.md))
- Untyped deserialization could not read dictionaries whose values are structs or lists, failing with "Instance property 'Item(String)' is not defined for type ParquetMapKV".
- `[ParquetRequired]` had no effect on class and struct properties, so they were always written as optional structs. See breaking changes.
- Class serializer wrote F# records with mutable fields twice, e.g. columns `A` and `A@`, because it also picked up the public backing field the F# compiler generates. Fields with `@` in their name are compiler generated and now skipped. ([#557](../issues/557.md))
- `DELTA_BYTE_ARRAY` strings with non-ASCII text could be read wrong: prefix lengths, which count bytes, were applied to already decoded characters, so e.g. "héllo2" following "héllo1" came back corrupted. Values are now rebuilt as bytes and then decoded.

## Breaking changes
- `[ParquetRequired]` on class and struct properties now makes the class serializer write them as required structs. A null value is written as a struct of empty fields, like a null `[ParquetRequired]` string is written as `""`. Files written by the same classes therefore have a different schema than before. When reading, the struct is still treated as optional, so files with an optional struct for the property, such as those written by earlier versions or by pyarrow and Spark, keep reading as before, and null structs come back as null.
- `TimeSpan` now fails with a `NotSupportedException`, in the class serializer and in `DataField`, because Parquet has no duration type. Store it as a `long` (e.g. `Ticks`) or use `TimeOnly` for a time of day. ([#533](../issues/533.md))
- `ParquetMicroSecondsTimeAttribute`, which set the precision of `TimeSpan` properties but has had no effect since 6.0.0, is now `[Obsolete]`, so using it gives warning CS0618 (an error with `TreatWarningsAsErrors`). It will be removed in a future release.
- `ParquetSerializer.SerializeAsync` and `SerializeUntypedAsync` without `ParquetOptions.RowGroupSize` now write row groups of `DefaultRowGroupSize` (1,000,000 rows), so larger inputs get several row groups; set `RowGroupSize` to choose a different size. Empty input now writes a file with no row groups, as it already did with `RowGroupSize` set, instead of one empty row group; the schema is in the footer either way and readers return no rows from both.

# 6.2.0

## New
- Reading `FLOAT` and `DOUBLE` columns encoded with ALP (Adaptive Lossless floating-Point, encoding 10), the new floating-point encoding in the Parquet format (currently marked as preview). Decoding only; Parquet.Net does not write ALP. The reserved ALP-RD mode is not supported and reported as such. ([#3](https://github.com/mukunku/parquet-dotnet/issues/3))
- `ParquetOptions.DateTimeOutOfRangeHandling` controls what happens when a DATE, TIMESTAMP or INT96 value is outside the range `DateTime` / `DateOnly` can represent (years 1 to 9999): `Throw` (default) raises a `ParquetException` naming the column and the raw value, `Clamp` returns the type's `MinValue` / `MaxValue`. Such values are valid Parquet, e.g. DuckDB writes `infinity` / `-infinity` as the largest / smallest possible values.

## Improvements
- "Serialize" is now spelled consistently (it was mixed with "serialise") in documentation comments and exception messages, e.g. "failed to serialize data column". Public API names were not affected. ([#608](../issues/608.md))

## Bugs fixed
- RLE encoded boolean columns, which pyarrow writes by default in data page V2, were read as all `false` (in 5.x they threw `DivideByZeroException`). Booleans are now decoded with bit width 1 and the 4 byte length prefix the spec requires in data pages. ([#638](../issues/638.md))
- Metadata fields unknown to this version (e.g. added by newer writers) were not skipped correctly: skipping an unknown struct read its fields' headers but not their values, so the metadata after it was misread, and unknown sets and maps could not be skipped at all ("don't know how to skip type Set"). Lists, sets and maps of booleans were skipped short as well. ([#640](../issues/640.md), [#544](../issues/544.md), [#800](../issues/800.md))
- Truncated metadata, e.g. from an interrupted write, could make reading hang forever, because the end of the stream was taken for a varint continuation byte. It now fails with a `ThriftProtocolException`. ([#723](../issues/723.md))
- UUID (`Guid`) min/max statistics were written in .NET's mixed endian `Guid` byte order while the data is big endian (RFC 4122), so other readers saw wrong ranges, e.g. a max smaller than many of the values, which can make query engines skip row groups that do contain matching rows. Statistics are now written in the same byte order as the data, and UUID statistics are read back as `Guid` instead of `null`. ([#758](../issues/758.md))
- Timestamp min/max statistics were always written in milliseconds, while the data is written in the column's unit, so for microsecond and nanosecond columns they were 1000x and 1000000x too small. Like the UUID bug above, this can make query engines skip row groups that contain matching rows. Statistics now use the same conversion as the data. ([#769](../issues/769.md))
- `TIMESTAMP(MICROS)` and `TIMESTAMP(NANOS)` columns that are not adjusted to UTC (`isAdjustedToUTC: false`) stored local `DateTime` values converted to UTC, but read them back as local time, so the values came back shifted by the UTC offset. `TIMESTAMP(MILLIS)` columns that are adjusted to UTC had the opposite problem: local values were stored without converting to UTC. Values are now converted to UTC only when the column is UTC adjusted, as the Parquet spec defines.
- Class serializer and untyped deserialization lost data in lists with nullable elements, such as `List<string>` or pyarrow's default `list<string>`: null elements were skipped (`["a", null, "b"]` read as `["a", "b"]`) and empty lists were read as null. This affected files written by Parquet.Net too. ([#4](https://github.com/mukunku/parquet-dotnet/issues/4))
- Untyped deserialization returned strings and byte arrays inside lists and maps as `ReadOnlyMemory<char>` / `ReadOnlyMemory<byte>`, ignoring `ParquetOptions.PreferUntypedString` and `PreferUntypedByteArray`, which only applied to single values. ([#4](https://github.com/mukunku/parquet-dotnet/issues/4))
- DATE and TIMESTAMP (millis and micros) values outside years 1 to 9999, including DuckDB's `infinity` / `-infinity`, failed with "Value to add was out of range" without saying which column, also when reading DATE as `DateOnly`.
- INT96 columns could not be read with `ParquetOptions.TreatBigIntegersAsDates = false`, and `BigInteger` columns (which are INT96) could not be written. Both failed with "Cannot use type 'System.Numerics.BigInteger'. Only value types without pointers or references are supported". Their statistics were written with too few bytes and read back as null. Values are now read and written as 12 byte signed integers, and writing a value that does not fit throws a `ParquetException` naming the column.
- INT96 timestamps after year 9999 failed with "Year, Month, and Day parameters describe an un-representable DateTime" without saying which column. Timestamps before year 1 were silently changed to year 1 keeping month and day (e.g. julian day 0 became `0001-11-24`), or threw for some dates such as 29 February. Because the dictionary page is decoded up front, a single such value made the whole column unreadable even if no row used it.
- Class serializer wrote `TimeOnly` values as .NET ticks into columns annotated as `TIME(MICROS)`, so other readers (pyarrow, DuckDB, Spark etc.) saw wrong times, typically wrapped past midnight (e.g. `10:30` read as `09:00`). Reading had the same mistake in reverse, so files from other writers came back 10x too small. `TimeOnly` is now stored and read as real microseconds since midnight. ([#796](../issues/796.md))
- Class serializer could not read or write `TimeOnly` with `[ParquetTime(Precision = TimeUnitPrecision.Millis)]` at all ("No coercion operator is defined between types...").
- Class serializer now throws a clear `InvalidCastException` when the class time precision does not match the file's (e.g. a `TimeOnly` property, which is micros, against a `TIME(NANOS)` column) instead of silently misreading the data.
- Plain decoder ignored `TIME(NANOS)` and decoded values as microseconds, producing wrong values or throwing "Ticks must be between 0 and TimeOnly.MaxValue.Ticks".
- `DELTA_BINARY_PACKED` columns could only be read as plain integers. Columns with a logical type over INT32/INT64 (`DateTime`, `DateOnly`, `TimeOnly`, `TimeSpan`, `decimal` etc.) failed to read. They are now decoded the same way as `PLAIN` pages. First released in the 6.1.0-delta-fix build (`6.1.0-mukunku` on NuGet).
- `BYTE_STREAM_SPLIT` columns could only be read as plain numbers. Any column converted from its physical value (`DateTime` and `DateOnly` from DATE/TIMESTAMP, `decimal` and `BigDecimal` from INT32/INT64/FIXED_LEN_BYTE_ARRAY, and fixed length byte arrays such as UUIDs) failed with `NotSupportedException` carrying just the type name, e.g. "DateTime". pyarrow writes such columns when `use_byte_stream_split` is enabled for them.
- Files with an implicit list of several fields, i.e. a `repeated group` without `LIST` annotation such as `repeated group addresses { required binary street; optional int32 zip; }` (common from protobuf/thrift based writers), could not be opened at all: reading the schema failed with "Implicit list with multiple children is currently not supported". Such groups are now read as a required list of required structs, as the Parquet spec defines and pyarrow does. Note the class serializer still does not map them to `List<T>` properties; use the low-level API or untyped deserialization.
- Files with a `MAP` whose `key_value` group has no `value` field (allowed by the spec, making the map a set of keys) could not be opened: reading the schema failed with "dictionary container must have exactly 2 children but 1 found". Such maps are now read as a list of their keys, as pyarrow does.
- Implicit lists (unannotated `repeated` fields) were not recognised as lists when the column before them in the schema had an annotation (e.g. a string or a date), because the "not inside a LIST or MAP group" check looked at the previous schema element instead of the parent. Their data was then read with wrong repetition levels.
- Plain decoding of `BYTE_ARRAY` / `FIXED_LEN_BYTE_ARRAY` values (binary, strings, decimals) did not check the remaining page data. A page shorter than its header says failed with a bare "Specified argument was out of the range of valid values" or "Index was outside the bounds of the array", and a negative length was silently read as an empty value. These now throw `ParquetException` naming the column, e.g. "column 'name': page data ends after 1 of 2 values, file is corrupt".
- A `BYTE_ARRAY` DECIMAL containing an empty byte array was skipped without being counted, shifting the following values into the wrong rows and then reading past the end of the page. It now throws a `ParquetException` naming the column, consistent with pyarrow which rejects such values too.
- Files compressed with the legacy `LZ4` codec by parquet-mr (Spark, Hive and other Hadoop based writers) could not be read. parquet-mr wraps LZ4 blocks in Hadoop framing, which was decoded as raw LZ4, producing garbage. Like Arrow, the reader now tries Hadoop framing first and falls back to a raw block (as written by parquet-cpp and Parquet.Net). LZ4 decompression failures are now reported instead of being ignored.
- `ParquetRowGroupReader.ReadAsync` into nullable memory (`Memory<T?>`) could return random nulls for required columns, shifting the following values, because the pooled definition level buffer was not cleared.
- Data page V2 reader skipped repetition/definition levels based on the schema instead of the byte lengths in the page header. Pages carrying levels the schema does not expect (e.g. definition levels on a required column) were decompressed from the wrong offset, failing with "The archive entry was compressed using an unsupported compression method" for GZIP.

## Breaking changes
- The `Microsoft.IO.RecyclableMemoryStream` dependency is updated from 3.0.1 to 4.0.1, a new major version. Projects that reference 3.x directly will be moved to 4.x.
- `CompressionMethod.LZ4` is now `[Obsolete]`, so using it gives warning CS0618 (an error with `TreatWarningsAsErrors`). The legacy LZ4 codec is deprecated in the Parquet format because writers never agreed on it: Parquet.Net writes a raw block, which parquet-mr (Spark, Hive) cannot read, and DuckDB does not support the codec at all. Use `CompressionMethod.Lz4Raw` instead. Writing `LZ4` still works as before, and reading `LZ4` files is not affected.
- The default `ParquetOptions.CompressionLevel` is `Optimal` again. It was silently changed to `SmallestSize` in 6.0.0, which made gzip, Brotli, Zstd and LZ4 writes slower (Snappy has no levels). Set `CompressionLevel = CompressionLevel.SmallestSize` to keep the 6.0 / 6.1 behaviour. ([#765](../issues/765.md))
- `TimeOnly` columns **written by 6.1.x class serializer** contain .NET ticks, not microseconds. 6.2.0 reads them the same way every other Parquet reader does: values come back 10x too large, and times after about 02:24 throw. If you have such files, read them with 6.1.x and rewrite them with 6.2.0. Files from other writers and from Parquet.Net before 6.1.0 are not affected. ([#796](../issues/796.md))
- Out-of-range DATE, TIMESTAMP and INT96 values now throw `ParquetException` instead of `ArgumentOutOfRangeException`. INT96 timestamps before year 1 now also throw by default, instead of returning a made-up date in year 1. Set `ParquetOptions.DateTimeOutOfRangeHandling` to `Clamp` to get `MinValue` / `MaxValue` instead.
- Writing a local `DateTime` (`DateTimeKind.Local`) stores a different value in two kinds of `TIMESTAMP` column. Micros and nanos columns that are not adjusted to UTC now store the wall clock time instead of the UTC time. Millis columns that are adjusted to UTC now store the UTC time instead of the wall clock time. UTC and `Unspecified` values, and legacy `DateAndTime` / `DateAndTimeMicros` columns, are not affected.
- Untyped deserialization now returns strings and byte arrays inside lists and maps as `string` / `byte[]` instead of `ReadOnlyMemory<char>` / `ReadOnlyMemory<byte>`, e.g. `List<string>` instead of `List<ReadOnlyMemory<char>?>`, as single values already were. Set `ParquetOptions.PreferUntypedString` / `PreferUntypedByteArray` to `false` to keep `ReadOnlyMemory`.

# 6.1.0

## New

- **Big TIME** improvements (potentially breaking). Parquet.Net treats `TIME` logical type as `int` or `long` depending on precision and does not attempt to convert to .NET native temporal types which may lose precision. Class serializer also understands `TimeOnly`. Time uses new schema field `TimeDataField` which also allows specifying precision and UTC adjustment.

## Improvements
- Exposed `WriteAllPartsAsync` internal method for callers who wish to manually supply definition levels and values (really low-level high-performance API). As wished by @spanglerco in #755.
- `BigDecimal` encoding 7–17% speed improvement depending on precision and data size. By @rferraton in #740.
- Marked INT96 `DateTimeKind` as `Unspecified` by @Kuinox in #695.
- Documentation moved to a [dedicated space](https://www.aloneguid.uk/projects/parquet-dotnet/) to break from the GitHub markdown limitations.

## Bugs fixed
- Legacy `TIME_MILLIS` converted type was not handled at all, now it's treated as `int`, and `TIME_MICROS` is handled as `long`, which is consistent with `TIME` logical type.
- `TimeSpan` and `TimeOnly` in class serializer defaults to millisecond precision (used to be microseconds, but those types do not get enough precision to support this).
- .NET `TimeStamp` type does not map to anything now. Parquet time type which used to be used for mapping does not actually map well as they represent totally different temporal meanings (time of day and interval of time). If you need to represent a time interval, use `Interval` Type.
- Use absolute positioning on every page read, because in some edge cases page reader may not exhaust page data in #781 and #777 and 776 by @mukunku.


## Breaking changes
- `UseTimeOnlyTypeForTimeMillis` and `UseTimeOnlyTypeForTimeMicros` removed from `ParquetOptions` due to better time handling logic so they are not used anymore.

todo:
- should we even support TimeStamp? It can theoretically map to time, but actually no.
- Class serializer should not attemp to use ROM<char> for strings.

# 6.0.3

## Improvements
- `RawColumnData<T>` exposes `Values` and `NullableValues` properties and clear documentation (reported in #751 by @mukunku).
- Add corresponding `ReadAsync` overload for `byte[]` (reported by @danielearwicker in #754).

## Bugs fixed
- Column reader did not calculate the value count properly if one column chunk contained a dictionary page and more than one dictionary index page. Thanks @ben-hamida for reporting it in #749.
- Class serializer could not handle `string[]` members (but could `List<string>`) due to not using correct conversion methods from `ReadOnlyMemory<char>` to `string`. Thanks to @jamesryanbell for investigation and reporting #741.

# 6.0.2

- `ParquetRowGroupReader.ReadAsync` returns compacted values for nullable string columns (interleaved nulls lost) in #746. Thanks to @vchekfiscal.

# 6.0.1

Hot fix for #744 - string deserialisation helper always assumed nullable strings.

## Other
- Added future direction regardless LLM generated content. I'm getting really tired of this.

# 6.0.0

## Highlights

- Complete rewrite of the low-level API.
- .NET 8 is the minimum supported version.
- Massive performance and memory usage improvements. **1.7 to 43.0** times faster than V5. Significantly less memory usage. Officially faster than native library wrappers.

> V6 is a substantial rewrite of the low-level API, which addresses memory and performance issues. It's time to forget about the past and target modern .NET with modern APIs. The high-level API (class serializer) is not affected by these changes and should work as before logically, however you will see a massive performance increase and much lower memory usage. Parquet.Net development was pretty much stale for the last year or two, due to requirement for backward compatibility all the way to V1, and so I had to make a choice - whether stop adding any features and improvements, or break backward compatibility and make the library better. I chose the latter, and I hope you will like the new version as much as I do.

For slightly more details, see [this post](https://www.aloneguid.uk/posts/2026/04/parquet6/).

## Breaking changes

- To enable further evolution of this library, like using Spans, direct memory access, SIMD support and so on, I am dropping support for .NET Standard and older .NET versions. The minimum supported version of .NET is .NET 8. Supporting anything lower (or Windows specific .NET, which only shares the name and not much more with THE .NET) would require a lot of effort which I can't give you.
- `ParquetWriter` and `ParquetReader` only supports `IAsyncDisposable` now, so you should use `await using` instead of `using` when writing row groups. This is because some of the operations during writing are asynchronous and it would be a shame to not take advantage of that. Previously, `IDisposable` was supported as well, but that would occassionally cause write deadlocks.
- `ParquetRowGroupWriter` now accepts `ReadOnlyMemory<T>` instead of untyped `DataColumn` (which is now removed). This solves old dangling issue with inflexible memory useage, as users of the low-level API had to unnecessarily allocate memory just to write a column, often resuling in making large redundant copies.
- Same goes for `ParquetRowGroupReader`, which uses direct memory access interface instead of allocating a lot of memory via DataColumn and adding a lot of GC pressure.
- `CompressionMethod` and `CompressionLevel` are moved to `ParquetOptions` for consistency reasons.
- `ParquetOptions.UseDictionaryEncoding` and `ParquetOptions.UseDeltaBinaryPackedEncoding` is removed to avoid trying to dictionary-encode everything, which is not always the best choice. Instead, you can specify "encoding hints", which is more flexible and extensible, plus you can specify hint per encoding.
- `ParquetSerializerOptions` is removed as it was often duplicating `ParquetOptions` and adding confusion. Instead, you can specify all options in `ParquetOptions`, which is used by both low-level and high-level APIs, so there is only one set of options to manage.
- `FlatFileConverter` removed as it was subobtimal and half-done, and I don't want to maintain them in the long run.
- As with the latest V5 minor release, I have high hopes for managed .NET compression libraries maintained by the community, so there will be absolutely zero native dependencies. They were created in C++ as a separate project in the times when .NET was young and didn't have good support for such things, but now there are some great high-performance libraries available. If I have time to spend on improving compression performance, I'd rather contribute to those projects.
- `IParquetRowGroupReader` interface removed as it's not in use. Just use `ParquetRowGroupReader` directly.
- `ParquetReader.ReadEntireRowGroup` removed in favor of strongly typed alternatives.
- `IAsyncEnumerable` operations in `ParquetSerializer` are removed as they don't add anything in terms of performance - Parquet is not row-oriented format.
- `ParquetSerializer` untyped serialization methods renamed to contain "Untyped" in their name, to make it more clear that they are not the same as class serializer methods and have very different use cases.
- `ParquetSerializer` untyped deserialization is not experimental anymore, but it has changed signature to become stable.
- `ParquetSerializer` deserialization methods return `DeserializationResult<T>` which, in addition to data like before, also contains original file schema and custom metadata. This allows you to close the loop when writing custom metadata and reading it back using the same API. There is zero overhead to include schema and custom metadata in the result anyway. This also allows extending the result in the future with more information if needed, without breaking changes.

## Improvements

- Dictionary encoding supports adaptive sampling, by @meni-braun in #712.
- More APIs respect `CancellationToken` allowing you to cancel long-running parquet operations.
- Add IsAdjustedToUTC property to TimeOnlyDataField, by @rferraton in #727.
- `FileMerger` utililty is faster and more battle tested. Additionally, it allows specifying custom row group size.
- Added support for BYTE_SPLIT_STREAM encoding on write (#725).

## Bug fixes

- Decoder will prioritise logical type metadata when reading files, because some readers (like Arrow v22) do not write backward-compatible metadata anymore, in #719, #716 by @mukuntu, @aloneguid.
- Decode Zstd chunk with wrong length successfully, by @aloneguid in #717.

## Performance

- Serializer uses significantly less memory when serializing large collections.
- Dictionary encoder will give up earlier if cardinality is too high, without iterating all values. Less memory is allocated on early exit.
- Added initial support for hardware accelerated encoding/decoding (flag to turn it off is in `ParquetOptions`. Hardware acceleration will be added into more places as the library develops. At the moment:
    - BYTE_STREAM_SPLIT decoding is about twice faster with hardware acceleration.
    - PLAIN encoding for booleans is up to 12 times faster with hardware acceleration.
- Zstandard compression is up to twice faster, uses twice less memory and is forward-compatible with .NET 11 built-in implementation ([more details](https://www.aloneguid.uk/posts/2026/04/zstd-dotnet/)).


## Other changes

- Greatly simplified versioning logic in CI/CD, now the only place to set version is in `docs/release-notes.md` file, which also supports pre-release version logic.
- DuckDB integration tests removed, they turned out to be pretty much useless.
- Some tests made much cleaner and more manageable by removing Theory and replacing it with Facts, when Theory validation had too many edge cases and actually made tests less maintainable.
- `Parquet.Data.DataAnalysis` logic greatly simplified, T4 template removed.
- Updated to the latest `parquet.thrift` to enable further feature implementations.

# 5.5.0

## Improvements

- **BREAKING:** ParquetSerializer deserialization generic methods now constrain the type parameter to `class, new()` (previously `new()` only). This explicitly prevents using value types as deserialization targets (#698).
- `TimeSpanDataField` constructor has an option to set `IsAdjustedToUTC` (#650).
- `IAsyncEnumerable<T>` is limited to .NET 10 and above now.
- Allow reading and writing really large decimal values from Parquet files (larger than 29 significant digits) (#689, #697).
- Column Chunk encodings are populated according to their use rather than being hardcoded (#628).
- Internally, compression/decompression logic has been changed to use managed external packages for Snappy and Zstandard algorithms. IronCompress dependency is now completely removed, because there are decent managed implementations available nowadays. This will also allow to upgrade compression libraries more easily in the future and optimise memory usage. There is a slight memory usage improvement (~5%).

# 5.4.0

## Improvements

- It's now possible to serialize nested lists (list of lists, `List<List<T>>`) in class serializer, by @aloneguid in #612. Thanks @Vannevelj.
- Support for implicit parquet lists in schema parser and serializer, by @aloneguid and @mukunku in #681.
- Added `IAsyncEnumerable` serializer with `System.Linq.AsyncEnumerable`, by @Arithmomaniac in #674.
- All the documentation has been condensed and moved back to README file, making it easier to find and read, by @aloneguid.

## Bugs fixed

- When encoding `bool` values, the results are now consistent, by @Kevin-Ross-ECC in #643.
- `ParquetRowGroupWriter.Dispose()` will not throw exceptions as it conflicts with `try/catch/finally` ideology. You should call `CompleteValidate` after writing all columns instead. Thanks to @rkarim-nnk in #666.
- Required struct members were always annotated as optional, by @aloneguid in #582.

# 5.3.0

## New features

- Added support for BYTE_STREAM_SPLIT encoding, by @alex-harper in #539.
- DELTA_BINARY_PACKED is supported on more data types (short, ushort, ulong, uint), by @ee-naveen and @wickedmachinator in #599.

## Improvements

- Added cancellation token to `ReadEntireRowGroupAsync` for consistency with the rest of the API, by @kiloOhm in #647.
- Added validation to prevent writing malformed Parquet files, by @Kuinox in #656.
- Necessary fixes to get .NET 10 ready.

## Bug fixes

- `DataPageHeaderV2.IsCompressed` is defaulting to false on read even though the spec seems to say it should be true, by @ngbrown in #625.
- Class deserialiser can handle pre-initialised dictionaries, by @kiloOhm in #651.
- Add bounds check for `pageSize` in `RleBitpackedHybridEncoder.Decode`, by @mlptownsend in #662.

## Tests

- Added DuckDB for integration tests (#661 by @aloneguid).

# 5.2.0

## Improvements

- Exposed `FieldId` in `DataField` by @Hrachkata in #632.
- Handle decimals with no scale defined: `DECIMAL(X, 0)` by @mukunku in #602.
- Documentation fixes.

## Bug fixes

- Fixed parsing empty byte arrays in #616 by @Kuinox.
- Fixed `ArgumentException` "destination is too short" when reading a parquet file generated by DuckDB, by @BMehlkop in #636.
- Fixed class serialisation bug that didn't handle empty/null list of nullable type, by @mrinal-thomas in #630.
- Fix dictionary serialisation issue when key is non-nullable in #606 by @AshishGupta1995.

## Floor

- *floor* (experimental UI) is discontinued due to having massive performance issues with Avalonia. I don't think Avalonia is a suitable UI framework for low latency desktop applications.

# 5.1.1

## Improvements

- `RecyclableMemoryStreamManager` exposes memory settings in `ParquetOptions`, by @DrewMcArthur in #597.

## Bug fixes

- Fixed ParquetSchema equality collisions in #596 by @goeffthomas.
- Fixed failures when decoding LZ4Raw encoding. Big shoutout to @mukunku for saving us from the data gremlins! See mukunku/ParquetViewer#126.
- Make `isAdjustedToUTC` default to true and allow it to be set, by @cliedeman in #547.

## Floor

- Turns out, MacOSX binaries were having an identity crisis because they were built by a Linux build server. They just couldn't get along! But fear not, this has been fixed. Big thanks to @daningalla and @dmunch in #587. It's like a tech peace treaty!

![floor](https://github.com/user-attachments/assets/6a643a36-36cd-4c1d-892b-3c6bd2593f27)

# 5.1.0

## Improvements

- Class-reflected schemas for `map` complex types will generate key/value properties with `key` and `value` names, respectively. This is required in order to deserialise externally generated parquet files with dictionaries.
- Updated dependent packages.
- Class deserializer will check for type compatibility when deserialising incompatible types, which will prevent accidental data loss or narrowing. Thanks to @dkotov in #573.
- Write RowGroup total size and compressed size by @justinas-marozas in #580.
- DELTA_BYTE_ARRAY aka "Delta Strings" encoding can read byte array types in addition to string types.

## Bug fixes

- Adopted to breaking change in Parquet specification (technically it's a fault of upstream, not this library's) resulting in bugs like #576 and #579.
- Boolean fields encoded in RLE failed to read at all. Technically RLE can be used for integer and booleans, but we only ever supported integers.

## Changes

- Removed .NET 6 build target as it is [out of support](https://devblogs.microsoft.com/dotnet/dotnet-6-end-of-support/).

## Floor

- Compiled using .NET 9 (upgrade from .NET 8).

# 5.0.2

## New features

- Untyped serialisation supports async enumerable, thanks to @flambert860 in #566.

## Improvements

- Serialisation of CLR (not Parquet) structs and nullable structs is now properly handled and supported, thanks to @paulengineer.
- Microsoft.Data.Analysis related functionality was moved out to a separate nuget package - `Parquet.Net.Data.Analysis`. This is because it introduces quite a few dependencies which are not always needed with the slim main package.
- For Windows, run unit tests on x86 and x32 explicitly.
- Improved GHA build/release process, combining all workflows into one and simplifying it, most importantly release management.

## Floor

- Application slimmed down a bit, removing "File Explorer". Sticking to doing one thing and do it well - view Parquet files.
- Due to Avalonia startup times being not satisfactory when you are in the "mode" (1-2 seconds) Floor will reuse existing instance to open a file rather than starting the app again.

## Announcements 🎉

There is a new, very young project I've been thinking a lot for a long time and finally started - [DeltaIO](https://github.com/aloneguid/delta). It's attempting to do what Parquet.Net did for Apache Parquet but for Delta tables. It heavily relies on this library to read delta logs and data from it. It's still very young, but if you are interested in Delta with .NET, please check it out, bookmark, start and leave feedbacks/suggestions.

# 5.0.1

## New feature

You can deserialise "required" lists and "required" list elements, as raised by @akaloshych84 in #502. See [nullability and lists](https://aloneguid.github.io/parquet-dotnet/serialisation.html#nullability-and-lists).

## Improvements

- Better error reporting in case class serializer has mismatched definition and repetition levels (as per #502).
- Pass property attributes down to list data field, by @agaskill in #559.

## Bug fixed

- Compression/decompression would fail on some platforms like x86 or Linux x86 with musl runtime.

## Floor

- `boolean` columns display as checks.
- Structs display as expandable objects, with properly aligned keys.

# 5.0.0

## Support Parquet.Net

![](https://camo.githubusercontent.com/0e4a4c9c33927ac9cf93907ec12a9b5e22f2d825954b6f2c50290269d3fa3aea/68747470733a2f2f6d656469612e67697068792e636f6d2f6d656469612f76312e59326c6b505463354d4749334e6a4578626a593265576335593246305a5735364d6d5234615745306444687a5a586c696458526d59575a79616a6c3162575a6964585a7063795a6c634431324d563970626e526c636d35686246396e61575a66596e6c666157516d593351395a772f3837434b4471457256664d71592f67697068792e676966)

If you find the project helpful, you can support Parquet.Net by starring it.

## Breaking changes

- This is the first version without old Table/Row API, which is now completely removed. This API was one of the major headaches and source of bugs since being introduced in the very first version of this library. If you need a similar functionality, consider [untyped serializer](https://aloneguid.github.io/parquet-dotnet/untyped-serializer.html) which should be stable enough (Floor utility relies on this exclusively for quite some time).
- `ParquetSerializer`'s `SerializeAsync` was accepting `ParquetSerializerOptions` but `DeserializeAsync` was accepting `ParquetOptions`. This is now aligned for consistency so they both use `ParquetSerializerOptions`.

## New features

- Class deserializer can optionally [ignore property name casing](https://aloneguid.github.io/parquet-dotnet/serialisation.html#ignoring-property-casing) (#536).

## Improvements

- `ParquetWriter` supports asynchronous dispose pattern (`IAsyncDisposable`), thanks to @andagr in #479.
- `IronCompress` upstream dependency updated to 1.6.0.

## Bugs fixed

- Nullable `Enum`s were not correctly unwrapped to primitive types, by @cliedeman in #551.
- Reverting #537 due to it breaking binary compatibility in 4.25.0. Thanks to @NeilMacMullen for reporting this.

# 4.25.0

## Improvements
- File merger utility has `Stream` overload for non file-based operations.
- File merger utility has extra overload to choose compression codec and specify custom metadata, by @dxdjgl in #519.
- Timestamp logical type is supported, by @cliedeman in #521.
- More data types support encoding using Dictionary encoding, by @EamonHetherton in #531.
- Support for Roslyn nullable types, by @ErikApption in #537.
- internal: fix return of `Decode` methods to returning the actual destination length, by @artnim in #543.

# 4.24.0

## New features
- [Enum serialization](https://aloneguid.github.io/parquet-dotnet/serialisation.html#enum-support) is supported, using Enum's underlying type as a storage type.
- `[ParquetIgnore]` is supported in addition to `[JsonIgnore]` for class properties. This is useful when you want to ignore a property in Parquet serialization but not in JSON serialization. Thanks to @rhvieira1980 in #411.
- By popular demand, there is now a `FileMerger` utility which can merge multiple parquet files into a single file by either merging files or actual data together.

## Improvements

- Nullable `TimeSpan` support in `ParquetSerializer` by @cliedeman in #409.
- `DataFrame` support for `int16/uint16` types by @asmirnov82 in #469.
- Dropping build targets for .NET Core 3.1 and .NET 7.0 (STS). This should not affect anyone as .NET 6 and 8 are the LTS versions now.
- Added convenience methods to serialize/deserialize collections into a single row group in #506 by @piiertho. 
- Serialization of interfaces and interface member properties is now supported, see #513 thanks to @Pragmateek.
- `ParquetReader` is now easier to use in LINQ expressions thanks to @danielearwicker in #509.
- Upgraded to latest IronCompress dependency.

## Bug fixes

- Loop will read past the end of a block #487 by @alex-harper.
- Decimal scale condition check fixed in #504 by @sierzput.
- Class schema reflector was using single cache for reading and writing, which resulted in incorrect schema for writing. Thanks to @Pragmateek in #514.
- Incorrect definition level for null values in #516 by @greg0rym.

## Parquet Floor
- New feature "File explorer" lists filesystem using a panel on the left, allowing you to quickly load different files in the same directory and navigate to other directories.
- Hovering over title will show full file path and load time in milliseconds.
- Right-click on a row shows context menu allowing to copy the row to clipboard in text format.
- Icon updated to use the official Parquet logo.
- You will get a notification popup if a new version of Parquet Floor is available.
- Telemetry agreement changed and made clearer to understand.


# 4.23.5

## Bug fixes

- Reading decimal fields ignores precision and scale by @sierzput in #482.
- UUID logical type was not read correctly, it must always be in big-endian format. Thanks to @anatoliy-savchak in #496.

# 4.23.4

## Bug fixes

Fixed regression in schema discovery of nullables for `DateTime`, `DateOnly`, `TimeOnly`.

# 4.23.3

Fixed regression in schema discovery of nullable `decimal` data types. Thanks to @stefer in #465 for investigating and reporting this.

# 4.23.2

## Bug fixes

- Avoid file truncation when serializing with Append = true by @danielearwicker in #462. 
- Failure to read Parquet file with `FIXED_LEN_BYTE_ARRAY` generated by Python in #463 thanks to @AndrewDavidLees by @aloneguid.

# 4.23.1

## Improvement

- Flat file converter understands simple arrays and lists.

# 4.23.0

## New features

- Class serializer now supports fields, in addition to properties (#405).
- New helper class `ParquetToFlatTableConverter` to simplify conversion of parquet files to flat data destinations.

## Bugs fixed

- .NET >= 6 specific types `DateOnly` and `TimeOnly` deserialization was failing due to schema validation errors (#395).
- `TimeOnly` nullability wasn't respected.
- Custom attributes like `[ParquetTimestamp]`, `[ParquetMicroSecondsTime]` or `[ParquetDecimal]` were ignored for nullable class properties (408).

## Floor

- Remembers theme variant - "light" or "dark".
- Ask for permission to send anonymous telemetry data on start.
- New button - reload file from disk.
- Simple conversion to CSV.
- Implemented version check on start.

# 4.22.1

## Improvements

- Deserialization into array of primitives is now supported on root class level in #456.
- Untyped deserialiser supports legacy arrays.

## Parquet Floor

- Schema will still be loaded even if a file has failed to load.
- Legacy arrays can be viewed.

# 4.22.0

## Improvements

- Added `ParquetSerializer` `DeserializeAsync` overloads accepting local file path (#379)

## Bug fixes

- `DataFrameReader` did not handle files with multiple row groups (#365)

## Parquet Floor

- Reduced binary size after enabling partial trimming.
- `byte[]` columns are left-aligned.
- Increased data cell top and bottom padding by 2.

# 4.21.0

## New features

- **Parquet Floor** can display low-level metadata.

## Fixes

- `NetBox` was exposing some internal types (#451)

## Experimental

**Parquet Floor** (reference implementation of desktop viewer) user interface improvements.

![](https://github.com/aloneguid/parquet-dotnet/blob/master/docs/img/floor.png?raw=true)

# 4.20.0

## New features

Support Writing Int64 timestamp MICROS unit (#362).

## Experimental features

Cross-platform desktop app called **Floor** is published as a part of this release.

# 4.19.0

## Improvements

- Pre-allocate result list capacity when serializing by @Arithmomaniac in #444.

## Experimental features

1. This release has [experimental API for a new "dictionary serializer"](https://aloneguid.github.io/parquet-dotnet/untyped-serializer.html) (name might change) to get you a taste of the future before row API will be deprecated in a very far future.
2. Codebase also includes an experimental cross-platform desktop application written in Avalonia to view parquet files. It's in very early stages but works for basic use cases. Avalonia app was included in the solution because it does not require any IDE add-ons, SDKs and so on and just builds with stock .NET 8 SDK. In the future the app will be pre-built for Linux, Windows (and possibly Mac with community help) and included in the build artifacts.

Looking forward to your thoughts!

# 4.18.1

Critical bug fix: reverting #423 as it introducing some side effects that prevent from generating correct files.

# 4.18.0

This is the next stability improvements release, and a big thanks to everyone who contributed! Without you this project would not be possible.

Please don't forget to star this project on GitHub if you like it, this helps the project grow and motivates the fellow contributors to keep contributing!

## Improvements

- Explicitly use invariant culture when encoding number types, eliminating the potential for generating invalid JSON by @rachied in #438.
- Added DeserializeAllAsync in #433 by @Arithmomaniac.
- Added option to reduce flushing of streams during write operation in #432 by @dxdjgl. 
- Added explicit target for `.NET 8` by @aloneguid.

## Bug fixes

- `DataFrameMapper` returns incompatible `DataFrameColumn` by @aloneguid (#343).

# 4.17.0

## Improvements

- Allow deserialization from open `RowGroupReader`s by @ddrinka in #423/#422.

## Bugs fixed

- Gracefully handle malformed fields with trailing bytes in the data by @mukunku in #413.
- `ParquetSerializer` doesn't support different `JsonPropertyName` and `ClrPropertyName` on struct fields by @mrinal-thomas in #410.
- `ParquetSerializer` can sometimes fail when populating `_typeToAssembler` cache in parallel by @scottfavre in #420/#411.

# 4.16.4

Class serializer was writing map key as optional (#396). Schema reflector for class serializer now emits non-nullable keys.

Validation for maps keys in schema was also added.

# 4.16.3

Delta encoding can be optionally turned off (thanks to @itayfisz for suggestion in #392).

# 4.16.2

**Critical Bug Fix in DELTA_BINARY_PACKED Decoding**: Adding first value to destination array before reading the block, by @ee-naveen in #391.

# 4.16.1

## Critical Bug Fixes

- Ensuring delta encoding footer blocks are complete And Handle Overflow by @ee-naveen in #387.
- Use PLAIN encoding for columns without defined data by @spanglerco in #388.

# 4.16.0

## New

- Markdown documentation fully migrated to [GitHub Pages](https://aloneguid.github.io/parquet-dotnet/). It was becoming slightly unmanageable and also recent GitHub updates made markdown files look awful. Also I kind of wanted to try [Writerside by JetBrains](https://lp.jetbrains.com/writerside/), and publish docs with pride ;) @aloneguid
- Class deserializer will now skip class properties and not throw an exception if they are missing in the source parquet file. Thanks to @greenlynx in #361.
- Column statistics can be read with zero cost without reading the data. Thanks to @mirosuav in #252, #368. 
- Support for `DELTA_BINARY_PACKED` encoding on write. This encoding is now default when writing `INT32` and `INT64` columns. Most of the work done by @ee-naveen in #382.

## Improvements

- IronCompress was updated to v1.5.1 by @aloneguid.

## Fixes

- Fix precision issues writing `DateTime` as milliseconds by @spanglerco in #312.
- In `DataColumnWriter`, `RecycableMemoryStream` wasn't used in a particular case, and instead `MemoryStream` was initialized directly. Thanks to @itayfisz in #373.
- Bitpacked Hybrid decoder was failing on columns containing exactly one value.

# 4.15.0

## Bugs Fixed

- strings **must** be null by default (#360). Thanks @waf!

## New Stuff

- You can force optionality of a schema field using the `[ParquetRequired]` attribute.
- `ParquetSerializer` validates class schema against actual file schema on deserialization and throws a helpful exception, like `System.IO.InvalidDataException : property 'Id' is declared as Id (System.String?) but source data has it as Id (System.String)` (you can spot the difference in nullability here).

# 4.14.0

- Added support for reading legacy array primitives collection serialized via legacy `ParquetConvert` class or some other legacy system, thanks to @PablitoCBR. This work was effectively taken [from his PR](https://github.com/aloneguid/parquet-dotnet/pull/351) and integrated more natively into this library. Thank you very much!

- Fixed deserializing parquet generated by Azure Data Explorer non-native writer by @mcbos in #357.

- re-worked build pipeline to separate build and release stage.
- use handcrafted release notes file and cut out last version notes with `grep`/`head`/`tail` on release. This is in order to improve release notes experience as autogenerated ones are often of sub-par quality.

# 4.13.0

- Add support for deserializing required strings by [@mcbos](https://github.com/mcbos) in [#341](https://github.com/aloneguid/parquet-dotnet/pull/341)
- Add support to .NET 6 TimeOnly type by [@ramon-garcia](https://github.com/ramon-garcia) in [#352](https://github.com/aloneguid/parquet-dotnet/pull/352)
- Support for reading and writing column chunk metadata by [@aloneguid](https://github.com/aloneguid) in [#354](https://github.com/aloneguid/parquet-dotnet/pull/354)