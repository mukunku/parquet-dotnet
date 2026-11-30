using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json.Serialization;
using System.Threading.Tasks;
using Parquet.Data;
using Parquet.File.Values.Primitives;
using Parquet.Schema;
using Parquet.Serialization;
using Parquet.Serialization.Attributes;
using Parquet.Test.Xunit;
using Xunit;

namespace Parquet.Test.Serialization;

/// <summary>
/// When writing tests for this class, please note that you must write the test for strong typed entities, and for
/// untyped dictionaries. This is because assembler and shredder has slightly different code paths for untyped
/// dictionaries, despite majority of the code being shared. Make the tests small and focused, and use the same test
/// data for both. It helps to debug expression trees easier.
/// </summary>
public class ParquetSerializerTest : TestBase {

    private async Task CompareAsync<T>(List<T> input, bool asJson = false, string? saveAsFile = null)
        where T : class, new() {

        // serialize to parquet
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(input, ms);

        if(saveAsFile != null) {
            await System.IO.File.WriteAllBytesAsync(saveAsFile, ms.ToArray());
        }

        // deserialize from parquet
        ms.Position = 0;
        DeserializationResult<T> deserializationResult = await ParquetSerializer.DeserializeAsync<T>(ms);
        IList<T> deserialized = deserializationResult.Data;

        // compare
        if(asJson) {
            XAssert.JsonEquivalent(input, deserialized);
        } else {
            Assert.Equivalent(deserialized, input);
        }
    }

    private async Task DictCompareAsync<TSchema>(List<Dictionary<string, object?>> input, bool asJson = false,
        string? writeTestFile = null) {

        // serialize to parquet
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeUntypedAsync(input, typeof(TSchema).GetParquetSchema(true), ms);

        if(writeTestFile != null) {
            await System.IO.File.WriteAllBytesAsync(writeTestFile, ms.ToArray());
        }

        // deserialize from parquet
        ms.Position = 0;
        DeserializationResult<Dictionary<string, object>> result = await ParquetSerializer.DeserializeUntypedAsync(ms);

        // compare
        if(asJson) {
            XAssert.JsonEquivalent(input, result.Data);
        } else {
            Assert.Equivalent(input, result.Data);
        }
    }

    class Record {
        public DateTime Timestamp { get; set; }
        public string? EventName { get; set; }
        public double MeterValue { get; set; }

        public Guid ExternalId { get; set; }
    }

    [Fact]
    public async Task Atomics_Simplest_Serde() {

        var data = Enumerable.Range(0, 1_000).Select(i => new Record {
            Timestamp = DateTime.UtcNow.AddSeconds(i),
            EventName = i % 2 == 0 ? "on" : "off",
            MeterValue = i,
            ExternalId = Guid.NewGuid()
        }).ToList();

        await CompareAsync(data);
    }

    [Fact]
    public async Task CustomMetadata_Serde() {

        var data = Enumerable.Range(0, 1_000).Select(i => new Record {
            Timestamp = DateTime.UtcNow.AddSeconds(i),
            EventName = i % 2 == 0 ? "on" : "off",
            MeterValue = i,
            ExternalId = Guid.NewGuid()
        }).ToList();

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms, customMetadata: new Dictionary<string, string> {
            { "source", "mssql" }
        });

        // check custom metadata written using raw api
        ms.Position = 0;
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        Assert.Equal("mssql", reader.CustomMetadata["source"]);

        // check custom metadata written using high-level api
        ms.Position = 0;
        DeserializationResult<Record> result = await ParquetSerializer.DeserializeAsync<Record>(ms);
        Assert.Equal("mssql", result.CustomMetadata["source"]);
    }


    [Fact]
    public async Task Atomics_Simplest_Serde_Dict() {

        var data = Enumerable.Range(0, 1_000).Select(i => new Dictionary<string, object?> {
            ["Timestamp"] = DateTime.UtcNow.AddSeconds(i),
            ["EventName"] = i % 2 == 0 ? "on" : "off",
            ["MeterValue"] = (double)i,
            ["ExternalId"] = Guid.NewGuid()
        }).ToList();

        await DictCompareAsync<Record>(data);
    }

    [Fact]
    public async Task CustomMetadata_Dict() {

        var data = Enumerable.Range(0, 1_000).Select(i => new Dictionary<string, object?> {
            ["Timestamp"] = DateTime.UtcNow.AddSeconds(i),
            ["EventName"] = i % 2 == 0 ? "on" : "off",
            ["MeterValue"] = (double)i,
            ["ExternalId"] = Guid.NewGuid()
        }).ToList();

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeUntypedAsync(data, typeof(Record).GetParquetSchema(true), ms, customMetadata: new Dictionary<string, string> {
            { "source", "mssql" }
        });

        // check custom metadata written
        ms.Position = 0;
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        Assert.Equal("mssql", reader.CustomMetadata["source"]);

        // check custom metadata written using high-level api
        ms.Position = 0;
        DeserializationResult<Record> result = await ParquetSerializer.DeserializeAsync<Record>(ms);
        Assert.Equal("mssql", result.CustomMetadata["source"]);
    }

    class RecordWithFields {
        public int IdProp { get; set; }

        public int IdField;
    }

    [Fact]
    public async Task Atomics_SimplestWithFields_Serde() {

        var data = Enumerable.Range(0, 1_000).Select(i => new RecordWithFields {
            IdProp = i,
            IdField = i
        }).ToList();

        await CompareAsync(data);
    }

    class RecordWithNewField : Record {
        public DateTime NewTimestamp { get; set; }
        public string? NewEventName { get; set; }
        public double NewMeterValue { get; set; } = 123;

        public Guid NewExternalId { get; set; }
    }

    /// <summary>
    /// Class specific, no case for untyped dictionaries
    /// </summary>
    [Fact]
    public async Task Atomics_With_New_Field_Skipped() {

        var data = Enumerable.Range(0, 1_000).Select(i => new Record {
            Timestamp = DateTime.UtcNow.AddSeconds(i),
            EventName = i % 2 == 0 ? "on" : "off",
            MeterValue = i,
            ExternalId = Guid.NewGuid()
        }).ToList();

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        ms.Position = 0;
        IList<RecordWithNewField> data2 = (await ParquetSerializer.DeserializeAsync<RecordWithNewField>(ms)).Data;

        Assert.Equal(data.Count, data2.Count);
        Assert.Equal(default, data2.First().NewTimestamp);
        Assert.Null(data2.First().NewEventName);
        Assert.Equal(123, data2.First().NewMeterValue);
        Assert.Equal(Guid.Empty, data2.First().NewExternalId);
    }

    class NullableRecord : Record {
        public int? ParentId { get; set; }

        public double? ParentMeterValue { get; set; }

        public decimal? ParentResolution { get; set; }
    }

    [Fact]
    public async Task Atomics_Nullable_Serde() {

        var data = Enumerable.Range(0, 1_000).Select(i => new NullableRecord {
            Timestamp = DateTime.UtcNow.AddSeconds(i),
            EventName = i % 2 == 0 ? "on" : "off",
            MeterValue = i,
            ParentId = (i % 4 == 0) ? null : i,
            ParentMeterValue = (i % 5 == 0) ? null : (double?)i,
            ParentResolution = (i % 6 == 0) ? null : (decimal?)i
        }).ToList();

        await CompareAsync(data);
    }

    [Fact]
    public async Task Atomics_Nullable_Serde_Dict() {

        var data = Enumerable.Range(0, 4).Select(i => new Dictionary<string, object?> {
            ["Timestamp"] = DateTime.UtcNow.AddSeconds(i),
            ["EventName"] = i % 2 == 0 ? "on" : "off",
            ["MeterValue"] = (double)i,
            ["ParentId"] = (i % 4 == 0) ? null : i,
            ["ExternalId"] = Guid.NewGuid()
        }).ToList();

        // drop null keys in source data to use for comparison, because untyped deserializer won't have them
        var dataNoNullKeys = data
            .Select(d => d.Where(kvp => kvp.Value != null)
                          .ToDictionary(kvp => kvp.Key, kvp => kvp.Value))
            .ToList();

        await DictCompareAsync<NullableRecord>(dataNoNullKeys);
    }

    class Primitives {
        [ParquetSimpleRepeatable]
        public List<bool>? Booleans { get; set; }

        [ParquetSimpleRepeatable]
        public List<short>? Shorts { get; set; }

        [ParquetSimpleRepeatable]
        public List<ushort>? UShorts { get; set; }

        [ParquetSimpleRepeatable]
        public List<int>? Integers { get; set; }

        [ParquetSimpleRepeatable]
        public List<uint>? UIntegers { get; set; }

        [ParquetSimpleRepeatable]
        public List<long>? Longs { get; set; }

        [ParquetSimpleRepeatable]
        public List<ulong>? ULongs { get; set; }

        [ParquetSimpleRepeatable]
        public List<float>? Floats { get; set; }

        [ParquetSimpleRepeatable]
        public List<double>? Doubles { get; set; }

        [ParquetSimpleRepeatable]
        public List<decimal>? Decimals { get; set; }

        [ParquetSimpleRepeatable]
        public List<DateTime>? DateTimes { get; set; }

        [ParquetSimpleRepeatable]
        public List<Interval>? Intervals { get; set; }

        [ParquetSimpleRepeatable]
        public List<string>? Strings { get; set; }
    }

    [Fact]
    public async Task TestData_LegacyPrimitivesCollectionArrays() {
        IList<Primitives> data = (await ParquetSerializer.DeserializeAsync<Primitives>(
            OpenTestFile("legacy_primitives_collection_arrays.parquet"))).Data;

        Assert.NotNull(data);
        Assert.Single(data);

        Primitives element = data[0];
        Assert.Equivalent(element.Booleans, new[] { true, false });
        Assert.Equivalent(element.Shorts, new short[] { 1, 2 });
        Assert.Equivalent(element.UShorts, new ushort[] { 1, 2 });
        Assert.Equivalent(element.Integers, new int[] { 1, 2 });
        Assert.Equivalent(element.UIntegers, new uint[] { 1, 2 });
        Assert.Equivalent(element.Longs, new long[] { 1, 2 });
        Assert.Equivalent(element.ULongs, new ulong[] { 1, 2 });
        Assert.Equivalent(element.Floats, new float[] { 1.2f, 1.3f });
        Assert.Equivalent(element.Doubles, new double[] { 1.2, 1.3 });
        Assert.Equivalent(element.Decimals, new decimal[] { 1.2m, 1.3m });
        Assert.Equivalent(element.DateTimes, new DateTime[] { new DateTime(2023, 01, 01), new DateTime(2023, 02, 01, 16, 30, 05) });
        Assert.Equivalent(element.Intervals, new[] { new Interval(0, 0, 0), new Interval(0, 1, 1) });
        Assert.Equivalent(element.Strings, new[] { "Hello", "People" });
    }


    [Fact]
    public async Task TestData_LegacyPrimitivesCollectionArrays_Dict() {
        DeserializationResult<Dictionary<string, object>> result = await ParquetSerializer.DeserializeUntypedAsync(
            OpenTestFile("legacy_primitives_collection_arrays.parquet"));

        Assert.NotNull(result.Data);
    }

    [Fact]
    public async Task TestData_DeltaCheckpoint_Untyped() {
        DeserializationResult<Dictionary<string, object>> result = await ParquetSerializer.DeserializeUntypedAsync(
            OpenTestFile("delta.checkpoint.parquet"));

        Assert.NotNull(result.Data);
    }

    class DeltaCheckpointAdd {
        [JsonPropertyName("path")]
        public string? Path { get; set; }

        [JsonPropertyName("size")]
        public long? Size { get; set; }

        [JsonPropertyName("partitionValues")]
        public Dictionary<string, string>? PartitionValues { get; set; }
    }

    class DeltaCheckpoint {
        [JsonPropertyName("add")]
        public DeltaCheckpointAdd? Add { get; set; }
    }

    [Fact]
    public async Task TestData_DeltaCheckpoint() {
        IList<DeltaCheckpoint> r = (await ParquetSerializer.DeserializeAsync<DeltaCheckpoint>(
            OpenTestFile("delta.checkpoint.parquet"))).Data;

        Assert.NotNull(r);

        // test one record
        Assert.NotEmpty(r);
        DeltaCheckpoint c = r.First();
        Assert.NotNull(c.Add);
        Assert.Equal("MediaTypeId=1/part-00000-5ac684fb-5248-4f07-8288-b0cc47cc9b97.c000.snappy.parquet", c.Add.Path);
        Assert.Equal(5671, c.Add.Size);
        Assert.NotNull(c.Add.PartitionValues);
        Assert.Single(c.Add.PartitionValues);
        Assert.Equal("1", c.Add.PartitionValues["MediaTypeId"]);
    }

    class Address {
        public string? Country { get; set; }

        public string? City { get; set; }
    }

    class AddressBookEntry {

        public string? FirstName { get; set; }

        public string? LastName { get; set; }

        public Address? Address { get; set; }
    }

    [Fact]
    public async Task Struct_Serde() {

        var data = Enumerable.Range(0, 1_000).Select(i => new AddressBookEntry {
            FirstName = "Joe",
            LastName = "Bloggs",
            Address = new Address() {
                Country = "UK",
                City = "Unknown"
            }
        }).ToList();

        await CompareAsync(data);
    }

    [Fact]
    public async Task Struct_Serde_Dict() {

        var data = Enumerable.Range(0, 1_000).Select(i => new Dictionary<string, object?> {
            ["FirstName"] = "Joe",
            ["LastName"] = "Bloggs",
            ["Address"] = new Dictionary<string, object> {
                ["Country"] = "UK",
                ["City"] = "Unknown"
            }
        }).ToList();

        await DictCompareAsync<AddressBookEntry>(data, true);
    }


    class MovementHistory {
        public int? PersonId { get; set; }

        public string? Comments { get; set; }

        public List<Address>? Addresses { get; set; }
    }

    [Fact]
    public async Task Struct_WithNullProps_SerdeAsync() {

        var data = Enumerable.Range(0, 10).Select(i => new AddressBookEntry {
            FirstName = "Joe",
            LastName = "Bloggs"
            // Address is null
        }).ToList();

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        // Address.Country/City must be RL: 0, DL: 0 as Address is null

        ms.Position = 0;
        IList<AddressBookEntry> data2 = (await ParquetSerializer.DeserializeAsync<AddressBookEntry>(ms)).Data;

        XAssert.JsonEquivalent(data, data2);
    }

    [Fact]
    public async Task Struct_With_NestedNulls_SerdeAsync() {

        var data = new List<AddressBookEntry> {
            new AddressBookEntry {
                FirstName = "Joe",
                LastName = "Bloggs",
                Address = new Address() {
                    City = null,
                    Country = null
                }
            }
        };

        await CompareAsync(data);
    }

    [Fact]
    public async Task List_Structs_Serde() {
        var data = Enumerable.Range(0, 1_000).Select(i => new MovementHistory {
            PersonId = i,
            Comments = i % 2 == 0 ? "none" : null,
            Addresses = Enumerable.Range(0, 4).Select(a => new Address {
                City = "Birmingham",
                Country = "United Kingdom"
            }).ToList()
        }).ToList();

        await CompareAsync(data);
    }

    [Fact]
    public async Task List_Structs_Serde_Dict() {
        var data = Enumerable.Range(0, 1).Select(i => new Dictionary<string, object?> {
            ["PersonId"] = i,
            ["Comments"] = i % 2 == 0 ? "none" : null,
            ["Addresses"] = Enumerable.Range(0, 4).Select(a => new Dictionary<string, object?> {
                ["City"] = "Birmingham",
                ["Country"] = "United Kingdom"
            }).ToList()
        }).ToList();

        await DictCompareAsync<MovementHistory>(data);
    }

    class ListOfMapsPoco {
        public int Id { get; set; }

        public List<Dictionary<string, string>>? Maps { get; set; }
    }

    [Fact]
    public async Task List_Maps_Simple_Serde() {
        var data = Enumerable.Range(0, 10).Select(i => new ListOfMapsPoco {
            Id = i,
            Maps = Enumerable.Range(0, 2).Select(m => new Dictionary<string, string> {
                ["First"] = "Value1",
                ["Second"] = "Value2"
            }).ToList()
        }).ToList();

        await CompareAsync(data);
    }

    class ListOfListsOfAtomicsPoco {
        public int Id { get; set; }
        public List<List<int>>? Lists { get; set; }

    }

    [Fact]
    public async Task List_List_Atomics_Serde() {
        var data = Enumerable.Range(0, 10).Select(i => new ListOfListsOfAtomicsPoco {
            Id = i,
            Lists = Enumerable.Range(0, 2).Select(m => new List<int> { 1, 2, 3 }).ToList()
        }).ToList();

        await CompareAsync(data);
    }

    class ListOfDictionariesOfStructsItemPoco {
        public int Id { get; set; }

    }

    class ListOfDictionariesOfStructsPoco {
        public int Id { get; set; }
        public List<Dictionary<string, ListOfDictionariesOfStructsItemPoco>>? Maps { get; set; }
    }


    [Fact]
    public async Task List_Maps_StuctValue_Serde() {
        var data = Enumerable.Range(0, 10).Select(i => new ListOfDictionariesOfStructsPoco {
            Id = i,
            Maps = Enumerable.Range(0, 2).Select(m => new Dictionary<string, ListOfDictionariesOfStructsItemPoco> {
                ["First"] = new ListOfDictionariesOfStructsItemPoco { Id = 1 },
                ["Second"] = new ListOfDictionariesOfStructsItemPoco { Id = 2 }
            }).ToList()
        }).ToList();

        await CompareAsync(data);
    }


    [Fact]
    public async Task List_Null_Structs_Serde() {
        var data = Enumerable.Range(0, 1_000).Select(i => new MovementHistory {
            PersonId = i,
            Comments = i % 2 == 0 ? "none" : null,
            Addresses = null
        }).ToList();

        await CompareAsync(data);
    }

    [Fact]
    public async Task List_Empty_Structs_Serde() {
        var data = Enumerable.Range(0, 1_000).Select(i => new MovementHistory {
            PersonId = i,
            Comments = i % 2 == 0 ? "none" : null,
            Addresses = new()
        }).ToList();

        await CompareAsync(data);
    }

    class MovementHistoryCompressed {
        public int? PersonId { get; set; }

        public List<int>? ParentIds { get; set; }
    }

    class MovementHistoryNullableCompressed {
        public int? PersonId { get; set; }

        public List<int?>? ParentIds { get; set; }
    }

    class MovementHistoryCompressedWithArrays {
        public int? PersonId { get; set; }

        public int[]? ParentIds { get; set; }
    }


    [Fact]
    public async Task List_Atomics_Serde() {

        var data = Enumerable.Range(0, 100).Select(i => new MovementHistoryCompressed {
            PersonId = i,
            ParentIds = Enumerable.Range(i, 4).ToList()
        }).ToList();

        await CompareAsync(data);
    }

    [Fact]
    public async Task List_NullableAtomics_Serde() {

        var data = Enumerable.Range(0, 100).Select(i => new MovementHistoryNullableCompressed {
            PersonId = i,
            ParentIds = Enumerable.Range(i, 4).Select(i => (int?)i).ToList()
        }).ToList();

        await CompareAsync(data);
    }

    [Fact]
    public async Task Arrays_Atomics_Serde() {

        var data = Enumerable.Range(0, 100).Select(i => new MovementHistoryCompressedWithArrays {
            PersonId = i,
            ParentIds = Enumerable.Range(i, 4).ToArray()
        }).ToList();

        await CompareAsync(data);
    }

    [Fact]
    public async Task List_Atomics_Serde_Dict() {

        var data = Enumerable.Range(0, 100).Select(i => new Dictionary<string, object?> {
            ["PersonId"] = new int?(i),
            ["ParentIds"] = Enumerable.Range(i, 4).ToList()
        }).ToList();

        await DictCompareAsync<MovementHistoryCompressed>(data);
    }

    [Fact]
    public async Task List_NullableAtomics_Serde_Dict() {

        var data = Enumerable.Range(0, 100).Select(i => new Dictionary<string, object?> {
            ["PersonId"] = new int?(i),
            ["ParentIds"] = Enumerable.Range(i, 4).Select(i => (int?)i).ToList()
        }).ToList();

        await DictCompareAsync<MovementHistoryNullableCompressed>(data);
    }

    [Fact]
    public async Task Array_Atomics_Serde_Dict() {

        var data = Enumerable.Range(0, 100).Select(i => new Dictionary<string, object?> {
            ["PersonId"] = i,
            ["ParentIds"] = Enumerable.Range(i, 4).ToList()
        }).ToList();

        await DictCompareAsync<MovementHistoryCompressedWithArrays>(data);
    }

    [Fact]
    public async Task List_Atomics_Empty_Serde() {

        var data = new List<MovementHistoryCompressed> {
            new MovementHistoryCompressed {
                PersonId = 0,
                ParentIds = new() { 1, 2 }
            },
            new MovementHistoryCompressed {
                PersonId = 1,
                ParentIds = new List<int>()
            },
            new MovementHistoryCompressed {
                PersonId = 2,
                ParentIds = new() { 3, 4, 5 }
            }
        };

        // serialize
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);


        // low-level validate that the file has correct levels
        ms.Position = 0;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms)) {
            using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
            using(RawColumnData<int> col = await rgr.ReadRawColumnDataAsync<int>(reader.Schema.DataFields[1])) {
                // one entry per level: the empty list has no value
                Assert.Equal(new int?[] { 1, 2, null, 3, 4, 5 }, col.NullableValues.ToArray());
                Assert.Equivalent(new int[] { 2, 2, 1, 2, 2, 2 }, col.DefinitionLevels.ToArray());
                Assert.Equivalent(new int[] { 0, 1, 0, 0, 1, 1 }, col.RepetitionLevels.ToArray());
            }
        }

        // deserialize
        ms.Position = 0;
        IList<MovementHistoryCompressed> data2 = (await ParquetSerializer.DeserializeAsync<MovementHistoryCompressed>(ms)).Data;

        // assert
        XAssert.JsonEquivalent(data, data2);
    }

    [Fact]
    public async Task List_Atomics_Null_Serde() {

        var data = new List<MovementHistoryCompressed> {
            new MovementHistoryCompressed {
                PersonId = 0,
                ParentIds = new() { 1, 2 }
            },
            new MovementHistoryCompressed {
                PersonId = 1,
                ParentIds = null
            },
            new MovementHistoryCompressed {
                PersonId = 2,
                ParentIds = new() { 3, 4 }
            }
        };

        // serialize
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        // low-level validate that the file has correct levels
        ms.Position = 0;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms)) {
            using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
            using(RawColumnData<int> col = await rgr.ReadRawColumnDataAsync<int>(reader.Schema.DataFields[1])) {
                Assert.Equivalent(new int[] { 1, 2, 3, 4 }, col.NullableValues.ToArray());
                Assert.Equivalent(new int[] { 2, 2, 0, 2, 2 }, col.DefinitionLevels.ToArray());
                Assert.Equivalent(new int[] { 0, 1, 0, 0, 1 }, col.RepetitionLevels.ToArray());
            }
        }

        // deserialize
        ms.Position = 0;
        IList<MovementHistoryCompressed> data2 = (await ParquetSerializer.DeserializeAsync<MovementHistoryCompressed>(ms)).Data;

        // assert
        XAssert.JsonEquivalent(data, data2);
    }

    class IdWithKeywords {
        public int Id { get; set; }

        public string[] Keywords { get; set; } = Array.Empty<string>();
    }

    /// <summary>
    /// System.String is treated slightly different by the deserializer, because it needs to convert from
    /// <see cref="ReadOnlyMemory{char}"/>
    /// </summary>
    /// <returns></returns>
    [Fact]
    public async Task List_SystemString_Serde() {
        var data = new List<IdWithKeywords> {
            new IdWithKeywords { Id = 1, Keywords = new[] { "one", "two" } },
            new IdWithKeywords { Id = 2, Keywords = new[] { "one" }},
            new IdWithKeywords { Id = 2, Keywords = Array.Empty<string>()}
        };

        await CompareAsync(data);
    }


    class IdWithTags {
        public int Id { get; set; }

        public Dictionary<string, string>? Tags { get; set; }
    }


    [Fact]
    public async Task Map_Simple_Serde() {
        var data = Enumerable.Range(0, 10).Select(i => new IdWithTags {
            Id = i,
            Tags = new Dictionary<string, string> {
                ["id"] = i.ToString(),
                ["gen"] = DateTime.UtcNow.ToString()
            }
        }).ToList();

        await CompareAsync(data, true);
    }

    [Fact]
    public async Task Map_Simple_Serde_Dict() {
        var data = Enumerable.Range(0, 10).Select(i => new Dictionary<string, object?> {
            ["Id"] = i,
            ["Tags"] = new Dictionary<ReadOnlyMemory<char>, ReadOnlyMemory<char>?> {
                ["id".AsReadOnlyMemory()] = i.ToString().AsNullableReadOnlyMemory(),
                ["gen".AsReadOnlyMemory()] = DateTime.UtcNow.ToString().AsNullableReadOnlyMemory()
            }
        }).ToList();

        await DictCompareAsync<IdWithTags>(data, true);
    }

    class MapValuePoco {
        public string? First { get; set; }
        public string? Second { get; set; }
        public int Third { get; set; }
    }

    class IdWithStructMap {
        public int Id { get; set; }
        public Dictionary<string, MapValuePoco?>? Items { get; set; }
    }

    /// <summary>
    /// Maps with class values used to fail to read with a NullReferenceException on the value's second property: the map
    /// released its entry list once every key had a value, which already happens while reading the first property.
    /// </summary>
    [Fact]
    public async Task Map_StructValue_Serde() {
        var data = new List<IdWithStructMap> {
            new() { Id = 1, Items = new() {
                ["a"] = new MapValuePoco { First = "a1", Second = "a2", Third = 1 },
                ["b"] = new MapValuePoco { First = "b1", Second = null, Third = 2 },
                ["c"] = null
            } },
            new() { Id = 2, Items = new() },
            new() { Id = 3, Items = new() { ["d"] = new MapValuePoco { First = null, Second = "d2", Third = 4 } } },
        };

        await CompareAsync(data);
    }

    class IdWithListMap {
        public int Id { get; set; }
        public Dictionary<string, List<int>>? Items { get; set; }
    }

    [Fact]
    public async Task Map_ListValue_Serde() {
        var data = new List<IdWithListMap> {
            new() { Id = 1, Items = new() { ["a"] = [1, 2, 3], ["b"] = [4], ["c"] = [] } },
            new() { Id = 2, Items = new() { ["d"] = [5, 6] } },
        };

        await CompareAsync(data);
    }

    /// <summary>
    /// Untyped deserialization of maps whose values are structs or lists. It used to fail to compile the assembler with
    /// "Instance property 'Item(String)' is not defined for type ParquetMapKV", as only single column values were
    /// read through the map entry's Key/Value properties.
    /// </summary>
    [Fact]
    public async Task Map_StructAndListValue_Untyped() {
        using var structMs = new MemoryStream();
        await ParquetSerializer.SerializeAsync(new List<IdWithStructMap> {
            new() { Id = 1, Items = new() { ["a"] = new MapValuePoco { First = "a1", Second = "a2", Third = 1 }, ["c"] = null } },
            new() { Id = 2, Items = new() },
        }, structMs);
        structMs.Position = 0;
        IList<Dictionary<string, object>> structRows = (await ParquetSerializer.DeserializeUntypedAsync(structMs)).Data;

        var items = Assert.IsAssignableFrom<System.Collections.IDictionary>(structRows[0]["Items"]);
        var a = Assert.IsAssignableFrom<IDictionary<string, object>>(items["a"]);
        Assert.Equal(("a1", "a2", 1), ((string)a["First"], (string)a["Second"], (int)a["Third"]));
        Assert.Null(items["c"]);
        Assert.Empty(Assert.IsAssignableFrom<System.Collections.IDictionary>(structRows[1]["Items"]));

        using var listMs = new MemoryStream();
        await ParquetSerializer.SerializeAsync(new List<IdWithListMap> {
            new() { Id = 1, Items = new() { ["a"] = [1, 2], ["b"] = [] } },
        }, listMs);
        listMs.Position = 0;
        IList<Dictionary<string, object>> listRows = (await ParquetSerializer.DeserializeUntypedAsync(listMs)).Data;

        var lists = Assert.IsAssignableFrom<System.Collections.IDictionary>(listRows[0]["Items"]);
        Assert.Equal(new[] { 1, 2 }, Assert.IsAssignableFrom<IEnumerable<int>>(lists["a"]));
        Assert.Empty(Assert.IsAssignableFrom<IEnumerable<int>>(lists["b"]));
    }

    class ContainerForIdWithTags {
        public string? Name { get; set; }
        public IdWithTags? StructMember { get; set; }
    }


    [Fact]
    public async Task Map_InStruct_Serde() {
        var data = Enumerable.Range(0, 10).Select(i => new ContainerForIdWithTags {
            Name = "Joe",
            StructMember = new IdWithTags {
                Id = i,
                Tags = new Dictionary<string, string> {
                    ["id"] = i.ToString(),
                    ["gen"] = DateTime.UtcNow.ToString()
                }
            }
        }).ToList();

        await CompareAsync(data, true);
    }

    class IdWithNames {
        public int Id { get; set; }
        public Dictionary<int, string>? Names { get; set; }
    }

    [Fact]
    public async Task Map_Simple_With_Names_Dict_Serde() {
        var data = new List<Dictionary<string, object?>> {
    new Dictionary<string, object?> {
        ["Id"] = 1,
        ["Names"] = new Dictionary<int, ReadOnlyMemory<char>?> {
            [1] = "Name1".AsNullableReadOnlyMemory(),
            [2] = "name2".AsNullableReadOnlyMemory()
        }}};

        await DictCompareAsync<IdWithNames>(data, true);
    }

    [Fact]
    public async Task Append_reads_all_data() {
        var data = Enumerable.Range(0, 1_000).Select(i => new Record {
            Timestamp = DateTime.UtcNow.AddSeconds(i),
            EventName = i % 2 == 0 ? "on" : "off",
            MeterValue = i
        }).ToList();

        using var ms = new MemoryStream();

        const int batchSize = 100;
        for(int i = 0; i < data.Count; i += batchSize) {
            List<Record> dataBatch = data.Skip(i).Take(batchSize).ToList();

            ms.Position = 0;
            await ParquetSerializer.SerializeAsync(dataBatch, ms, new ParquetOptions { Append = i > 0 });
        }

        ms.Position = 0;
        IList<Record> data2 = (await ParquetSerializer.DeserializeAsync<Record>(ms)).Data;

        Assert.Equivalent(data2, data);
    }

    [Fact]
    public async Task Append_to_new_file_fails() {
        var data = Enumerable.Range(0, 10).Select(i => new Record {
            Timestamp = DateTime.UtcNow.AddSeconds(i),
            EventName = i % 2 == 0 ? "on" : "off",
            MeterValue = i
        }).ToList();

        using var ms = new MemoryStream();
        await Assert.ThrowsAsync<IOException>(async () => await ParquetSerializer.SerializeAsync(data, ms, new ParquetOptions { Append = true }));
    }

    [Fact]
    public async Task Append_to_existing_file_using_path_succeeds() {

        string tempPath = Path.GetTempFileName();

        try {
            await ParquetSerializer.SerializeAsync(
                new[] {
                    new Record {
                        Timestamp = DateTime.UtcNow,
                        EventName = "first",
                        MeterValue = 1
                    }
                },
                tempPath,
                new ParquetOptions { Append = false });

            await ParquetSerializer.SerializeAsync(
                new[] {
                    new Record {
                        Timestamp = DateTime.UtcNow,
                        EventName = "second",
                        MeterValue = 2
                    }
                },
                tempPath,
                new ParquetOptions { Append = true });

            await using ParquetReader reader = await ParquetReader.CreateAsync(tempPath);

            using(ParquetRowGroupReader reader0 = reader.OpenRowGroupReader(0)) {
                Assert.Equal(1, reader0.RowCount);
            }

            using(ParquetRowGroupReader reader1 = reader.OpenRowGroupReader(1)) {
                Assert.Equal(1, reader1.RowCount);
            }
        } finally {
            System.IO.File.Delete(tempPath);
        }
    }

    [Fact]
    public async Task Specify_row_group_size() {
        var data = Enumerable.Range(0, 100).Select(i => new Record {
            Timestamp = DateTime.UtcNow.AddSeconds(i),
            EventName = i % 2 == 0 ? "on" : "off",
            MeterValue = i
        }).ToList();

        using var ms = new MemoryStream();
        var options = new ParquetOptions { RowGroupSize = 20 };
        await ParquetSerializer.SerializeAsync(data, ms, options);

        // validate we have 5 row groups in the resulting file
        ms.Position = 0;
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        Assert.Equal(5, reader.RowGroupCount);
    }

    [Fact]
    public async Task Deserialize_per_row_group() {
        DateTime now = DateTime.UtcNow;
        int records = 100;
        int rowGroupSize = 20;

        var data = Enumerable.Range(0, records).Select(i => new Record {
            Timestamp = now.AddSeconds(i),
            EventName = i % 2 == 0 ? "on" : "off",
            MeterValue = i
        }).ToList();

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms, new ParquetOptions { RowGroupSize = rowGroupSize });

        ms.Position = 0;
        for(int i = 0; i < records; i += rowGroupSize) {
            IList<Record> data2 = (await ParquetSerializer.DeserializeAsync<Record>(ms, rowGroupIndex: i / rowGroupSize)).Data;
            Assert.Equivalent(data.Skip(i).Take(rowGroupSize), data2);
        }
    }

    class RequiredColumnsEntry {
        public string? name { get; set; }
        public string? note { get; set; }
    }

    class RequiredColumnsPoco {
        public long id { get; set; }
        public string value { get; set; } = "";
        public RequiredColumnsEntry entry { get; set; } = new();
        public List<string>? tags { get; set; }
        public List<int?>? nums { get; set; }
    }

    /// <summary>
    /// Required columns in a file can be read into class properties the serializer treats as nullable (strings,
    /// classes, lists), without [ParquetRequired]. Written by pyarrow 23.0.1 with every column required:
    ///   id: int64, value: string, entry: struct&lt;name: string (required), note: string (optional)&gt;,
    ///   tags: list&lt;string (required)&gt;, nums: list&lt;int32 (optional)&gt;
    /// Used to fail with "class definition level (1) does not match file's definition level (0)" (issues #434, #535, #613).
    /// </summary>
    [Fact]
    public async Task Required_columns_read_into_nullable_properties() {
        using Stream s = OpenTestFile("special/required_columns_pyarrow.parquet");
        IList<RequiredColumnsPoco> rows = (await ParquetSerializer.DeserializeAsync<RequiredColumnsPoco>(s)).Data;

        Assert.Equal(2, rows.Count);
        Assert.Equal((1L, "a", "n1", (string?)null), (rows[0].id, rows[0].value, rows[0].entry.name, rows[0].entry.note));
        Assert.Equal((2L, "b", "n2", "x"), (rows[1].id, rows[1].value, rows[1].entry.name, rows[1].entry.note));
        Assert.Equal(["t1", "t2"], rows[0].tags);
        Assert.Empty(rows[1].tags!);
        Assert.Equal([1, null], rows[0].nums);
        Assert.Equal([2], rows[1].nums);
    }

    class RequiredStructRoundTripPoco {
        public int Id { get; set; }

        [ParquetRequired]
        public RequiredColumnsEntry Entry { get; set; } = new();
    }

    /// <summary>
    /// A [ParquetRequired] class property is written as a required struct and reads back.
    /// </summary>
    [Fact]
    public async Task Required_struct_round_trip() {
        var data = new List<RequiredStructRoundTripPoco> {
            new() { Id = 1, Entry = new RequiredColumnsEntry { name = "a", note = null } },
            new() { Id = 2, Entry = new RequiredColumnsEntry { name = "b", note = "x" } },
        };
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        ms.Position = 0;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true)) {
            Assert.False(reader.Schema[1].IsNullable);
        }

        ms.Position = 0;
        IList<RequiredStructRoundTripPoco> read = (await ParquetSerializer.DeserializeAsync<RequiredStructRoundTripPoco>(ms)).Data;
        Assert.Equal(new (string?, string?)[] { ("a", null), ("b", "x") }, read.Select(r => (r.Entry.name, r.Entry.note)));
    }

    class OptionalStructPoco {
        public int Id { get; set; }
        public RequiredColumnsEntry? Entry { get; set; }
    }

    class RequiredNullableStructPoco {
        public int Id { get; set; }

        [ParquetRequired]
        public RequiredColumnsEntry? Entry { get; set; }
    }

    /// <summary>
    /// Files written before 6.3.0 have an optional struct for a [ParquetRequired] class property, because the attribute
    /// was ignored; pyarrow and Spark write optional structs by default too. Such files still read into the class,
    /// including null structs, which come back as null.
    /// </summary>
    [Fact]
    public async Task Optional_struct_reads_into_required_struct_property() {
        var data = new List<OptionalStructPoco> {
            new() { Id = 1, Entry = new RequiredColumnsEntry { name = "a", note = null } },
            new() { Id = 2, Entry = null },
        };
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        ms.Position = 0;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true)) {
            Assert.True(reader.Schema[1].IsNullable);
        }

        ms.Position = 0;
        IList<RequiredNullableStructPoco> read = (await ParquetSerializer.DeserializeAsync<RequiredNullableStructPoco>(ms)).Data;
        Assert.Equal("a", read[0].Entry!.name);
        Assert.Null(read[1].Entry);
    }

    class StrictPoco {
        [ParquetRequired]
        public string Value { get; set; } = "";
    }

    /// <summary>
    /// The other way round is still an error: an optional column can hold nulls a required property can't.
    /// </summary>
    [Fact]
    public async Task Optional_column_into_required_property_throws() {
        var schema = new ParquetSchema(new DataField<string>("Value"));   // optional string column
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeUntypedAsync(new List<IDictionary<string, object?>> { new Dictionary<string, object?> { ["Value"] = "v" } }, schema, ms);

        ms.Position = 0;
        InvalidDataException ex = await Assert.ThrowsAsync<InvalidDataException>(() => ParquetSerializer.DeserializeAsync<StrictPoco>(ms));
        Assert.Contains("class definition level (0) does not match file's definition level (1)", ex.Message);
    }

    class WithTimeSpan {
        public int Id { get; set; }
        public TimeSpan Duration { get; set; }
    }

    class WithTimeSpanList {
        public List<TimeSpan?>? Durations { get; set; }
    }

    /// <summary>
    /// Parquet has no duration type, so TimeSpan is not supported and says so. The class serializer used to write it as a
    /// struct of TimeSpan's own properties (Ticks, Days, TotalHours etc.) that could not be read back (issue #533).
    /// </summary>
    [Fact]
    public async Task TimeSpan_is_not_supported() {
        NotSupportedException ex = await Assert.ThrowsAsync<NotSupportedException>(() =>
            ParquetSerializer.SerializeAsync(new[] { new WithTimeSpan { Duration = TimeSpan.FromHours(30) } }, new MemoryStream()));
        Assert.Contains("'Duration' is a TimeSpan, which has no Parquet type", ex.Message);

        await Assert.ThrowsAsync<NotSupportedException>(() =>
            ParquetSerializer.SerializeAsync(new[] { new WithTimeSpanList { Durations = [TimeSpan.Zero] } }, new MemoryStream()));

        ex = Assert.Throws<NotSupportedException>(() => new DataField<TimeSpan>("d"));
        Assert.Contains("'d' is a TimeSpan", ex.Message);
    }

    public record EventRecord {
        public int Id { get; set; }
        public string? Name { get; set; }
        public DateTime? When { get; set; }
    }

    /// <summary>
    /// Records deserialize like classes (issue #648, only plain classes used to be populated). Structs and record
    /// structs are rejected at compile time by the class constraint, instead of coming back empty.
    /// </summary>
    [Fact]
    public async Task Record_round_trip() {
        var data = new List<EventRecord> {
            new() { Id = 1, Name = "a", When = new DateTime(2024, 5, 17, 0, 0, 0, DateTimeKind.Utc) },
            new() { Id = 2, Name = null, When = null },
        };
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        ms.Position = 0;
        Assert.Equal(data, (await ParquetSerializer.DeserializeAsync<EventRecord>(ms)).Data);   // record value equality
    }

    class StringRecord {
        public string? Name { get; set; }
    }

    /// <summary>
    /// Strings are decoded once: rows that share a dictionary value get the same string instance, as in v5, instead
    /// of a copy per row (issue #797, string reads allocated twice as much as v5).
    /// </summary>
    [Fact]
    public async Task Deserialize_dictionary_strings_share_instances() {
        var data = Enumerable.Range(0, 100).Select(i => new StringRecord { Name = (i % 2 == 0) ? "even" : "odd" }).ToList();
        using var ms = new MemoryStream();
        var options = new ParquetOptions();
        options.ColumnEncodingHints[nameof(StringRecord.Name)] = EncodingHint.Dictionary;
        await ParquetSerializer.SerializeAsync(data, ms, options);

        ms.Position = 0;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true)) {
            using ParquetRowGroupReader rg = reader.OpenRowGroupReader(0);
            Assert.Contains(rg.GetMetadata(reader.Schema.DataFields[0])!.MetaData!.Encodings,
                e => e is Meta.Encoding.PLAIN_DICTIONARY or Meta.Encoding.RLE_DICTIONARY);
        }

        ms.Position = 0;
        IList<StringRecord> rows = (await ParquetSerializer.DeserializeAsync<StringRecord>(ms)).Data;
        Assert.Equal(data.Select(d => d.Name), rows.Select(r => r.Name));
        Assert.Same(rows[0].Name, rows[2].Name);
        Assert.Same(rows[1].Name, rows[99].Name);
    }

    /// <summary>
    /// Reading one row group must only allocate room for that row group's rows. The result list used to be sized for
    /// the whole file, which ran out of memory on large files (issue #764).
    /// </summary>
    [Fact]
    public async Task Deserialize_row_group_allocates_only_that_row_group() {
        var data = Enumerable.Range(0, 100).Select(i => new Record { Timestamp = DateTime.UtcNow, EventName = "on", MeterValue = i }).ToList();
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms, new ParquetOptions { RowGroupSize = 20 });

        ms.Position = 0;
        var oneGroup = Assert.IsType<List<Record>>((await ParquetSerializer.DeserializeAsync<Record>(ms, rowGroupIndex: 2)).Data);
        Assert.Equal(20, oneGroup.Count);
        Assert.Equal(20, oneGroup.Capacity);

        // an index past the last row group reads nothing, as before
        ms.Position = 0;
        Assert.Empty((await ParquetSerializer.DeserializeAsync<Record>(ms, rowGroupIndex: 5)).Data);
    }


    /// <summary>
    /// The input is enumerated once, with or without a row group size. Without one it used to be enumerated once per
    /// column, re-running lazy sources such as database queries (issue #552).
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData(2)]
    public async Task Serialize_enumerates_input_once(int? rowGroupSize) {
        int enumerations = 0;
        IEnumerable<Record> Rows() {
            enumerations++;
            for(int i = 0; i < 5; i++)
                yield return new Record { Timestamp = DateTime.UtcNow, EventName = $"e{i}", MeterValue = i };
        }

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(Rows(), ms, new ParquetOptions { RowGroupSize = rowGroupSize });
        Assert.Equal(1, enumerations);

        ms.Position = 0;
        IList<Record> read = (await ParquetSerializer.DeserializeAsync<Record>(ms)).Data;
        Assert.Equal(new[] { "e0", "e1", "e2", "e3", "e4" }, read.Select(r => r.EventName));
    }

    class IdRecord {
        public int Id { get; set; }
    }

    /// <summary>
    /// Without a row group size, rows are written in row groups of <see cref="ParquetOptions.DefaultRowGroupSize"/>,
    /// as documented. Everything used to go into a single row group, holding all rows in memory at once.
    /// </summary>
    [Fact]
    public async Task Serialize_uses_default_row_group_size() {
        int count = ParquetOptions.DefaultRowGroupSize + 1;
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(Enumerable.Range(0, count).Select(i => new IdRecord { Id = i }), ms);

        ms.Position = 0;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms, leaveStreamOpen: true)) {
            Assert.Equal(2, reader.RowGroupCount);
            Assert.Equal(ParquetOptions.DefaultRowGroupSize, reader.OpenRowGroupReader(0).RowCount);
            Assert.Equal(1, reader.OpenRowGroupReader(1).RowCount);
        }

        ms.Position = 0;
        IList<IdRecord> read = (await ParquetSerializer.DeserializeAsync<IdRecord>(ms)).Data;
        Assert.Equal(count, read.Count);
        Assert.Equal(count - 1, read[^1].Id);
    }

    [Fact]
    public async Task Specify_row_group_size_too_small() {
        var data = Enumerable.Range(0, 100).Select(i => new Record {
            Timestamp = DateTime.UtcNow.AddSeconds(i),
            EventName = i % 2 == 0 ? "on" : "off",
            MeterValue = i
        }).ToList();

        using var ms = new MemoryStream();
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => ParquetSerializer.SerializeAsync(data, ms, new ParquetOptions { RowGroupSize = 0 }));
    }

    class StringRequiredAndNot {
        [ParquetRequired]
        public string String { get; set; } = string.Empty;
        public string? Nullable { get; set; }
    }

    [Fact]
    public async Task Deserialize_required_strings() {
        var expected = new StringRequiredAndNot[] {
            new() { String = "a", Nullable = null },
            new() { String = "b", Nullable = "y" },
            new() { String = "c", Nullable = "z" },
        };

        await using Stream stream = OpenTestFile("required-strings.parquet");
        IList<StringRequiredAndNot> actual = (await ParquetSerializer.DeserializeAsync<StringRequiredAndNot>(stream)).Data;

        Assert.Equivalent(expected, actual);
    }

    class AddressBookEntryAlias {

        public string? Name { get; set; }

        [JsonPropertyName("Address")]
        public Address? _address { get; set; }

        [JsonPropertyName("PhoneNumbers")]
        public List<string>? _phoneNumbers { get; set; }
    }

    [Fact]
    public async Task List_Struct_WithAlias_Serde() {

        var data = Enumerable.Range(0, 1_000).Select(i => new AddressBookEntryAlias {
            Name = "Joe",
            _address = new Address() {
                Country = "UK",
                City = "Unknown",
            },
            _phoneNumbers = new List<string>() {
                "123-456-7890",
                "111-222-3333"
            }
        }).ToList();

        await CompareAsync(data);
    }

    enum DefaultEnum {
        One,
        Two
    }

    enum ShortEnum {
        One = 1,
        Two = 2
    }

    class EnumProps {
        public int Id { get; set; }

        public DefaultEnum DE { get; set; }

        public ShortEnum SE { get; set; }

        // Nullable Enum
        public DefaultEnum? NE { get; set; }
    }

    [Fact]
    public async Task Enums_Serde() {
        var data = Enumerable.Range(0, 1_000).Select(i => new EnumProps {
            Id = i,
            DE = i % 2 == 0 ? DefaultEnum.One : DefaultEnum.Two,
            SE = i % 2 == 0 ? ShortEnum.One : ShortEnum.Two,
            NE = i % 2 == 0 ? null : DefaultEnum.One,
        }).ToList();

        await CompareAsync(data);
    }

    interface IInterface {
        int Id { get; set; }
    }

    interface IRootInterface {
        IInterface Child { get; set; }
    }

    class InterfaceImpl : IInterface {
        public int Id { get; set; }
    }

    class RootInterfaceImpl : IRootInterface {
        public IInterface Child { get; set; } = new InterfaceImpl();
    }

    class ConcreteRootInterfaceImpl {
        public InterfaceImpl Child { get; set; } = new InterfaceImpl();
    }

    [Fact]
    public async Task Interface_Serialize() {
        var data = new IInterface[] {
            new InterfaceImpl { Id = 1 },
            new InterfaceImpl { Id = 2 },
        };

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        ms.Position = 0;
        IList<InterfaceImpl> data2 = (await ParquetSerializer.DeserializeAsync<InterfaceImpl>(ms)).Data;

        Assert.Equivalent(data, data2);

    }

    [Fact]
    public async Task InterfaceProperty_Serialize() {
        var data = new IRootInterface[] {
            new RootInterfaceImpl { Child = new InterfaceImpl { Id = 1 } },
            new RootInterfaceImpl { Child = new InterfaceImpl { Id = 2 } },
        };

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        ms.Position = 0;
        IList<ConcreteRootInterfaceImpl> data2 = (await ParquetSerializer.DeserializeAsync<ConcreteRootInterfaceImpl>(ms)).Data;

        Assert.Equivalent(data, data2);
    }

    /*class OneRequiredStringProperty {
        [ParquetRequired]
        public string S { get; set; } = "";
    }

    class OneOptionalStringProperty {
        public string? S { get; set; }
    }

    [Fact]
    public async Task String_RequiredIntoOptional_Serde() {
        OneRequiredStringProperty[] dataRequired = [
            new OneRequiredStringProperty { S = "a" },
            new OneRequiredStringProperty { S = "b" },
        ];

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(dataRequired, ms);

        ms.Position = 0;

        IList<OneOptionalStringProperty> dataOptional = await ParquetSerializer.DeserializeAsync<OneOptionalStringProperty>(ms);

        Assert.Equivalent(dataRequired, dataOptional);
    }*/

    class BeforeRename {
        public string? lowerCase { get; set; }
    }

    class AfterRename {
        public string? LowerCase { get; set; }
    }

    [Fact]
    public async Task RenameProperty_Serde() {
        var data = Enumerable.Range(0, 1_000).Select(i => new BeforeRename {
            lowerCase = i % 2 == 0 ? "on" : "off"
        }).ToList();

        // serialize to memory stream
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);
        ms.Position = 0;

        // deserialize from memory stream, but use the new class
        IList<AfterRename> data2 = (await ParquetSerializer.DeserializeAsync<AfterRename>(ms)).Data;

        // because property names are case sensitive, we should have nulls in the new class
        Assert.True(data2.All(d => d.LowerCase == null));
    }

    [Fact]
    public async Task RenameProperty_CaseInsensitive_Serde() {
        var data = Enumerable.Range(0, 1_000).Select(i => new BeforeRename {
            lowerCase = i % 2 == 0 ? "on" : "off"
        }).ToList();

        // serialize to memory stream
        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);
        ms.Position = 0;

        // deserialize from memory stream, but use the new class
        IList<AfterRename> data2 = (await ParquetSerializer.DeserializeAsync<AfterRename>(ms,
            new ParquetOptions { PropertyNameCaseInsensitive = true })).Data;

        // because property names are case sensitive, we should have nulls in the new class
        Assert.True(data2.All(d => d.LowerCase == "on" || d.LowerCase == "off"));
    }

    record RecordContainingDateAndTimeOnly {
        public DateOnly? NullableDate { get; set; }
        public TimeOnly? NullableTime { get; set; }
        public DateOnly Date { get; set; }
        public TimeOnly Time { get; set; }
    }

    [Fact]
    public async Task DateOnlyTimeOnly_Nullable_Serde() {

        var data = Enumerable.Range(0, 1_000).Select(i => new RecordContainingDateAndTimeOnly {
            NullableDate = i == 0 ? null : DateOnly.MinValue.AddDays(i),
            NullableTime = i == 0 ? null : TimeOnly.MinValue.AddMinutes(i),
            Date = DateOnly.MinValue.AddDays(i + 1),
            Time = TimeOnly.MinValue.AddMinutes(i + 1),
        }).ToList();

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        ms.Position = 0;
        IList<RecordContainingDateAndTimeOnly> data2 = (await ParquetSerializer.DeserializeAsync<RecordContainingDateAndTimeOnly>(ms)).Data;

        Assert.Equivalent(data2, data);
    }

    record RecordContainingTimeOnlyMillis {
        [ParquetTime(Precision = TimeUnitPrecision.Millis)]
        public TimeOnly? NullableTime { get; set; }
        [ParquetTime(Precision = TimeUnitPrecision.Millis)]
        public TimeOnly Time { get; set; }
    }

    [Fact]
    public async Task TimeOnly_Millis_Serde() {

        var data = Enumerable.Range(0, 1_000).Select(i => new RecordContainingTimeOnlyMillis {
            NullableTime = i == 0 ? null : TimeOnly.FromTimeSpan(TimeSpan.FromMilliseconds(i * 86_399)),
            Time = TimeOnly.FromTimeSpan(TimeSpan.FromMilliseconds(i * 86_399 + 1)),
        }).ToList();

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        ms.Position = 0;
        IList<RecordContainingTimeOnlyMillis> data2 = (await ParquetSerializer.DeserializeAsync<RecordContainingTimeOnlyMillis>(ms)).Data;
        Assert.Equivalent(data2, data);

        // stored value must be real milliseconds since midnight, so other readers agree
        ms.Position = 0;
        await using ParquetReader reader = await ParquetReader.CreateAsync(ms);
        using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
        DataField timeField = reader.Schema.DataFields.First(f => f.Name == nameof(RecordContainingTimeOnlyMillis.Time));
        Assert.NotNull(timeField.SchemaElement?.LogicalType?.TIME?.Unit.MILLIS);
        var raw = new int[data.Count];
        await rgr.ReadAsync<int>(timeField, raw.AsMemory());
        Assert.Equal(data.Select(d => (int)(d.Time.Ticks / TimeSpan.TicksPerMillisecond)), raw);
    }

    [Fact]
    public async Task TimeOnly_Micros_Serde() {

        var data = Enumerable.Range(0, 1_000).Select(i => new RecordContainingDateAndTimeOnly {
            NullableTime = i == 0 ? null : TimeOnly.FromTimeSpan(TimeSpan.FromTicks(i * 864_000_001L)),
            Time = TimeOnly.FromTimeSpan(TimeSpan.FromMicroseconds(i * 86_399_999L + 1)),
        }).ToList();

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        // stored value must be real microseconds since midnight (used to be .NET ticks), so other readers agree
        ms.Position = 0;
        await using(ParquetReader reader = await ParquetReader.CreateAsync(ms)) {
            using ParquetRowGroupReader rgr = reader.OpenRowGroupReader(0);
            DataField timeField = reader.Schema.DataFields.First(f => f.Name == nameof(RecordContainingDateAndTimeOnly.Time));
            Assert.NotNull(timeField.SchemaElement?.LogicalType?.TIME?.Unit.MICROS);
            var raw = new long[data.Count];
            await rgr.ReadAsync<long>(timeField, raw.AsMemory());
            Assert.Equal(data.Select(d => d.Time.Ticks / TimeSpan.TicksPerMicrosecond), raw);
        }

        // sub-microsecond ticks are truncated, as micros is the highest precision TIME supports for TimeOnly
        ms.Position = 0;
        IList<RecordContainingDateAndTimeOnly> data2 = (await ParquetSerializer.DeserializeAsync<RecordContainingDateAndTimeOnly>(ms)).Data;
        Assert.Equal(
            data.Select(d => d.NullableTime is { } t ? new TimeOnly(t.Ticks / 10 * 10) : (TimeOnly?)null),
            data2.Select(d => d.NullableTime));
        Assert.Equal(data.Select(d => d.Time), data2.Select(d => d.Time));
    }

    private struct StructWithIntProp {
        public int Id { get; set; }
    }

    private class ClassWithNullableCustomStruct {
        public StructWithIntProp? NullableStruct { get; set; }
    }

    [Fact]
    public async Task Class_With_Nullable_Struct() {

        var data = new List<ClassWithNullableCustomStruct> {
            new ClassWithNullableCustomStruct() {
                NullableStruct = null
            }
        };

        using var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync(data, ms);

        ms.Position = 0;
        IList<ClassWithNullableCustomStruct> data2 = (await ParquetSerializer.DeserializeAsync<ClassWithNullableCustomStruct>(ms)).Data;

        Assert.Equivalent(data2, data);
    }

    class EdgeCaseInt32 {
        public int Id { get; set; }
    }

    class EdgeCaseInt32Optional {
        public int? Id { get; set; }
    }

    class EdgeCaseInt64Optional {
        public long? Id { get; set; }
    }

    /// <summary>
    /// This should throw InvalidCastException as the raw Int64 is being cast to Int32
    /// </summary>
    /// <returns></returns>
    [Fact]
    public async Task EdgeCase_RawInt64_to_Int32() {
        await using Stream testFile = OpenTestFile("special/no-logical-type.parquet");

        await Assert.ThrowsAsync<InvalidCastException>(async () => {
            await ParquetSerializer.DeserializeAsync<EdgeCaseInt32Optional>(testFile);
        });
    }

    [Fact]
    public async Task EdgeCase_Int64() {

        IList<EdgeCaseInt64Optional> r = (await ParquetSerializer.DeserializeAsync<EdgeCaseInt64Optional>(
           OpenTestFile("special/no-logical-type.parquet"))).Data;

        Assert.NotNull(r);
        Assert.Equal(3, r.Count);
        Assert.Equal(1, r[0].Id);
        Assert.Equal(2, r[1].Id);
        Assert.Equal(3, r[2].Id);
    }

    [Fact]
    public async Task ListOfStructs_Dict() {
        using Stream s = OpenTestFile("list_structs.parquet");
        DeserializationResult<Dictionary<string, object>> result = await ParquetSerializer.DeserializeUntypedAsync(s, new ParquetOptions {
            TreatByteArrayAsString = true,
            UseBigDecimal = true
        });
    }

    class TagsRecord {
        public List<string?>? Tags { get; set; }
    }

    /// <summary>
    /// Lists with nullable elements lost empty lists (read as null) and null elements (skipped), as the assembler
    /// checked the element's definition level, which is one deeper than the list's (fork issue #4).
    /// </summary>
    [Fact]
    public async Task List_NullableStrings_EmptyListsAndNullElements_Serde() {
        var data = new List<TagsRecord> {
            new() { Tags = ["a", null, "bc"] },
            new() { Tags = [] },
            new() { Tags = null },
            new() { Tags = ["d"] }
        };

        await CompareAsync(data);
    }

    /// <summary>
    /// Untyped list elements must follow <see cref="ParquetOptions.PreferUntypedString"/> like single values; strings
    /// used to come back as <see cref="ReadOnlyMemory{Char}"/>. Lists with nullable elements also lost empty lists
    /// and null elements (fork issue #4). Written by pyarrow 23.0.1 from
    /// <c>[['a', 'bc'], [], None, ['d']]</c> (required elements) and <c>[['a', None, 'bc'], [], None, ['d']]</c>.
    /// Null lists have no key, as for any null value.
    /// </summary>
    [Theory]
    [InlineData("special/list_required_elements_pyarrow.parquet", new[] { "a", "bc" })]
    [InlineData("special/list_optional_elements_pyarrow.parquet", new[] { "a", null, "bc" })]
    public async Task List_Strings_from_pyarrow_Dict(string fileName, string?[] firstRow) {
        using Stream s = OpenTestFile(fileName);
        DeserializationResult<Dictionary<string, object>> result = await ParquetSerializer.DeserializeUntypedAsync(s);

        Assert.Equal(4, result.Data.Count);
        Assert.Equal(firstRow, Assert.IsType<List<string>>(result.Data[0]["tags"]));
        Assert.Empty(Assert.IsType<List<string>>(result.Data[1]["tags"]));
        Assert.False(result.Data[2].ContainsKey("tags"));
        Assert.Equal(["d"], Assert.IsType<List<string>>(result.Data[3]["tags"]));
    }

    class ClassWithPreinitializedDict {
        public Dictionary<DateTime, double> DateTimeDoubleDict { get; set; } = new();
    }

    public record Record1 {
        public int Id { get; set; }
    }

    [Fact]
    public async Task EmptyFileHandling() {
        // create an empty parquet file (i.e. with no row groups)
        var ms = new MemoryStream();
        await ParquetSerializer.SerializeAsync<Record1>(new List<Record1>(), ms);

        // make sure we can read from it without error, and get an empty list back
        ms.Position = 0;
        IList<Record1> data = (await ParquetSerializer.DeserializeAsync<Record1>(ms)).Data;
        Assert.Empty(data);
    }

    public record EmptyDuckDbFile_Model {
        public int Id { get; set; }
        public string? Name { get; set; }
    }

    [Fact]
    public async Task EmptyDuckDbFile() {
        using Stream src = OpenTestFile("data_0.parquet");
        IList<EmptyDuckDbFile_Model> r = (await ParquetSerializer.DeserializeAsync<EmptyDuckDbFile_Model>(src)).Data;
    }
}