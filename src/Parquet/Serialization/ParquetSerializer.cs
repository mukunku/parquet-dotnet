using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Parquet.Data;
using Parquet.Schema;
using Parquet.Serialization.Dremel;
using Type = System.Type;

namespace Parquet.Serialization;

/// <summary>
/// All the data read from the file.
/// </summary>
/// <typeparam name="T"></typeparam>
/// <param name="Schema"></param>
/// <param name="Data"></param>
/// <param name="CustomMetadata"></param>
public record DeserializationResult<T>(ParquetSchema Schema, IList<T> Data, IReadOnlyDictionary<string, string> CustomMetadata) where T : class, new();

/// <summary>
/// High-level object serialization. Supports everything, including nested types.
/// </summary>
public static class ParquetSerializer {

    // Define a cache of compiled strippers and assemblers.
    // Strong typed serialization uses System.Type map, whereas untyped uses ParquetSchema map.
    private static readonly ConcurrentDictionary<Type, object> _typeToStriper = new();
    private static readonly ConcurrentDictionary<ParquetSchema, object> _schemaToStriper = new();
    private static readonly ConcurrentDictionary<Type, object> _typeToAssembler = new();
    private static readonly ConcurrentDictionary<ParquetSchema, object> _schemaToAssembler = new();
    private static readonly Dictionary<Type, HashSet<Type>> AllowedDeserializerConversions = new() {
        { typeof(DateOnly), new HashSet<Type>{ typeof(DateTime) } },
        { typeof(TimeOnly), new HashSet<Type>{ typeof(TimeSpan) } },
    };

    private class ProgressCallbacks {
        public Action<DataField>? DataFieldReadStarted;
        public Action<DataField, Exception?>? DataFieldReadFinished;
    }

    private static async Task SerializeRowGroupAsync<T>(ParquetWriter writer, Striper<T> striper,
        IEnumerable<T> objectInstances,
        CancellationToken cancellationToken) {

        using ParquetRowGroupWriter rg = writer.CreateRowGroup();

        foreach(FieldStriper<T> fs in striper.FieldStripers) {
            try {
                ShreddedColumn sc = fs.Stripe(fs.Field, objectInstances);
                await sc.CallWriteAsync(fs.Field, rg);
            } catch(Exception ex) {
                throw new ApplicationException($"failed to serialize data column '{fs.Field.Path}'", ex);
            }
        }

        rg.CompleteValidate();
    }

    private static async Task SerializeRowGroupAsync(ParquetWriter writer,
        Striper<IDictionary<string, object?>> striper,
        ParquetSchema schema,
        IReadOnlyCollection<IDictionary<string, object?>> data,
        CancellationToken cancellationToken) {

        using ParquetRowGroupWriter rg = writer.CreateRowGroup();

        foreach(FieldStriper<IDictionary<string, object?>> fs in striper.FieldStripers) {
            try {
                ShreddedColumn sc = fs.Stripe(fs.Field, data);
                await sc.CallWriteAsync(fs.Field, rg);
            } catch(Exception ex) {
                throw new ApplicationException($"failed to serialize data column '{fs.Field.Path}'", ex);
            }
        }

        rg.CompleteValidate();
    }

    #region [ Serialization ]

    /// <summary>
    /// Serialize object instances into Parquet format and write to provided destination stream.
    /// </summary>
    /// <typeparam name="T"></typeparam>
    /// <param name="objectInstances"></param>
    /// <param name="destination"></param>
    /// <param name="options"></param>
    /// <param name="customMetadata">Specify custom key-value metadata to include in the Parquet file.</param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    /// <exception cref="ApplicationException"></exception>
    public static async Task<ParquetSchema> SerializeAsync<T>(IEnumerable<T> objectInstances,
        Stream destination,
        ParquetOptions? options = null,
        IReadOnlyDictionary<string, string>? customMetadata = null,
        CancellationToken cancellationToken = default) {

        object boxedStriper = _typeToStriper.GetOrAdd(typeof(T), _ => new Striper<T>(typeof(T).GetParquetSchema(false)));
        var striper = (Striper<T>)boxedStriper;

        bool append = options != null && options.Append;
        await using(ParquetWriter writer = await ParquetWriter.CreateAsync(striper.Schema, destination,
            options,
            append, cancellationToken)) {
            if(customMetadata != null) writer.CustomMetadata = customMetadata;

            // Chunk by row group size to help manage memory utilization
            foreach(T[] chunk in objectInstances.Chunk(GetRowGroupSize(options))) {
                await SerializeRowGroupAsync<T>(writer, striper, chunk, cancellationToken);
                cancellationToken.ThrowIfCancellationRequested();
            }
        }

        return striper.Schema;
    }

    /// <summary>
    /// Serialize untyped data (collection of dictionaries) into Parquet format and write to provided destination
    /// stream. Schema must be provided, as it can't be inferred from data.
    /// </summary>
    /// <param name="data">List of dictionaries representing the data to serialize.</param>
    /// <param name="schema">
    /// Schema describing the structure of the data. This is required due to untyped nature of the data.
    /// </param>
    /// <param name="destination">Destination stream to write the Parquet data to.</param>
    /// <param name="options">Optional Parquet options for serialization.</param>
    /// <param name="customMetadata">Optional custom key-value metadata to include in the Parquet file.</param>
    /// <param name="cancellationToken">Cancellation token to cancel the operation.</param>
    /// <remarks>
    /// This method is the slowest, use only when necessary.
    /// </remarks>
    public static async Task SerializeUntypedAsync(IReadOnlyCollection<IDictionary<string, object?>> data,
        ParquetSchema schema,
        Stream destination,
        ParquetOptions? options = null,
        IReadOnlyDictionary<string, string>? customMetadata = null,
        CancellationToken cancellationToken = default) {

        object boxedStriper = _schemaToStriper.GetOrAdd(schema, _ => new Striper<IDictionary<string, object?>>(schema));
        var striper = (Striper<IDictionary<string, object?>>)boxedStriper;

        bool append = options != null && options.Append;
        await using(ParquetWriter writer = await ParquetWriter.CreateAsync(schema, destination,
            options,
            append, cancellationToken)) {

            if(customMetadata != null) writer.CustomMetadata = customMetadata;

            // Chunk by row group size to help manage memory utilization
            foreach(IDictionary<string, object?>[] chunk in data.Chunk(GetRowGroupSize(options))) {
                await SerializeRowGroupAsync(writer, striper, schema, chunk, cancellationToken);
                cancellationToken.ThrowIfCancellationRequested();
            }
        }
    }

    /// <summary>
    /// <see cref="ParquetOptions.RowGroupSize"/>, or <see cref="ParquetOptions.DefaultRowGroupSize"/> when not set.
    /// </summary>
    private static int GetRowGroupSize(ParquetOptions? options) {
        int rgs = options?.RowGroupSize ?? ParquetOptions.DefaultRowGroupSize;
        if(rgs < 1)
            throw new InvalidOperationException($"row group size must be a positive number, but passed {rgs}");
        return rgs;
    }

    /// <summary>
    /// Serialize object instances into Parquet format and write to a local file. If file already exists, it will be
    /// overwritten, unless ParquetSerializerOptions.Append is set to true. In this case, data will be appended to
    /// existing file, but only if existing file's schema is compatible with data schema. Otherwise, an exception will
    /// be thrown.
    /// </summary>
    /// <typeparam name="T"></typeparam>
    /// <param name="objectInstances"></param>
    /// <param name="filePath"></param>
    /// <param name="options"></param>
    /// <param name="customMetadata"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public static async Task<ParquetSchema> SerializeAsync<T>(IEnumerable<T> objectInstances, string filePath,
        ParquetOptions? options = null,
        IReadOnlyDictionary<string, string>? customMetadata = null,
        CancellationToken cancellationToken = default) {
        using FileStream fs = (options?.Append ?? false)
            ? System.IO.File.Open(filePath, FileMode.Open, FileAccess.ReadWrite)
            : System.IO.File.Create(filePath);
        return await SerializeAsync(objectInstances, fs, options, customMetadata, cancellationToken);
    }

    #endregion

    #region [ Deserialization ]

    /// <summary>
    /// Deserialize
    /// </summary>
    /// <typeparam name="T">A class or record with a parameterless constructor. Structs are not supported.</typeparam>
    /// <param name="source"></param>
    /// <param name="options"></param>
    /// <param name="rowGroupIndex">When specified, only reads specified row group.</param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    /// <exception cref="InvalidOperationException"></exception>
    public static async Task<DeserializationResult<T>> DeserializeAsync<T>(Stream source,
        ParquetOptions? options = null,
        int? rowGroupIndex = null,
        CancellationToken cancellationToken = default)
        where T : class, new() {

        Assembler<T> asm = GetAssembler<T>();

        await using ParquetReader reader = await ParquetReader.CreateAsync(source, options, cancellationToken: cancellationToken);

        // size the result for the rows that will be read: one row group, or all of them
        long? requestedCapacity = rowGroupIndex.HasValue
            ? reader.Metadata?.RowGroups.ElementAtOrDefault(rowGroupIndex.Value)?.NumRows
            : reader.Metadata?.RowGroups.Sum(x => x.NumRows);
        List<T> result = GetList<T>(requestedCapacity);

        for(int rgi = 0; rgi < reader.RowGroupCount; rgi++) {

            if(rowGroupIndex.HasValue && rgi != rowGroupIndex.Value) {
                continue;
            }

            await DeserializeRowGroupAsync(reader, rgi, asm, result, options, null, cancellationToken);
        }

        return new DeserializationResult<T>(reader.Schema, result, reader.CustomMetadata);
    }

    /// <summary>
    /// Deserialize from local file.
    /// </summary>
    /// <typeparam name="T">A class or record with a parameterless constructor. Structs are not supported.</typeparam>
    /// <param name="filePath">File path</param>
    /// <param name="options">Options</param>
    /// <param name="rowGroupIndex">When specified, only reads specified row group.</param>
    /// <param name="cancellationToken">Optional cancellation token</param>
    /// <returns></returns>
    public static async Task<DeserializationResult<T>> DeserializeAsync<T>(string filePath,
        ParquetOptions? options = null,
        int? rowGroupIndex = null,
        CancellationToken cancellationToken = default)
        where T : class, new() {
        using FileStream fs = System.IO.File.OpenRead(filePath);
        return await DeserializeAsync<T>(fs, options, rowGroupIndex, cancellationToken);
    }

    #endregion

    /// <summary>
    /// Deserialize untyped data (collection of dictionaries) from Parquet format read from provided source stream.
    /// Schema is returned as well, as it can't be inferred from data.
    /// </summary>
    public static async Task<DeserializationResult<Dictionary<string, object>>> DeserializeUntypedAsync(Stream source,
        ParquetOptions? options = null,
        int? rowGroupIndex = null,
        CancellationToken cancellationToken = default) {

        // we can't get assembler in here until schema is known.

        var result = new List<Dictionary<string, object>>();

        await using ParquetReader reader = await ParquetReader.CreateAsync(source, options, cancellationToken: cancellationToken);
        ParquetSchema schema = reader.Schema;
        Assembler<Dictionary<string, object>> asm = GetAssembler(schema);
        for(int rgi = 0; rgi < reader.RowGroupCount; rgi++) {
            if(rowGroupIndex.HasValue && rgi != rowGroupIndex.Value) {
                continue;
            }
            await DeserializeRowGroupAsync(reader, rgi, asm, result, options, null, cancellationToken);
        }

        return new DeserializationResult<Dictionary<string, object>>(schema, result, reader.CustomMetadata);
    }

    internal class LazyDeserializationResult {
        private ParquetSchema? _schema;

        public LazyDeserializationResult(IList<Dictionary<string, object>> data) {
            Data = data;
        }

        public IList<Dictionary<string, object>> Data { get; }

        public Action<ParquetSchema>? SchemaRead { get; set; }

        public Action<DataField>? DataFieldReadStarted { get; set; }

        public Action<DataField, Exception?>? DataFieldReadFinished { get; set; }

        /// <summary>
        /// Max number of row groups to read. By default, reads all row groups.
        /// </summary>
        public int? MaxRowGroups { get; set; }

        public ParquetSchema? Schema {
            get { return _schema; }
            set {
                _schema = value;
                if(value != null) {
                    SchemaRead?.Invoke(value);
                }
            }
        }
    }

    internal static async Task DeserializeUntypedAsync(Stream source,
        LazyDeserializationResult result,
        ParquetOptions? options = null,
        CancellationToken cancellationToken = default) {

        await using ParquetReader reader = await ParquetReader.CreateAsync(source, options, cancellationToken: cancellationToken);
        ParquetSchema schema = reader.Schema;
        result.Schema = reader.Schema;
        Assembler<Dictionary<string, object>> asm = GetAssembler(schema);

        for(int rgi = 0; rgi < reader.RowGroupCount; rgi++) {
            if(result.MaxRowGroups.HasValue && rgi >= result.MaxRowGroups) {
                break;
            }
            cancellationToken.ThrowIfCancellationRequested();

            var p = new ProgressCallbacks {
                DataFieldReadStarted = df => result.DataFieldReadStarted?.Invoke(df),
                DataFieldReadFinished = (df, ex) => result.DataFieldReadFinished?.Invoke(df, ex)
            };

            await DeserializeRowGroupAsync(reader, rgi, asm, result.Data, options, p, cancellationToken);
        }
    }

    private static Assembler<T> GetAssembler<T>() where T : new() {
        object boxedAssembler = _typeToAssembler.GetOrAdd(typeof(T), _ => new Assembler<T>(typeof(T).GetParquetSchema(true)));
        return (Assembler<T>)boxedAssembler;
    }

    private static Assembler<Dictionary<string, object>> GetAssembler(ParquetSchema schema) {
        object boxedAssembler = _schemaToAssembler.GetOrAdd(schema, _ => new Assembler<Dictionary<string, object>>(schema));
        return (Assembler<Dictionary<string, object>>)boxedAssembler;
    }

    private static async Task DeserializeRowGroupAsync<T>(ParquetReader reader, int rgi, Assembler<T> asm,
        ICollection<T> result, ParquetOptions? options,
        ProgressCallbacks? progress,
        CancellationToken cancellationToken, bool resultsAlreadyAllocated = false)
        where T : class, new() {

        using ParquetRowGroupReader rg = reader.OpenRowGroupReader(rgi);

        await DeserializeRowGroupAsync(rg, reader.Schema, asm, result, options, progress, cancellationToken, resultsAlreadyAllocated);
    }

    private static async Task DeserializeRowGroupAsync(ParquetReader reader, int rgi,
        Assembler<Dictionary<string, object>> asm,
        List<Dictionary<string, object>> result,
        ParquetOptions? options,
        ProgressCallbacks? progress,
        CancellationToken cancellationToken) {
        using ParquetRowGroupReader rg = reader.OpenRowGroupReader(rgi);
        await DeserializeRowGroupAsync(rg, reader.Schema, asm, result, options, progress, cancellationToken);
    }

    /// <param name="fileSchema">Schema of the file being read.</param>
    /// <param name="classSchema">Schema of the class being deserialized into.</param>
    /// <param name="assemblerField">Class schema's field to read.</param>
    /// <param name="options">Reading options.</param>
    /// <param name="definitionLevelMap">
    /// Set when the class is more nullable than the file: maps the file's definition levels to the class's, see
    /// <see cref="DefinitionLevelMap"/>.
    /// </param>
    private static DataField? MakeForReading(ParquetSchema fileSchema, ParquetSchema classSchema, DataField assemblerField,
        ParquetOptions? options, out int[]? definitionLevelMap) {
        definitionLevelMap = null;
        DataField? fileField;

        if(options != null && options.PropertyNameCaseInsensitive) {
            // case insensitive search
            string path = assemblerField.Path.ToString();
            fileField = fileSchema.DataFields.FirstOrDefault(f => f.Path.ToString().Equals(path, StringComparison.OrdinalIgnoreCase));
        } else {
            fileField = fileSchema.DataFields.FirstOrDefault(f => f.Path.Equals(assemblerField.Path));
        }

        if(fileField == null)
            return null;

        // validate "absolute must" in schema compatibility
        if(fileField.MaxRepetitionLevel != assemblerField.MaxRepetitionLevel)
            throw new InvalidDataException($"class repetition level ({assemblerField.MaxRepetitionLevel}) does not match file's repetition level ({fileField.MaxRepetitionLevel}) in field '{assemblerField.Path}'. This usually means collection in class definition is incompatible.");

        // a class that is more nullable than the file (e.g. a string property for a required column) can still read it
        if(fileField.MaxDefinitionLevel != assemblerField.MaxDefinitionLevel) {
            definitionLevelMap = DefinitionLevelMap.Create(fileSchema, fileField, classSchema, assemblerField)
                ?? throw new InvalidDataException($"class definition level ({assemblerField.MaxDefinitionLevel}) does not match file's definition level ({fileField.MaxDefinitionLevel}) in field '{assemblerField.Path}'. This usually means nullability in class definiton is incompatible.");
        }

        if(fileField.ClrType != assemblerField.ClrType) {

            // check if this is one of the allowed conversions
            bool isStillAllowed =
                AllowedDeserializerConversions.TryGetValue(assemblerField.ClrType, out HashSet<Type>? allowedConversions) &&
                allowedConversions.Contains(fileField.ClrType);

            if(!isStillAllowed)
                throw new InvalidCastException($"class type ({assemblerField.ClrType}) does not match file's type ({fileField.ClrType}) in field '{assemblerField.Path}'");
        }

        // same CLR type can still carry different time units (e.g. micros and nanos are both long)
        if(assemblerField is TimeDataField classTime && fileField is TimeDataField fileTime &&
           classTime.Precision != fileTime.Precision) {
            throw new InvalidCastException($"class time precision ({classTime.Precision}) does not match file's time precision ({fileTime.Precision}) in field '{assemblerField.Path}'");
        }


        // make final result
        DataField r = (DataField)assemblerField.Clone();
        r.Path = fileField.Path;
        if(definitionLevelMap != null) {
            // read the levels as they are in the file, they are mapped to the class's after reading
            r.SetMaxDefinitionLevel(fileField.MaxDefinitionLevel);
        }

        return r;
    }

    private static async Task DeserializeRowGroupAsync<T>(ParquetRowGroupReader rg,
        ParquetSchema schema,
        Assembler<T> asm,
        ICollection<T> result,
        ParquetOptions? options,
        ProgressCallbacks? progress = null,
        CancellationToken cancellationToken = default,
        bool resultsAlreadyAllocated = false) where T : class, new() {

        // add more empty class instances to the result
        int prevRowCount = result.Count;

        if(!resultsAlreadyAllocated) {
            for(int i = 0; i < rg.RowCount; i++) {
                var ne = new T();
                result.Add(ne);
            }
        }

        foreach(FieldAssembler<T> fasm in asm.FieldAssemblers) {

            cancellationToken.ThrowIfCancellationRequested();

            DataField? readerField = MakeForReading(schema, fasm.Schema, fasm.Field, options, out int[]? definitionLevelMap);

            // skips column deserialization if it doesn't exist in file's schema
            if(readerField == null)
                continue;


            // this needs reflected schema field due to it containing important schema adjustments
            RawColumnData rawColumnDataOfT;
            progress?.DataFieldReadStarted?.Invoke(fasm.Field);

            try {
                rawColumnDataOfT = await rg.ReadRawColumnDataBaseAsync(readerField, cancellationToken);
            } catch(Exception ex) {
                progress?.DataFieldReadFinished?.Invoke(fasm.Field, ex);
                throw new InvalidDataException($"failed to read column '{fasm.Field.Path}'", ex);
            }

            if(definitionLevelMap != null)
                rawColumnDataOfT.MapDefinitionLevels(definitionLevelMap);

            try {
                fasm.Assemble(resultsAlreadyAllocated ? result : result.Skip(prevRowCount), rawColumnDataOfT);
            } catch(Exception ex) {
                progress?.DataFieldReadFinished?.Invoke(fasm.Field, ex);
                throw new InvalidOperationException($"failed to deserialize column '{fasm.Field.Path}'", ex);
            }

            progress?.DataFieldReadFinished?.Invoke(fasm.Field, null);
        }
    }

    private static List<T> GetList<T>(long? requestedCapacity) {
        if(requestedCapacity == null)
            return new List<T>();

        // a list can't hold that many rows anyway, and pre-allocating int.MaxValue slots would fail right away
        if(requestedCapacity >= int.MaxValue)
            return new List<T>();

        return new List<T>((int)requestedCapacity);
    }
}