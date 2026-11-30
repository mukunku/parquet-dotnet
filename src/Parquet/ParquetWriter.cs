using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Parquet.Extensions;
using Parquet.Extensions.Streaming;
using Parquet.File;
using Parquet.Meta;
using Parquet.Schema;

namespace Parquet;

/// <summary>
/// Implements Apache Parquet format writer
/// </summary>
public sealed class ParquetWriter : ParquetActor, IAsyncDisposable {
    private ThriftFooter? _footer;
    private readonly ParquetSchema _schema;
    private readonly ParquetOptions _options;
    private bool _dataWritten;
    private readonly List<ParquetRowGroupWriter> _openedWriters = new List<ParquetRowGroupWriter>();
    private IReadOnlyList<ParquetSortingColumn>? _sortingColumns;
    private List<SortingColumn>? _thriftSortingColumns;

    private ParquetWriter(ParquetSchema schema, Stream output, ParquetOptions? options = null, bool append = false)
       : base(output.CanSeek == true ? output : new MeteredWriteStream(output)) {
        if(output == null)
            throw new ArgumentNullException(nameof(output));

        if(!output.CanWrite)
            throw new ArgumentException("stream is not writeable", nameof(output));
        _schema = schema ?? throw new ArgumentNullException(nameof(schema));
        _options = options ?? new ParquetOptions();
    }

    /// <summary>
    /// Creates an instance of parquet writer on top of a stream.
    /// </summary>
    /// <param name="schema"></param>
    /// <param name="output">Writeable, seekable stream</param>
    /// <param name="options">Additional options</param>
    /// <param name="append"></param>
    /// <param name="cancellationToken"></param>
    /// <exception cref="ArgumentNullException">Output is null.</exception>
    /// <exception cref="ArgumentException">Output stream is not writeable</exception>
    public static async Task<ParquetWriter> CreateAsync(
        ParquetSchema schema, Stream output, ParquetOptions? options = null, bool append = false,
        CancellationToken cancellationToken = default) {
        var writer = new ParquetWriter(schema, output, options, append);
        await writer.PrepareFileAsync(append, cancellationToken);
        return writer;
    }

    /// <summary>
    /// Creates a new row group and a writer for it.
    /// </summary>
    public ParquetRowGroupWriter CreateRowGroup() {
        _dataWritten = true;

        var writer = new ParquetRowGroupWriter(Stream, _footer!, _options, _thriftSortingColumns);

        _openedWriters.Add(writer);

        return writer;
    }

    /// <summary>
    /// Sort order to declare in the metadata of row groups created after this is set, most significant column first.
    /// Set it right after creating the writer to declare it for the whole file. Null (the default) declares none.
    /// </summary>
    /// <remarks>
    /// This only declares the order, Parquet.Net does not sort or check the data. Readers that trust it (e.g.
    /// DataFusion) can return wrong results if the rows are not actually sorted this way.
    /// </remarks>
    /// <exception cref="ArgumentException">A column is not a data field of this writer's schema.</exception>
    public IReadOnlyList<ParquetSortingColumn>? SortingColumns {
        get => _sortingColumns;
        set {
            _thriftSortingColumns = value is { Count: > 0 } ? value.Select(ToThrift).ToList() : null;
            _sortingColumns = value;
        }
    }

    private SortingColumn ToThrift(ParquetSortingColumn column) {
        ArgumentNullException.ThrowIfNull(column);
        ArgumentNullException.ThrowIfNull(column.Field, nameof(column.Field));

        // the spec defines the column index as the position among the leaf columns, which is the order of DataFields
        int index = Array.FindIndex(_schema.DataFields, f => f.Path.Equals(column.Field.Path));
        if(index < 0)
            throw new ArgumentException($"sorting column '{column.Field.Path}' is not a data field of this writer's schema", nameof(SortingColumns));

        return new SortingColumn { ColumnIdx = index, Descending = column.Descending, NullsFirst = column.NullsFirst };
    }

    /// <summary>
    /// Gets custom key-value pairs for metadata
    /// </summary>
    public IReadOnlyDictionary<string, string> CustomMetadata {
        get => _footer!.CustomMetadata;
        set => _footer!.CustomMetadata = value.ToDictionary(p => p.Key, p => p.Value);
    }

    private async Task PrepareFileAsync(bool append, CancellationToken cancellationToken) {
        if(append) {
            if(!Stream.CanSeek)
                throw new IOException("destination stream must be seekable for append operations.");

            if(Stream.Length == 0)
                throw new IOException($"you can only append to existing streams, but current stream is empty.");

            await ValidateFileAsync();

            FileMetaData fileMeta = await ReadMetadataAsync(cancellationToken);
            _footer = new ThriftFooter(fileMeta);

            ValidateSchemasCompatible(_footer, _schema);

            await GoBeforeFooterAsync();
        } else {
            if(_footer == null) {
                // totalRowCount is set to 0 with expectation that it will be updated at the end of writing (see DisposeCore)
                _footer = new ThriftFooter(_schema, 0, _options);

                //file starts with magic
                await WriteMagicAsync();
            } else {
                ValidateSchemasCompatible(_footer, _schema);

                // it's set to 0 with expectation that row count will be updated at the end of writing (see DisposeCore)
                _footer.Add(0);
            }
        }
    }

    private void ValidateSchemasCompatible(ThriftFooter footer, ParquetSchema schema) {
        ParquetSchema existingSchema = footer.CreateModelSchema(_options);

        if(!schema.Equals(existingSchema)) {
            string reason = schema.GetNotEqualsMessage(existingSchema, "appending", "existing");
            throw new ParquetException($"passed schema does not match existing file schema, reason: {reason}");
        }
    }

    private Task WriteMagicAsync() => Stream.WriteAsync(MagicBytes, 0, MagicBytes.Length);

    private void DisposeCore() {
        if(_dataWritten) {
            //update row count (on append add row count to existing metadata)
            _footer!.Add(_openedWriters.Sum(w => w.RowCount ?? 0));
        }
    }

    /// <summary>
    /// Dispose the writer asynchronously
    /// </summary>
    public async ValueTask DisposeAsync() {
        DisposeCore();

        if(_footer == null)
            return;

        // the page index goes between the last row group and the footer, as parquet-mr and Arrow write it
        await _footer.WriteOffsetIndexesAsync(Stream).ConfigureAwait(false);

        long size = await _footer.WriteAsync(Stream).ConfigureAwait(false);
        await Stream.WriteInt32Async((int)size);
        await WriteMagicAsync();
        await Stream.FlushAsync();
    }
}