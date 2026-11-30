using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using CommunityToolkit.HighPerformance.Buffers;
using Microsoft.IO;
using Parquet.Data;
using Parquet.Encodings;
using Parquet.Extensions;
using Parquet.Meta;
using Parquet.Meta.Proto;
using Parquet.Schema;

namespace Parquet.File;

/// <summary>
/// Reader for Parquet data column
/// </summary>
class DataColumnReader {
    private readonly DataField _dataField;
    private readonly Stream _inputStream;
    private readonly ColumnChunk _thriftColumnChunk;
    private readonly SchemaElement? _schemaElement;
    private readonly ThriftFooter _footer;
    private readonly ParquetOptions _options;
    private readonly DataColumnStatistics? _stats;
    private readonly CompressionMethod _compressionMethod;
    private static readonly RecyclableMemoryStreamManager _rmsMgr = new RecyclableMemoryStreamManager();

    internal DataColumnReader(
       DataField dataField,
       Stream inputStream,
       ColumnChunk thriftColumnChunk,
       DataColumnStatistics? stats,
       ThriftFooter footer,
       ParquetOptions? parquetOptions) {
        _dataField = dataField ?? throw new ArgumentNullException(nameof(dataField));
        _inputStream = inputStream ?? throw new ArgumentNullException(nameof(inputStream));
        _thriftColumnChunk = thriftColumnChunk ?? throw new ArgumentNullException(nameof(thriftColumnChunk));
        _stats = stats;
        _compressionMethod = (CompressionMethod)(int)(thriftColumnChunk.MetaData?.Codec ?? CompressionCodec.UNCOMPRESSED);
        _footer = footer ?? throw new ArgumentNullException(nameof(footer));
        _options = parquetOptions ?? throw new ArgumentNullException(nameof(parquetOptions));

        dataField.EnsureAttachedToSchema(nameof(dataField));

        _schemaElement = _footer.GetSchemaElement(_thriftColumnChunk);

        // parquetOptions is guaranteed non-null due to earlier null check.
        _rmsMgr.Settings.MaximumSmallPoolFreeBytes = parquetOptions.MaximumSmallPoolFreeBytes;
        _rmsMgr.Settings.MaximumLargePoolFreeBytes = parquetOptions.MaximumLargePoolFreeBytes;
    }

    /// <summary>
    /// Return data column statistics
    /// </summary>
    /// <returns>Data column statistics or null</returns>
    public DataColumnStatistics? GetColumnStatistics() => _stats;

    public async ValueTask ReadAsync<T>(ReadingColumn<T> rc, CancellationToken cancellationToken) where T : struct {
        // how many values are in column chunk, as there may be multiple data pages
        int totalValuesInChunk = (int)_thriftColumnChunk.MetaData!.NumValues;

        long fileOffset = GetFileOffset();
        long pageOffset = fileOffset;

        while(rc.ValuesRead < totalValuesInChunk) {
            // use absolute positioning on every page read, because in some edge cases page reader may not exhaust or over-read page data
            _inputStream.Seek(pageOffset, SeekOrigin.Begin);
            PageHeader ph = PageHeader.Read(new ThriftCompactProtocolReader(_inputStream));
            pageOffset = _inputStream.Position + ph.CompressedPageSize;

            switch(ph.Type) {
                case PageType.DICTIONARY_PAGE:
                    await ReadDictionaryPageAsync(ph, rc, cancellationToken);
                    break;
                case PageType.DATA_PAGE:
                    await ReadDataPageV1Async(ph, rc, cancellationToken);
                    break;
                case PageType.DATA_PAGE_V2:
                    await ReadDataPageV2Async(ph, rc, totalValuesInChunk, cancellationToken);
                    break;
                default:
                    throw new NotSupportedException($"can't read page type {ph.Type}");
            }
        }
    }

    /// <summary>
    /// A page to decode: where its data starts, after the header, and the header.
    /// </summary>
    private readonly record struct PageRef(long DataOffset, PageHeader Header);

    /// <summary>
    /// The pages that hold a range of rows, the chunk's dictionary page, and the number of rows before the first page.
    /// </summary>
    private sealed record PagesInRange(PageRef? Dictionary, List<PageRef> Pages, long RowsBeforeFirstPage);

    /// <summary>
    /// Reads rows [<paramref name="rowOffset"/>, <paramref name="rowOffset"/> + <paramref name="rowCount"/>) of the
    /// column chunk, decoding only the pages that hold them. The pages are found through the chunk's offset index when
    /// it has one, and otherwise by walking the page headers, see <see cref="FindPagesByHeadersAsync"/>.
    /// </summary>
    public async ValueTask<RawColumnData<T>> ReadRowsAsync<T>(long rowOffset, long rowCount, CancellationToken cancellationToken)
        where T : struct {
        long end = rowOffset + rowCount;
        long totalValuesInChunk = _thriftColumnChunk.MetaData!.NumValues;
        bool repeated = _dataField.MaxRepetitionLevel > 0;

        // 1. find the pages holding the rows, without decoding values
        PagesInRange found = await FindPagesByOffsetIndexAsync(rowOffset, end, cancellationToken)
            ?? await FindPagesByHeadersAsync(rowOffset, end);
        PageRef? dictionaryPage = found.Dictionary;
        List<PageRef> pages = found.Pages;
        long rowsBeforeFirstPage = found.RowsBeforeFirstPage;

        // 2. decode those pages
        int entryCount = pages.Sum(p => GetValueCount(p.Header));
        MemoryOwner<T> values = MemoryOwner<T>.Allocate(entryCount);
        MemoryOwner<int>? dls = _dataField.MaxDefinitionLevel > 0 ? MemoryOwner<int>.Allocate(entryCount) : null;
        MemoryOwner<int>? rls = repeated ? MemoryOwner<int>.Allocate(entryCount) : null;
        try {
            using(var rc = new ReadingColumn<T>(_dataField, values.Memory, dls?.Memory, rls?.Memory)) {
                if(dictionaryPage != null && pages.Count > 0) {
                    _inputStream.Seek(dictionaryPage.Value.DataOffset, SeekOrigin.Begin);
                    await ReadDictionaryPageAsync(dictionaryPage.Value.Header, rc, cancellationToken);
                }
                foreach((long offset, PageHeader ph) in pages) {
                    _inputStream.Seek(offset, SeekOrigin.Begin);
                    if(ph.Type == PageType.DATA_PAGE)
                        await ReadDataPageV1Async(ph, rc, cancellationToken);
                    else
                        await ReadDataPageV2Async(ph, rc, totalValuesInChunk, cancellationToken);
                }
            }

            // 3. cut the entries before and after the rows: a row starts at every repetition level of 0
            long row = rowsBeforeFirstPage - 1;
            int start = entryCount, stop = entryCount;
            for(int i = 0; i < entryCount; i++) {
                if(rls == null || rls.Span[i] == 0)
                    row++;
                if(row >= end) {
                    stop = i;
                    break;
                }
                if(row >= rowOffset && start == entryCount)
                    start = i;
            }
            start = Math.Min(start, stop);

            // values only exist for defined entries
            int valueStart = start, valueCount = stop - start;
            if(dls != null) {
                valueStart = CountDefined(dls.Span.Slice(0, start));
                valueCount = CountDefined(dls.Span.Slice(start, stop - start));
            }

            return new RawColumnData<T>(values.Slice(valueStart, valueCount),
                dls?.Slice(start, stop - start), rls?.Slice(start, stop - start), _dataField.MaxDefinitionLevel);
        } catch {
            values.Dispose();
            dls?.Dispose();
            rls?.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Finds the pages holding rows [<paramref name="rowOffset"/>, <paramref name="end"/>) by walking the page headers
    /// from the start of the chunk. Pages are skipped by the value count in their header, except V1 pages of repeated
    /// columns, whose rows are counted from their repetition levels.
    /// </summary>
    private async ValueTask<PagesInRange> FindPagesByHeadersAsync(long rowOffset, long end) {
        long totalValuesInChunk = _thriftColumnChunk.MetaData!.NumValues;
        bool repeated = _dataField.MaxRepetitionLevel > 0;

        PageRef? dictionaryPage = null;
        var pages = new List<PageRef>();
        long rowsBeforeFirstPage = 0;
        long rowsStarted = 0;   // rows that started in the pages so far
        long valuesSeen = 0;
        long pageOffset = GetFileOffset();
        // a V1 page of a repeated column can start in the middle of the previous page's last row, so when the rows
        // run up to the end of a page, the next page may still hold the rest of the last one
        while(valuesSeen < totalValuesInChunk && (rowsStarted < end || (repeated && rowsStarted == end))) {
            _inputStream.Seek(pageOffset, SeekOrigin.Begin);
            PageHeader ph = PageHeader.Read(new ThriftCompactProtocolReader(_inputStream));
            long dataOffset = _inputStream.Position;
            pageOffset = dataOffset + ph.CompressedPageSize;

            if(ph.Type == PageType.DICTIONARY_PAGE) {
                dictionaryPage = new PageRef(dataOffset, ph);
                continue;
            }

            (int pageValues, int rows, bool continuesRow) = await CountRowsAsync(ph);
            long firstRow = continuesRow ? rowsStarted - 1 : rowsStarted;
            long lastRow = rowsStarted + rows - 1;
            if(firstRow < end && lastRow >= rowOffset) {
                if(pages.Count == 0)
                    rowsBeforeFirstPage = rowsStarted;
                pages.Add(new PageRef(dataOffset, ph));
            }
            rowsStarted += rows;
            valuesSeen += pageValues;
        }

        return new PagesInRange(dictionaryPage, pages, rowsBeforeFirstPage);
    }

    /// <summary>
    /// Finds the pages holding rows [<paramref name="rowOffset"/>, <paramref name="end"/>) through the chunk's offset
    /// index, which has the location and first row of every data page, so only the headers of those pages are read.
    /// Returns null when the chunk has no usable offset index, to fall back to the page headers.
    /// </summary>
    private async ValueTask<PagesInRange?> FindPagesByOffsetIndexAsync(long rowOffset, long end,
        CancellationToken cancellationToken) {
        OffsetIndex? index = await ReadOffsetIndexAsync(cancellationToken);
        if(index == null)
            return null;
        List<PageLocation> locations = index.PageLocations;

        PageRef? dictionaryPage = null;
        long chunkStart = GetFileOffset();
        if(chunkStart < locations[0].Offset) {
            // the only page before the first data page can be the dictionary
            _inputStream.Seek(chunkStart, SeekOrigin.Begin);
            PageHeader ph = PageHeader.Read(new ThriftCompactProtocolReader(_inputStream));
            if(ph.Type == PageType.DICTIONARY_PAGE)
                dictionaryPage = new PageRef(_inputStream.Position, ph);
        }

        var pages = new List<PageRef>();
        long rowsBeforeFirstPage = 0;
        for(int i = 0; i < locations.Count; i++) {
            long firstRow = locations[i].FirstRowIndex;
            long nextFirstRow = i + 1 < locations.Count ? locations[i + 1].FirstRowIndex : long.MaxValue;
            if(firstRow >= end)
                break;
            if(nextFirstRow <= rowOffset)
                continue;

            _inputStream.Seek(locations[i].Offset, SeekOrigin.Begin);
            PageHeader ph = PageHeader.Read(new ThriftCompactProtocolReader(_inputStream));
            if(ph.Type != PageType.DATA_PAGE && ph.Type != PageType.DATA_PAGE_V2)
                return null;    // the index doesn't point at data pages, so don't trust it
            if(pages.Count == 0)
                rowsBeforeFirstPage = firstRow;
            pages.Add(new PageRef(_inputStream.Position, ph));
        }

        return new PagesInRange(dictionaryPage, pages, rowsBeforeFirstPage);
    }

    /// <summary>
    /// Reads the chunk's offset index, or returns null when it has none or it is unusable: empty, unreadable, outside
    /// the chunk, or not in increasing order of offset and first row, starting at row 0.
    /// </summary>
    private async ValueTask<OffsetIndex?> ReadOffsetIndexAsync(CancellationToken cancellationToken) {
        if(_thriftColumnChunk.OffsetIndexOffset is not long indexOffset
            || _thriftColumnChunk.OffsetIndexLength is not int indexLength
            || indexOffset < 0 || indexLength <= 0 || indexOffset + indexLength > _inputStream.Length)
            return null;

        byte[] bytes = new byte[indexLength];
        _inputStream.Seek(indexOffset, SeekOrigin.Begin);
        await _inputStream.ReadExactlyAsync(bytes, cancellationToken);
        OffsetIndex index;
        try {
            using var ms = new MemoryStream(bytes, writable: false);
            index = OffsetIndex.Read(new ThriftCompactProtocolReader(ms));
        } catch(Exception ex) when(ex is not OperationCanceledException) {
            // the index is optional, and the page headers can still be walked
            return null;
        }

        List<PageLocation> locations = index.PageLocations;
        if(locations.Count == 0 || locations[0].FirstRowIndex != 0)
            return null;
        long chunkStart = GetFileOffset();
        long chunkEnd = chunkStart + _thriftColumnChunk.MetaData!.TotalCompressedSize;
        for(int i = 0; i < locations.Count; i++) {
            PageLocation location = locations[i];
            if(location.Offset < chunkStart || location.CompressedPageSize <= 0
                || location.Offset + location.CompressedPageSize > chunkEnd)
                return null;
            if(i > 0 && (location.Offset <= locations[i - 1].Offset
                || location.FirstRowIndex <= locations[i - 1].FirstRowIndex))
                return null;
        }
        return index;
    }

    private static int GetValueCount(PageHeader ph) =>
        ph.DataPageHeader?.NumValues ?? ph.DataPageHeaderV2?.NumValues
        ?? throw new ParquetException("data page is missing its header, file is corrupt");

    private int CountDefined(Span<int> definitionLevels) {
        int count = 0;
        foreach(int dl in definitionLevels) {
            if(dl == _dataField.MaxDefinitionLevel)
                count++;
        }
        return count;
    }

    /// <summary>
    /// Counts the values and rows in a data page, and whether it starts in the middle of a row. Only V1 pages of repeated
    /// columns are read for this, to count the rows in their repetition levels, which are compressed with the values.
    /// </summary>
    private async ValueTask<(int Values, int Rows, bool ContinuesRow)> CountRowsAsync(PageHeader ph) {
        if(ph.Type != PageType.DATA_PAGE && ph.Type != PageType.DATA_PAGE_V2)
            throw new NotSupportedException($"can't read page type {ph.Type}");

        int values = GetValueCount(ph);
        if(_dataField.MaxRepetitionLevel == 0)
            return (values, values, false);

        // V2 pages start at a row boundary and know their row count
        if(ph.DataPageHeaderV2 != null)
            return (values, ph.DataPageHeaderV2.NumRows, false);

        using IMemoryOwner<byte> bytes = await ReadPageDataAsync(ph);
        using var levels = MemoryOwner<int>.Allocate(values);
        int read = ReadLevels(bytes.Memory.Span, _dataField.MaxRepetitionLevel, levels.Span, values, null, out _);
        int rows = 0;
        foreach(int rl in levels.Span.Slice(0, read)) {
            if(rl == 0)
                rows++;
        }
        return (values, rows, read > 0 && levels.Span[0] != 0);
    }

    private async ValueTask<IMemoryOwner<byte>> ReadPageDataAsync(PageHeader ph) {
        Stream src = _inputStream.Sub(_inputStream.Position, ph.CompressedPageSize);
        return await Compressor.Instance.Decompress(_compressionMethod, src, ph.UncompressedPageSize);
    }

    private async ValueTask ReadDictionaryPageAsync<T>(PageHeader ph, ReadingColumn<T> rc, CancellationToken cancellationToken) where T : struct {

        if(rc.HasDictionary)
            throw new InvalidOperationException("dictionary already read");

        //Dictionary page format: the entries in the dictionary - in dictionary order - using the plain encoding.
        using IMemoryOwner<byte> bytes = await ReadPageDataAsync(ph);

        // Dictionary should not contain null values
        Span<T> dictionary = rc.AllocateDictionary(ph.DictionaryPageHeader!.NumValues);

        ParquetPlainEncoder.Decode(dictionary, ph.DictionaryPageHeader.NumValues,
               _schemaElement!, bytes.Memory.Span, out int dictionaryOffset, _options);
    }

    private long GetFileOffset() =>
        // get the minimum offset, we'll just read pages in sequence as DictionaryPageOffset/Data_page_offset are not reliable
        new[]
            {
                _thriftColumnChunk.MetaData?.DictionaryPageOffset ?? 0,
                _thriftColumnChunk.MetaData!.DataPageOffset,
                _thriftColumnChunk.MetaData?.IndexPageOffset ?? 0
            }
            .Where(e => e != 0)
            .Min();

    private async ValueTask ReadDataPageV1Async<T>(PageHeader ph, ReadingColumn<T> rc, CancellationToken cancellationToken) where T : struct {
        using IMemoryOwner<byte> bytes = await ReadPageDataAsync(ph);

        if(ph.DataPageHeader == null) {
            throw new ParquetException($"column '{_dataField.Path}' is missing data page header, file is corrupt");
        }

        int dataUsed = 0;
        int allValueCount = (int)_thriftColumnChunk.MetaData!.NumValues;
        int pageValueCount = ph.DataPageHeader.NumValues;

        if(_dataField.MaxRepetitionLevel > 0) {
            int levelsRead = ReadLevels(
                bytes.Memory.Span, _dataField.MaxRepetitionLevel,
                rc.RepetitionLevelsToReadInto,
                pageValueCount, null, out int usedLength);
            rc.MarkRepetitionLevels(levelsRead);
            dataUsed += usedLength;
        }

        int defNulls = 0;
        if(_dataField.MaxDefinitionLevel > 0) {
            int levelsRead = ReadLevels(
                bytes.Memory.Span.Slice(dataUsed), _dataField.MaxDefinitionLevel,
                rc.DefinitionLevelsToReadInto,
                pageValueCount, null, out int usedLength);
            dataUsed += usedLength;
            defNulls = rc.MarkDefinitionLevels(levelsRead, _dataField.MaxDefinitionLevel);
        }

        // try to be clever to detect how many elements to read
        int dataElementCount = pageValueCount - defNulls;

        ReadColumn(
            bytes.Memory.Span.Slice(dataUsed),
            ph.DataPageHeader.Encoding,
            allValueCount, dataElementCount,
            rc);
    }

    private async ValueTask ReadDataPageV2Async<T>(PageHeader ph, ReadingColumn<T> rc, long maxValues, CancellationToken cancellationToken) where T : struct {
        if(ph.DataPageHeaderV2 == null) {
            throw new ParquetException($"column '{_dataField.Path}' is missing data page header, file is corrupt");
        }

        using var pageMemory = MemoryOwner<byte>.Allocate(ph.CompressedPageSize);
        await using(Stream src = _inputStream.Sub(_inputStream.Position, ph.CompressedPageSize)) {
            await src.CopyToAsync(pageMemory.Memory, cancellationToken);
        }
        // V2 levels are stored uncompressed in front of the values and their sizes are always given in the header.
        // Skip them by those sizes, not by what the schema implies: some writers emit levels for required columns.
        int rlLength = ph.DataPageHeaderV2.RepetitionLevelsByteLength;
        int dlLength = ph.DataPageHeaderV2.DefinitionLevelsByteLength;
        int dataUsed = rlLength + dlLength;

        if(_dataField.MaxRepetitionLevel > 0) {
            int levelsRead = ReadLevels(pageMemory.Span,
                _dataField.MaxRepetitionLevel, rc.RepetitionLevelsToReadInto,
                ph.DataPageHeaderV2.NumValues, rlLength, out _);
            rc.MarkRepetitionLevels(levelsRead);
        }

        if(_dataField.MaxDefinitionLevel > 0) {
            int levelsRead = ReadLevels(
                pageMemory.Memory.Span.Slice(rlLength), _dataField.MaxDefinitionLevel,
                rc.DefinitionLevelsToReadInto,
                ph.DataPageHeaderV2.NumValues, dlLength, out _);
            rc.MarkDefinitionLevels(levelsRead, _dataField.MaxDefinitionLevel);
        }

        int maxReadCount = ph.DataPageHeaderV2.NumValues - ph.DataPageHeaderV2.NumNulls;

        if(ph.DataPageHeaderV2.IsCompressed == false || _thriftColumnChunk.MetaData!.Codec == CompressionCodec.UNCOMPRESSED) {
            ReadColumn(pageMemory.Span.Slice(dataUsed), ph.DataPageHeaderV2.Encoding, maxValues, maxReadCount, rc);
            return;
        }

        // only the values are compressed, and both page sizes include the uncompressed levels in front of them
        int decompressedSize = ph.UncompressedPageSize - dataUsed;
        if(decompressedSize < 0)
            throw new ParquetException($"column '{_dataField.Path}' has a V2 data page whose levels ({dataUsed} bytes) are larger than the page ({ph.UncompressedPageSize} bytes), file is corrupt");

        // decompress into rented memory
        using IMemoryOwner<byte> decompressedDataMemory = await Compressor.Instance.Decompress(
            _compressionMethod,
            pageMemory.Memory.Sub(dataUsed, pageMemory.Length - dataUsed),
            decompressedSize);

        ReadColumn(decompressedDataMemory.Memory.Span,
            ph.DataPageHeaderV2.Encoding,
            maxValues, maxReadCount,
            rc);
    }

    private int ReadLevels(Span<byte> s, int maxLevel,
        Span<int> dest,
        int pageSize,
        int? length, out int usedLength) {

        int bitWidth = maxLevel.GetBitWidth();

        return RleBitpackedHybridEncoder.Decode(s, bitWidth, length, out usedLength, dest, pageSize);
    }

    private void ReadColumn<T>(Span<byte> src,
        Encoding encoding, long totalValuesInChunk, int totalValuesInPage,
        ReadingColumn<T> rc)
        where T : struct {
        //dictionary encoding uses RLE to encode data

        switch(encoding) {
            case Encoding.PLAIN: { // 0
                    ParquetPlainEncoder.Decode(rc.ValuesToReadInto,
                        totalValuesInPage,
                        _schemaElement!, src, out int read, _options);
                    rc.MarkValuesRead(read);
                }
                break;

            case Encoding.PLAIN_DICTIONARY: // 2  // values are still encoded in RLE
            case Encoding.RLE_DICTIONARY: { // 8
                    Span<int> span = rc.AllocateOrGetDictionaryIndexes(totalValuesInPage);
                    int indexCount = ReadRleDictionary(src, totalValuesInPage, span);
                    rc.MarkDictionaryIndexesRead(indexCount);
                    rc.Checkpoint();
                }
                break;

            case Encoding.RLE: { // 3
                    if(_dataField.ClrType == typeof(bool)) {
                        // for boolean values, we need to read into temporary int buffer and convert to booleans.
                        Span<bool> dest = rc.ValuesToReadInto.AsSpan<T, bool>();

                        // Booleans are RLE encoded with bit width 1, and in data pages (V1 and V2) the encoded data
                        // is prefixed with its 4 byte length, so let the decoder read it (spanLength: null).
                        int[] tmp = new int[dest.Length];
                        int read = RleBitpackedHybridEncoder.Decode(src,
                            bitWidth: 1,
                            spanLength: null, out int usedLength, tmp.AsSpan(), totalValuesInPage);

                        // copy back to bool array
                        for(int i = 0; i < read; i++) {
                            dest[i] = tmp[i] == 1;
                        }

                        rc.MarkValuesRead(read);
                    } else {
                        Span<int> dest = rc.ValuesToReadInto.AsSpan<T, int>();
                        int read = RleBitpackedHybridEncoder.Decode(src,
                            _schemaElement!.TypeLength ?? 0,
                            src.Length, out int usedLength, dest, totalValuesInPage);
                        rc.MarkValuesRead(read);
                    }
                }
                break;

            case Encoding.DELTA_BINARY_PACKED: {// 5
                    int read = DeltaBinaryPackedEncoder.IsSupported(typeof(T))
                        ? DeltaBinaryPackedEncoder.Decode(src, rc.ValuesToReadInto, totalValuesInPage, out _)
                        : DecodeDeltaBinaryPackedViaPlain(src, rc.ValuesToReadInto, totalValuesInPage);
                    rc.MarkValuesRead(read);
                }
                break;

            case Encoding.DELTA_LENGTH_BYTE_ARRAY: {  // 6
                    int read = DeltaLengthByteArrayEncoder.Decode(src, rc.ValuesToReadInto, totalValuesInPage);
                    rc.MarkValuesRead(read);
                }
                break;

            case Encoding.DELTA_BYTE_ARRAY: {         // 7
                    int read = DeltaByteArrayEncoder.Decode(src, rc.ValuesToReadInto, totalValuesInPage);
                    rc.MarkValuesRead(read);
                }
                break;

            case Encoding.BYTE_STREAM_SPLIT: {       // 9
                    if(ByteStreamSplitEncoder.CanDecodeDirectly<T>()) {
                        ByteStreamSplitEncoder.Decode(src, rc.ValuesToReadInto.Slice(0, totalValuesInPage));
                        rc.MarkValuesRead(totalValuesInPage);
                    } else {
                        // types converted from the physical value (dates, timestamps, decimals, fixed length byte
                        // arrays): un-split into plain bytes and let the plain decoder do the conversion
                        int width = _schemaElement!.Type switch {
                            Meta.Type.INT32 or Meta.Type.FLOAT => 4,
                            Meta.Type.INT64 or Meta.Type.DOUBLE => 8,
                            Meta.Type.FIXED_LEN_BYTE_ARRAY => _schemaElement.TypeLength
                                ?? throw new ParquetException($"column '{_dataField.Path}' is missing type length"),
                            _ => throw new ParquetException(
                                $"encoding {encoding} is not valid for physical type {_schemaElement.Type} in column '{_dataField.Path}'")
                        };
                        int plainLength = totalValuesInPage * width;
                        byte[] plain = ArrayPool<byte>.Shared.Rent(plainLength);
                        try {
                            ByteStreamSplitEncoder.DecodeToPlain(src, plain.AsSpan(0, plainLength), width, totalValuesInPage);
                            ParquetPlainEncoder.Decode(rc.ValuesToReadInto, totalValuesInPage,
                                _schemaElement, plain.AsSpan(0, plainLength), out int read, _options);
                            rc.MarkValuesRead(read);
                        } finally {
                            ArrayPool<byte>.Shared.Return(plain);
                        }
                    }
                }
                break;
            case Encoding.ALP: {                     // 10
                    int read = AlpEncoder.Decode(src, rc.ValuesToReadInto);
                    rc.MarkValuesRead(read);
                }
                break;
            case Encoding.BIT_PACKED:                // 4 (deprecated)
            default:
                throw new ParquetException($"encoding {encoding} is not supported.");
        }
    }

    /// <summary>
    /// Handles DELTA_BINARY_PACKED columns whose CLR type is a logical type over INT32/INT64
    /// (DateTime, DateOnly, TimeOnly, TimeSpan, decimal, etc.). Values are delta-decoded into their
    /// physical representation, then reinterpreted as PLAIN bytes so the plain decoder applies the
    /// exact same logical-type conversion it uses for PLAIN-encoded pages.
    /// </summary>
    private int DecodeDeltaBinaryPackedViaPlain<T>(Span<byte> src, Span<T> dest, int totalValuesInPage)
        where T : struct {
        switch(_schemaElement!.Type) {
            case Meta.Type.INT32: {
                    int[] buf = ArrayPool<int>.Shared.Rent(totalValuesInPage);
                    try {
                        int n = DeltaBinaryPackedEncoder.Decode(src, buf.AsSpan(), totalValuesInPage, out _);
                        ParquetPlainEncoder.Decode(dest, n, _schemaElement,
                            MemoryMarshal.AsBytes(buf.AsSpan(0, n)), out int read, _options);
                        return read;
                    } finally {
                        ArrayPool<int>.Shared.Return(buf);
                    }
                }
            case Meta.Type.INT64: {
                    long[] buf = ArrayPool<long>.Shared.Rent(totalValuesInPage);
                    try {
                        int n = DeltaBinaryPackedEncoder.Decode(src, buf.AsSpan(), totalValuesInPage, out _);
                        ParquetPlainEncoder.Decode(dest, n, _schemaElement,
                            MemoryMarshal.AsBytes(buf.AsSpan(0, n)), out int read, _options);
                        return read;
                    } finally {
                        ArrayPool<long>.Shared.Return(buf);
                    }
                }
            default:
                throw new ParquetException(
                    $"{Encoding.DELTA_BINARY_PACKED} is only valid for {Meta.Type.INT32} and {Meta.Type.INT64}, but column '{_dataField.Path}' has physical type {_schemaElement.Type}");
        }
    }

    private static int ReadRleDictionary(Span<byte> s, int maxReadCount, Span<int> dest) {
        int offset = 0;
        int destOffset = 0;
        int start = destOffset;
        int bitWidth = s[offset++];

        int length = s.Length - 1;

        //when bit width is zero reader must stop and just repeat zero maxValue number of times
        if(bitWidth == 0 || length == 0) {
            for(int i = 0; i < maxReadCount; i++) {
                dest[destOffset++] = 0;
            }
        } else {
            if(length != 0) {
                destOffset += RleBitpackedHybridEncoder.Decode(s.Slice(1), bitWidth, length, out int usedLength, dest, maxReadCount);
            }
        }

        return destOffset - start;
    }
}
