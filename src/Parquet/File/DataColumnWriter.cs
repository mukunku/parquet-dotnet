using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.IO;
using Parquet.Data;
using Parquet.Encodings;
using Parquet.Extensions;
using Parquet.Meta;
using Parquet.Schema;

namespace Parquet.File;

class DataColumnWriter {
    private readonly Stream _stream;
    private readonly ThriftFooter _footer;
    private readonly SchemaElement _schemaElement;
    private readonly Dictionary<string, string>? _keyValueMetadata;
    private readonly ParquetOptions _options;
    private static readonly RecyclableMemoryStreamManager _rmsMgr = new RecyclableMemoryStreamManager();

    public DataColumnWriter(
       Stream stream,
       ThriftFooter footer,
       SchemaElement schemaElement,
       ParquetOptions options,
       Dictionary<string, string>? keyValueMetadata) {
        _stream = stream;
        _footer = footer;
        _schemaElement = schemaElement;
        _keyValueMetadata = keyValueMetadata;
        _options = options;
        _rmsMgr.Settings.MaximumSmallPoolFreeBytes = options.MaximumSmallPoolFreeBytes;
        _rmsMgr.Settings.MaximumLargePoolFreeBytes = options.MaximumLargePoolFreeBytes;
    }

    public async Task<ColumnChunk> WriteAsync<T>(
        FieldPath fullPath,
        WritingColumn<T> wc,
        CancellationToken cancellationToken) where T : struct {
        // Num_values in the chunk does include null values - I have validated this by dumping spark-generated file.
        ColumnChunk chunk = _footer.CreateColumnChunk(
            _options.CompressionMethod, _stream, _schemaElement.Type!.Value, fullPath, wc.NumValues,
            _keyValueMetadata);
        if(chunk.MetaData == null)
            throw new InvalidDataException($"{nameof(chunk.MetaData)} can not be null");

        ColumnMetrics metrics = await WriteAsync(
            chunk, wc, _schemaElement,
            cancellationToken);
        chunk.MetaData.Encodings = metrics.GetUsedEncodings();

        // readers that jump to pages through the offset index find the dictionary by its own offset
        chunk.MetaData.DictionaryPageOffset = metrics.DictionaryPageOffset;
        chunk.MetaData.DataPageOffset = metrics.OffsetIndex.PageLocations[0].Offset;
        _footer.AddOffsetIndex(chunk, metrics.OffsetIndex);

        //generate stats for column chunk
        chunk.MetaData.Statistics = wc.Statistics.ToThriftStatistics(_schemaElement);

        //the following counters must include both data size and header size
        chunk.MetaData.TotalCompressedSize = metrics.CompressedSize;
        chunk.MetaData.TotalUncompressedSize = metrics.UncompressedSize;

        return chunk;
    }

    class ColumnMetrics {
        // long: a column chunk can be bigger than 2 GB once it's split into pages
        public long CompressedSize;
        public long UncompressedSize;
        public readonly List<PageHeader> Pages = new();
        public long? DictionaryPageOffset;
        public readonly OffsetIndex OffsetIndex = new();

        public List<Encoding> GetUsedEncodings() {
            var r = new HashSet<Encoding>();
            foreach(PageHeader page in Pages) {
                if(page.DictionaryPageHeader != null) {
                    r.Add(page.DictionaryPageHeader.Encoding);
                }
                if(page.DataPageHeader != null) {
                    r.Add(page.DataPageHeader.Encoding);
                    r.Add(page.DataPageHeader.DefinitionLevelEncoding);
                    r.Add(page.DataPageHeader.RepetitionLevelEncoding);
                }
                if(page.DataPageHeaderV2 != null) {
                    r.Add(page.DataPageHeaderV2.Encoding);
                }
            }
            return r.ToList();
        }
    }

    /// <summary>
    /// Writes the page and returns where it starts in the file and its size including the header.
    /// </summary>
    private async Task<(long Offset, int Size)> CompressAndWriteAsync(
        PageHeader ph, MemoryStream uncompressedData,
        ColumnMetrics cs,
        CancellationToken cancellationToken) {

        long offset = _stream.Position;
        int uncompressedLength = (int)uncompressedData.Length;
        using IMemoryOwner<byte> pageData = await Compressor.Instance.CompressAsync(
            _options.CompressionMethod, _options.CompressionLevel, uncompressedData);
        int compressedLength = pageData.Memory.Length;

        ph.UncompressedPageSize = uncompressedLength;
        ph.CompressedPageSize = compressedLength;

        //write the header in
        using(MemoryStream headerMs = _rmsMgr.GetStream()) {
            ph.Write(new Meta.Proto.ThriftCompactProtocolWriter(headerMs));
            int headerSize = (int)headerMs.Length;
            headerMs.Position = 0;
            _stream.Flush();

            // write header
            await headerMs.CopyToAsync(_stream);

            cs.CompressedSize += headerSize;
            cs.UncompressedSize += headerSize;
        }

        // write data
        await pageData.Memory.CopyToAsync(_stream);

        cs.CompressedSize += ph.CompressedPageSize;
        cs.UncompressedSize += ph.UncompressedPageSize;

        return (offset, checked((int)(_stream.Position - offset)));
    }

    private async Task<ColumnMetrics> WriteAsync<T>(ColumnChunk chunk,
        WritingColumn<T> wc,
        SchemaElement tse,
        CancellationToken cancellationToken) where T : struct {

        wc.Field.EnsureAttachedToSchema(nameof(wc.Field));
        wc.Pack(_options);

        var r = new ColumnMetrics();

        /*
         * Page header must preceeed actual data (compressed or not) however it contains both
         * the uncompressed and compressed data size which we don't know! This somehow limits
         * the write efficiency.
         */

        // dictionary page
        if(wc.HasDictionary) {
            PageHeader ph = _footer.CreateDictionaryPage(wc.Dictionary.Length, out _);
            r.Pages.Add(ph);
            using MemoryStream ms = _rmsMgr.GetStream();
            ParquetPlainEncoder.Encode(wc.Dictionary, ms, tse, wc.Statistics);
            (r.DictionaryPageOffset, _) = await CompressAndWriteAsync(ph, ms, r, cancellationToken);
        }

        // data pages
        bool deltaEncode = _options.GetEncodingHint(wc.Field) == EncodingHint.DeltaBinaryPacked && DeltaBinaryPackedEncoder.CanEncode(wc.Values);
        bool byteSplitStreamEncode = _options.GetEncodingHint(wc.Field) == EncodingHint.ByteSplitStream && ByteStreamSplitEncoder.IsSupported(typeof(T));
        List<PageSlice> pages = SplitIntoPages(wc, tse);
        bool singlePage = pages.Count == 1;

        foreach(PageSlice page in pages) {
            using MemoryStream ms = _rmsMgr.GetStream();
            PageHeader ph = EncodeDataPage(ms, wc, tse, page, singlePage, deltaEncode, byteSplitStreamEncode);
            r.Pages.Add(ph);
            (long offset, int size) = await CompressAndWriteAsync(ph, ms, r, cancellationToken);
            r.OffsetIndex.PageLocations.Add(new PageLocation {
                Offset = offset, CompressedPageSize = size, FirstRowIndex = page.FirstRow });
        }

        // with one page the encoders computed the chunk's min/max, with several each only saw its own page
        if(!singlePage && !wc.HasDictionary && !byteSplitStreamEncode) {
            StatsCompute.ComputeForType(wc.Values, wc.Statistics);
        }

        return r;
    }

    /// <summary>
    /// A data page's part of the column chunk: entries are levels (rows, nulls and list elements), values are the
    /// defined entries, which are the only ones with a value. <see cref="FirstRow"/> is the index of the page's first row
    /// in the row group.
    /// </summary>
    readonly record struct PageSlice(int EntryStart, int EntryCount, int ValueStart, int ValueCount, int FirstRow);

    /// <summary>
    /// Splits the column chunk into pages of about <see cref="ParquetOptions.DataPageSize"/> bytes of PLAIN encoded
    /// values and levels, and at most <see cref="ParquetOptions.DataPageRowCountLimit"/> rows. Pages only start at a
    /// row boundary (repetition level 0), so a row is never split between pages.
    /// </summary>
    private List<PageSlice> SplitIntoPages<T>(WritingColumn<T> wc, SchemaElement tse) where T : struct {
        int entryCount = wc.NumValues;
        ReadOnlySpan<int> rls = wc.HasRepetitionLevels ? wc.RepetitionLevels : default;
        ReadOnlySpan<int> dls = wc.HasDefinitionLevels ? wc.DefinitionLevels : default;
        int maxDl = wc.Field.MaxDefinitionLevel;

        long levelBits = (rls.IsEmpty ? 0 : wc.Field.MaxRepetitionLevel.GetBitWidth())
            + (dls.IsEmpty ? 0 : maxDl.GetBitWidth());
        long valueBits = wc.HasDictionary
            ? Math.Max(1, wc.Dictionary.Length.GetBitWidth())
            : FixedValueBits(tse);
        // variable size values are measured one by one
        ReadOnlySpan<ReadOnlyMemory<char>> strings = valueBits == 0 && typeof(T) == typeof(ReadOnlyMemory<char>)
            ? wc.Values.AsSpan<T, ReadOnlyMemory<char>>() : default;
        ReadOnlySpan<ReadOnlyMemory<byte>> bytes = valueBits == 0 && typeof(T) == typeof(ReadOnlyMemory<byte>)
            ? wc.Values.AsSpan<T, ReadOnlyMemory<byte>>() : default;

        long targetBits = 8L * _options.DataPageSize;
        int rowLimit = _options.DataPageRowCountLimit;

        var pages = new List<PageSlice>();
        int entryStart = 0, valueStart = 0, value = 0, rows = 0, firstRow = 0;
        long bits = 0;
        for(int i = 0; i < entryCount; i++) {
            bool rowStart = rls.IsEmpty || rls[i] == 0;
            if(rowStart && i > entryStart && (bits >= targetBits || rows >= rowLimit)) {
                pages.Add(new PageSlice(entryStart, i - entryStart, valueStart, value - valueStart, firstRow));
                entryStart = i;
                valueStart = value;
                firstRow += rows;
                rows = 0;
                bits = 0;
            }

            if(rowStart)
                rows++;
            bits += levelBits;
            if(dls.IsEmpty || dls[i] == maxDl) {
                if(valueBits != 0)
                    bits += valueBits;
                else if(!strings.IsEmpty)
                    bits += 8L * (4 + strings[value].Length);   // length prefix + about a byte per character
                else if(!bytes.IsEmpty)
                    bits += 8L * (4 + bytes[value].Length);
                else
                    bits += 8L * (4 + 16);  // other BYTE_ARRAY values, like decimals, are short
                value++;
            }
        }

        // the last page, which is also the only page of an empty chunk, as before pages were split
        pages.Add(new PageSlice(entryStart, entryCount - entryStart, valueStart, value - valueStart, firstRow));

        if(value != wc.Values.Length)
            throw new InvalidOperationException(
                $"column '{wc.Field.Path}' has {wc.Values.Length} values but its definition levels define {value}");

        return pages;
    }

    /// <summary>
    /// Bits per PLAIN encoded value of a fixed size type, or 0 for BYTE_ARRAY, whose values vary in size.
    /// </summary>
    private static long FixedValueBits(SchemaElement tse) => tse.Type switch {
        Meta.Type.BOOLEAN => 1,
        Meta.Type.INT32 or Meta.Type.FLOAT => 32,
        Meta.Type.INT64 or Meta.Type.DOUBLE => 64,
        Meta.Type.INT96 => 96,
        Meta.Type.FIXED_LEN_BYTE_ARRAY => 8L * Math.Max(1, tse.TypeLength ?? 1),
        _ => 0
    };

    private PageHeader EncodeDataPage<T>(MemoryStream ms, WritingColumn<T> wc, SchemaElement tse, PageSlice page,
        bool singlePage, bool deltaEncode, bool byteSplitStreamEncode) where T : struct {

        ReadOnlySpan<T> values = wc.Values.Slice(page.ValueStart, page.ValueCount);

        // the delta encoder writes nothing for no values, and the encoding is per page, so a page of nulls is PLAIN
        bool pageDeltaEncode = deltaEncode && !values.IsEmpty;

        // a single page has the chunk's statistics, as before pages were split. With several pages the page headers only
        // carry their null count: page min/max belong in a column index, and the chunk's are computed after all pages.
        DataColumnStatistics? stats = singlePage ? wc.Statistics : null;

        // data page Num_values also does include NULLs
        PageHeader ph = _footer.CreateDataPage(page.EntryCount, wc.HasDictionary, pageDeltaEncode, byteSplitStreamEncode, out DataPageHeader dph);

        if(wc.HasRepetitionLevels) {
            WriteLevels(ms, wc.RepetitionLevels.Slice(page.EntryStart, page.EntryCount), wc.Field.MaxRepetitionLevel);
        }
        if(wc.HasDefinitionLevels) {
            WriteLevels(ms, wc.DefinitionLevels.Slice(page.EntryStart, page.EntryCount), wc.Field.MaxDefinitionLevel);
        }

        if(wc.HasDictionary) {
            // dictionary indexes are always encoded with RLE
            int bitWidth = wc.Dictionary.Length.GetBitWidth();  // bit width is determined by the dictionary size
            ms.WriteByte((byte)bitWidth);   // bit width is stored as 1 byte before encoded data
            RleBitpackedHybridEncoder.Encode(ms, wc.DictionaryIndexes.Slice(page.ValueStart, page.ValueCount), bitWidth);
        } else if(pageDeltaEncode) {
            DeltaBinaryPackedEncoder.Encode(values, ms, stats);
        } else if(byteSplitStreamEncode) {
            ByteStreamSplitEncoder.Encode(values, ms);
        } else {
            ParquetPlainEncoder.Encode(values, ms, tse, stats);
        }

        dph.Statistics = singlePage
            ? wc.Statistics.ToThriftStatistics(tse)
            : new Statistics { NullCount = page.EntryCount - page.ValueCount };
        return ph;
    }

    private static void WriteLevels(Stream s, ReadOnlySpan<int> levels, int maxValue) {
        int bitWidth = maxValue.GetBitWidth();
        RleBitpackedHybridEncoder.EncodeWithLength(s, bitWidth, levels);
    }
}
