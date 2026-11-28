using System;
using System.Buffers;
using Parquet.Extensions;

namespace Parquet.Encodings;

/// <summary>
/// DELTA_BYTE_ARRAY = 7, aka "Delta Strings" Supported Types: BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY see
/// https://github.com/apache/parquet-format/blob/master/Encodings.md#delta-strings-delta_byte_array--7
/// </summary>
/// <remarks>
/// This encoding depends on DELTA_BINARY_PACKED and DELTA_LENGTH_BYTE_ARRAY
/// </remarks>
static class DeltaByteArrayEncoder {

    private static readonly System.Text.Encoding E = System.Text.Encoding.UTF8;

    /// <summary>
    /// Prefix lengths count bytes, so each value is rebuilt from the previous value's bytes and only then decoded
    /// as UTF-8. Decoding suffixes on their own broke non-ASCII text: a prefix of n bytes is not n characters, and a
    /// suffix can start in the middle of a multi-byte character.
    /// </summary>
    private static int MakeStrings(Span<byte> s, int[] prefixLengths, Span<ReadOnlyMemory<char>> dest, int valueCount) {
        int[] suffixLengths = ArrayPool<int>.Shared.Rent(valueCount);
        byte[] prev = ArrayPool<byte>.Shared.Rent(256);
        byte[] cur = ArrayPool<byte>.Shared.Rent(256);
        try {
            // the suffixes are a DELTA_LENGTH_BYTE_ARRAY: lengths, then the bytes back to back
            int suffixCount = DeltaBinaryPackedEncoder.Decode(s, suffixLengths, 0, valueCount, out int consumedBytes);
            s = s.Slice(consumedBytes);
            valueCount = Math.Min(valueCount, suffixCount);   // never read lengths that weren't decoded

            int prevLength = 0;
            for(int i = 0; i < valueCount; i++) {
                int prefix = prefixLengths[i];
                int suffix = suffixLengths[i];
                if(prefix < 0 || prefix > prevLength || suffix < 0 || suffix > s.Length)
                    throw new ParquetException($"DELTA_BYTE_ARRAY value {i} is out of range (prefix {prefix}, suffix {suffix}), file is corrupt");

                int length = prefix + suffix;
                if(cur.Length < length) {
                    ArrayPool<byte>.Shared.Return(cur);
                    cur = ArrayPool<byte>.Shared.Rent(length);
                }
                prev.AsSpan(0, prefix).CopyTo(cur);
                s.Slice(0, suffix).CopyTo(cur.AsSpan(prefix));
                s = s.Slice(suffix);

                dest[i] = E.GetString(cur, 0, length).AsMemory();
                (prev, cur) = (cur, prev);
                prevLength = length;
            }
            return valueCount;
        } finally {
            ArrayPool<int>.Shared.Return(suffixLengths);
            ArrayPool<byte>.Shared.Return(prev);
            ArrayPool<byte>.Shared.Return(cur);
        }
    }

    private static void MakeBytes(int[] prefixLenghs, Span<ReadOnlyMemory<byte>> dest, int count) {
        if(count == 0)
            return;
        ReadOnlyMemory<byte> v = dest[0];
        for(int i = 1, di = 1; i < count; i++, di++) {
            ReadOnlyMemory<byte> prefix = v.Slice(0, prefixLenghs[i]);
            ReadOnlyMemory<byte> suffix = dest[di];

            // create new byte array by concatenating prefix and suffix, and assign it back to dest[di]
            Memory<byte> vNext = new byte[prefix.Length + suffix.Length];
            prefix.CopyTo(vNext);
            suffix.CopyTo(vNext.Slice(prefix.Length));

            ReadOnlyMemory<byte> vNextReadOnly = vNext;
            v = vNextReadOnly;
            dest[di] = v;
        }
    }

    public static int Decode<T>(Span<byte> s, Span<T> dest, int valueCount) where T : struct  {

        // sequence of delta-encoded prefix lengths (DELTA_BINARY_PACKED)

        int[] prefixLenghs = ArrayPool<int>.Shared.Rent(valueCount);
        try {
            // prefix lengths encoded as DELTA_BINARY_PACKED
            int prefixLengthsCount = DeltaBinaryPackedEncoder.Decode(s, prefixLenghs, 0, valueCount, out int consumedBytes);

            if(typeof(T) == typeof(ReadOnlyMemory<char>)) {
                return MakeStrings(s.Slice(consumedBytes), prefixLenghs, dest.AsSpan<T, ReadOnlyMemory<char>>(),
                    Math.Min(valueCount, prefixLengthsCount));
            }

            // the suffixes encoded as delta length byte arrays (DELTA_LENGTH_BYTE_ARRAY).
            int suffixesCount = DeltaLengthByteArrayEncoder.Decode(s.Slice(consumedBytes), dest, valueCount);

            if(typeof(T) == typeof(ReadOnlyMemory<byte>)) {
                MakeBytes(prefixLenghs, dest.AsSpan<T, ReadOnlyMemory<byte>>(), valueCount);
            } else {
                throw new NotSupportedException($"unsupported type {typeof(T)}, delta byte arrays only can do strings and byte arrays");
            }

            return valueCount;
        } finally {
            ArrayPool<int>.Shared.Return(prefixLenghs);
        }
    }
}
