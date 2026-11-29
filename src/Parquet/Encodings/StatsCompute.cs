using System;
using System.Numerics;
using Parquet.Data;
using Parquet.Extensions;
using Parquet.File.Values.Primitives;

namespace Parquet.Encodings;

static class StatsCompute {

    /// <summary>
    /// Computes the min/max statistics <see cref="ParquetPlainEncoder"/> and <see cref="DeltaBinaryPackedEncoder"/>
    /// compute while encoding, without encoding. Used for a column chunk written in several pages, where each encoder
    /// call only sees one page. Like the encoders, it computes nothing for booleans and byte arrays.
    /// </summary>
    public static void ComputeForType<T>(ReadOnlySpan<T> data, DataColumnStatistics stats) where T : struct {
        System.Type t = typeof(T);
        if(t == typeof(byte))
            Compute(data.AsSpan<T, byte>(), stats);
        else if(t == typeof(sbyte))
            Compute(data.AsSpan<T, sbyte>(), stats);
        else if(t == typeof(short))
            Compute(data.AsSpan<T, short>(), stats);
        else if(t == typeof(ushort))
            Compute(data.AsSpan<T, ushort>(), stats);
        else if(t == typeof(int))
            Compute(data.AsSpan<T, int>(), stats);
        else if(t == typeof(uint))
            Compute(data.AsSpan<T, uint>(), stats);
        else if(t == typeof(long))
            Compute(data.AsSpan<T, long>(), stats);
        else if(t == typeof(ulong))
            Compute(data.AsSpan<T, ulong>(), stats);
        else if(t == typeof(BigInteger))
            Compute(data.AsSpan<T, BigInteger>(), stats);
        else if(t == typeof(decimal))
            Compute(data.AsSpan<T, decimal>(), stats);
        else if(t == typeof(BigDecimal))
            Compute(data.AsSpan<T, BigDecimal>(), stats);
        else if(t == typeof(double))
            Compute(data.AsSpan<T, double>(), stats);
        else if(t == typeof(float))
            Compute(data.AsSpan<T, float>(), stats);
        else if(t == typeof(DateTime))
            Compute(data.AsSpan<T, DateTime>(), stats);
        else if(t == typeof(DateOnly))
            Compute(data.AsSpan<T, DateOnly>(), stats);
        else if(t == typeof(TimeOnly))
            Compute(data.AsSpan<T, TimeOnly>(), stats);
        else if(t == typeof(TimeSpan))
            Compute(data.AsSpan<T, TimeSpan>(), stats);
        else if(t == typeof(Interval))
            Compute(data.AsSpan<T, Interval>(), stats);
        else if(t == typeof(ReadOnlyMemory<char>))
            Compute(data.AsSpan<T, ReadOnlyMemory<char>>(), stats);
        else if(t == typeof(Guid))
            Compute(data.AsSpan<T, Guid>(), stats);
        // bool and ReadOnlyMemory<byte>: no min/max, as in ParquetPlainEncoder
    }

    public static void Compute<T>(ReadOnlySpan<T> data, DataColumnStatistics? stats) where T : struct, INumber<T> {
        if(stats == null)
            return;

        MinMax<T>(data, out T min, out T max);
        stats.MinValue = min;
        stats.MaxValue = max;

    }

    public static void Compute(ReadOnlySpan<string> data, DataColumnStatistics? stats) {
        if(stats == null)
            return;

        if(data.IsEmpty) {
            stats.MinValue = null;
            stats.MaxValue = null;
            return;
        }

        // Pairwise min/max: ~1.5 comparisons per element instead of ~2.
        // Compare pairs against each other first, then compare the smaller
        // against min and the larger against max.
        string min = data[0];
        string max = min;
        int i = 1;
        int len = data.Length;

        for(; i + 1 < len; i += 2) {
            string a = data[i];
            string b = data[i + 1];

            // 1 comparison to order the pair
            if(a.AsSpan().SequenceCompareTo(b.AsSpan()) <= 0) {
                // a <= b: a is candidate for min, b for max
                if(a.AsSpan().SequenceCompareTo(min.AsSpan()) < 0)
                    min = a;
                if(b.AsSpan().SequenceCompareTo(max.AsSpan()) > 0)
                    max = b;
            } else {
                // b < a: b is candidate for min, a for max
                if(b.AsSpan().SequenceCompareTo(min.AsSpan()) < 0)
                    min = b;
                if(a.AsSpan().SequenceCompareTo(max.AsSpan()) > 0)
                    max = a;
            }
        }

        // handle the odd trailing element
        if(i < len) {
            string last = data[i];
            if(last.AsSpan().SequenceCompareTo(min.AsSpan()) < 0)
                min = last;
            else if(last.AsSpan().SequenceCompareTo(max.AsSpan()) > 0)
                max = last;
        }

        stats.MinValue = min;
        stats.MaxValue = max;
    }

    public static void Compute(ReadOnlySpan<ReadOnlyMemory<char>> data, DataColumnStatistics? stats) {
        if(stats == null)
            return;

        if(data.IsEmpty) {
            stats.MinValue = null;
            stats.MaxValue = null;
            return;
        }

        // Pairwise min/max: ~1.5 comparisons per element instead of ~2.
        ReadOnlyMemory<char> min = data[0];
        ReadOnlyMemory<char> max = min;
        int i = 1;
        int len = data.Length;

        for(; i + 1 < len; i += 2) {
            ReadOnlyMemory<char> a = data[i];
            ReadOnlyMemory<char> b = data[i + 1];

            if(a.Span.SequenceCompareTo(b.Span) <= 0) {
                if(a.Span.SequenceCompareTo(min.Span) < 0)
                    min = a;
                if(b.Span.SequenceCompareTo(max.Span) > 0)
                    max = b;
            } else {
                if(b.Span.SequenceCompareTo(min.Span) < 0)
                    min = b;
                if(a.Span.SequenceCompareTo(max.Span) > 0)
                    max = a;
            }
        }

        if(i < len) {
            ReadOnlyMemory<char> last = data[i];
            if(last.Span.SequenceCompareTo(min.Span) < 0)
                min = last;
            else if(last.Span.SequenceCompareTo(max.Span) > 0)
                max = last;
        }

        stats.MinValue = min.ToString();
        stats.MaxValue = max.ToString();
    }

    public static void Compute(ReadOnlySpan<BigDecimal> data, DataColumnStatistics? stats) {
        if(stats == null)
            return;

        if(data.IsEmpty) {
            stats.MinValue = null;
            stats.MaxValue = null;
            return;
        }

        BigInteger min = data[0].UnscaledValue;
        BigInteger max = min;
        int minIdx = 0;
        int maxIdx = 0;

        for(int i = 1; i < data.Length; i++) {
            BigInteger v = data[i].UnscaledValue;
            if(v < min) {
                min = v;
                minIdx = i;
            }
            if(v > max) {
                max = v;
                maxIdx = i;
            }
        }

        stats.MinValue = data[minIdx];
        stats.MaxValue = data[maxIdx];
    }

    public static void Compute(ReadOnlySpan<DateTime> data, DataColumnStatistics? stats) {
        if(stats == null)
            return;

        if(data.IsEmpty) {
            stats.MinValue = null;
            stats.MaxValue = null;
            return;
        }

        long min = data[0].Ticks;
        long max = min;
        int minIdx = 0;
        int maxIdx = 0;

        for(int i = 1; i < data.Length; i++) {
            long v = data[i].Ticks;
            if(v < min) { min = v; minIdx = i; }
            if(v > max) { max = v; maxIdx = i; }
        }

        stats.MinValue = data[minIdx];
        stats.MaxValue = data[maxIdx];
    }

    public static void Compute(ReadOnlySpan<DateOnly> data, DataColumnStatistics? stats) {
        if(stats == null)
            return;

        if(data.IsEmpty) {
            stats.MinValue = null;
            stats.MaxValue = null;
            return;
        }

        int min = data[0].DayNumber;
        int max = min;
        int minIdx = 0;
        int maxIdx = 0;

        for(int i = 1; i < data.Length; i++) {
            int v = data[i].DayNumber;
            if(v < min) { min = v; minIdx = i; }
            if(v > max) { max = v; maxIdx = i; }
        }

        stats.MinValue = data[minIdx];
        stats.MaxValue = data[maxIdx];
    }

    public static void Compute(ReadOnlySpan<TimeOnly> data, DataColumnStatistics? stats) {
        if(stats == null)
            return;

        if(data.IsEmpty) {
            stats.MinValue = null;
            stats.MaxValue = null;
            return;
        }

        long min = data[0].Ticks;
        long max = min;
        int minIdx = 0;
        int maxIdx = 0;

        for(int i = 1; i < data.Length; i++) {
            long v = data[i].Ticks;
            if(v < min) { min = v; minIdx = i; }
            if(v > max) { max = v; maxIdx = i; }
        }

        stats.MinValue = data[minIdx];
        stats.MaxValue = data[maxIdx];
    }

    public static void Compute(ReadOnlySpan<TimeSpan> data, DataColumnStatistics? stats) {
        if(stats == null)
            return;

        if(data.IsEmpty) {
            stats.MinValue = null;
            stats.MaxValue = null;
            return;
        }

        long min = data[0].Ticks;
        long max = min;
        int minIdx = 0;
        int maxIdx = 0;

        for(int i = 1; i < data.Length; i++) {
            long v = data[i].Ticks;
            if(v < min) { min = v; minIdx = i; }
            if(v > max) { max = v; maxIdx = i; }
        }

        stats.MinValue = data[minIdx];
        stats.MaxValue = data[maxIdx];
    }

    public static void Compute(ReadOnlySpan<Interval> data, DataColumnStatistics? stats) {
        if(stats == null)
            return;

        if(data.IsEmpty) {
            stats.MinValue = null;
            stats.MaxValue = null;
            return;
        }

        int minIdx = 0;
        int maxIdx = 0;

        for(int i = 1; i < data.Length; i++) {
            ref readonly Interval cur = ref data[i];
            ref readonly Interval mn = ref data[minIdx];
            ref readonly Interval mx = ref data[maxIdx];

            if(cur.Months < mn.Months ||
               (cur.Months == mn.Months && cur.Days < mn.Days) ||
               (cur.Months == mn.Months && cur.Days == mn.Days && cur.Millis < mn.Millis))
                minIdx = i;

            if(cur.Months > mx.Months ||
               (cur.Months == mx.Months && cur.Days > mx.Days) ||
               (cur.Months == mx.Months && cur.Days == mx.Days && cur.Millis > mx.Millis))
                maxIdx = i;
        }

        stats.MinValue = data[minIdx];
        stats.MaxValue = data[maxIdx];
    }

    public static void Compute(ReadOnlySpan<Guid> data, DataColumnStatistics? stats) {
        if(stats == null)
            return;

        if(data.IsEmpty) {
            stats.MinValue = null;
            stats.MaxValue = null;
            return;
        }

        int minIdx = 0;
        int maxIdx = 0;

        for(int i = 1; i < data.Length; i++) {
            if(data[i].CompareTo(data[minIdx]) < 0)
                minIdx = i;
            if(data[i].CompareTo(data[maxIdx]) > 0)
                maxIdx = i;
        }

        stats.MinValue = data[minIdx];
        stats.MaxValue = data[maxIdx];
    }

    private static void MinMax<T>(ReadOnlySpan<T> span, out T min, out T max) where T : struct, INumber<T> {
        min = span.IsEmpty ? default(T) : span[0];
        max = min;
        foreach(T i in span) {
            if(i < min)
                min = i;
            if(i > max)
                max = i;
        }
    }

}
