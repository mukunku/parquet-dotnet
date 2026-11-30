using System;
using System.Buffers;
using System.Collections.Generic;
using System.Text;
using Parquet.Extensions;

namespace Parquet.Data;

/// <summary>
/// Base interface for raw column data, to hold something other than a raw object.
/// You have to dispose of this object after use!
/// </summary>
public abstract class RawColumnData : IDisposable {

    private IMemoryOwner<int>? _definitionLevels;
    private readonly IMemoryOwner<int>? _repetitionLevels;

    /// <summary>
    /// Initializes a new instance of the RawColumnData class with the specified definition and repetition levels.
    /// </summary>
    /// <param name="definitionLevels">
    /// An optional memory owner containing the definition levels for the column data. May be null if definition levels
    /// are not required.
    /// </param>
    /// <param name="repetitionLevels">
    /// An optional memory owner containing the repetition levels for the column data. May be null if repetition levels
    /// are not required.
    /// </param>
    protected RawColumnData(IMemoryOwner<int>? definitionLevels, IMemoryOwner<int>? repetitionLevels) {
        _definitionLevels = definitionLevels;
        _repetitionLevels = repetitionLevels;
    }

    /// <summary>
    /// Definition levels, if they exist. Otherwise, <see cref="InvalidOperationException"/> is thrown.
    /// </summary>
    public Span<int> DefinitionLevels {
        get {
            if(_definitionLevels == null)
                throw new InvalidOperationException("definition levels are not present for this column");
            return _definitionLevels.Memory.Span;
        }
    }

    internal ReadOnlyMemory<int>? DefinitionLevelsMemoryOrNull => _definitionLevels?.Memory;

    /// <summary>
    /// Number of entries (values and nulls) in the column, used to create definition levels when there are none.
    /// </summary>
    internal virtual int EntryCount => _definitionLevels?.Memory.Length ?? 0;

    /// <summary>
    /// Replaces every definition level <c>d</c> with <c>map[d]</c>. A column without definition levels (required in the
    /// file) gets them, all at <c>map[0]</c>. See <see cref="Serialization.Dremel.DefinitionLevelMap"/>.
    /// </summary>
    internal void MapDefinitionLevels(int[] map) {
        if(_definitionLevels == null) {
            var levels = CommunityToolkit.HighPerformance.Buffers.MemoryOwner<int>.Allocate(EntryCount);
            levels.Span.Fill(map[0]);
            _definitionLevels = levels;
            return;
        }

        Span<int> span = _definitionLevels.Memory.Span;
        for(int i = 0; i < span.Length; i++)
            span[i] = map[span[i]];
    }

    /// <summary>
    /// Repetition levels, if they exist. Otherwise, <see cref="InvalidOperationException"/> is thrown.
    /// </summary>
    public Span<int> RepetitionLevels {
        get {
            if(_repetitionLevels == null)
                throw new InvalidOperationException("repetition levels are not present for this column");
            return _repetitionLevels.Memory.Span;
        }
    }

    internal ReadOnlyMemory<int>? RepetitionLevelsMemoryOrNull => _repetitionLevels?.Memory;

    /// <inheritdoc/>
    public virtual void Dispose() {
        _definitionLevels?.Dispose();
        _repetitionLevels?.Dispose();
    }
}

/// <summary>
/// Used as a container for column data read if you don't want to allocate the memory yourself.
/// </summary>
/// <typeparam name="T"></typeparam>
public class RawColumnData<T> : RawColumnData where T : struct {
    private readonly IMemoryOwner<T> _values;

    /// <summary>
    /// Initializes a new instance of the RawColumnData class with the specified values, definition levels, and
    /// repetition levels.
    /// </summary>
    /// <param name="values">An memory owner containing the values for the column data.</param>
    /// <param name="definitionLevels">
    /// An optional memory owner containing the definition levels for the column data. May be null if definition levels
    /// are not required.
    /// </param>
    /// <param name="repetitionLevels">
    /// An optional memory owner containing the repetition levels for the column data. May be null if repetition levels
    /// are not required.
    /// </param>
    /// <param name="maxDefinitionLevel">
    /// The column's maximum definition level: only entries at this level have a value. Below it, an entry is null, or
    /// an empty or null list or struct above the value.
    /// </param>
    internal RawColumnData(IMemoryOwner<T> values, IMemoryOwner<int>? definitionLevels, IMemoryOwner<int>? repetitionLevels,
        int maxDefinitionLevel = 1) : base(definitionLevels, repetitionLevels) {
        _values = values;
        _maxDefinitionLevel = maxDefinitionLevel;
    }

    private readonly int _maxDefinitionLevel;

    /// <summary>
    /// Returns raw column values. If This column is nullable, you can also use <see cref="NullableValues"/> to account
    /// for that. If you want to produce nullable values yourself, use this span and
    /// <see cref="RawColumnData.DefinitionLevels"/> property.
    /// </summary>
    public Span<T> Values => _values.Memory.Span;

    /// <summary>
    /// Gets nullable values for this column: one per entry, null where the entry has no value. For a list or struct
    /// column that includes empty lists and null lists or structs above the value. Only valid if this column allows for
    /// nullable values, otherwise an exception will be thrown.
    /// </summary>
    public IEnumerable<T?> NullableValues {
        get {
            int iv = 0;
            for(int id = 0; id < DefinitionLevels.Length; id++) {
                if(DefinitionLevels[id] < _maxDefinitionLevel) {
                    yield return null;
                } else {
                    yield return Values[iv++];
                }
            }

            yield break;
        }
    }

    internal ReadOnlyMemory<T> ValuesMemory => _values.Memory;

    // without definition levels every entry has a value
    internal override int EntryCount => DefinitionLevelsMemoryOrNull?.Length ?? _values.Memory.Length;

    internal List<string> ValuesAsStrings {
        get {
            if(typeof(T) != typeof(ReadOnlyMemory<char>))
                throw new InvalidOperationException("values are not strings");
            var r = new List<string>();
            foreach(ReadOnlyMemory<char> v in _values.Memory.Span.AsSpan<T, ReadOnlyMemory<char>>()) {
                r.Add(new string(v.Span));
            }
            return r;
        }
    }

    /// <inheritdoc/>
    public override void Dispose() {
        base.Dispose();
        _values.Dispose();
    }
}
