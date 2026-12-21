using System;
using System.Buffers;

namespace Beskar.Leases.Generator.Helpers;

internal ref struct BufferWriter<T> : IDisposable
{
   private T[]? _rented;
   private Span<T> _buffer;
   private int _position;

   public BufferWriter(Span<T> initialBuffer)
   {
      _rented = null;
      _buffer = initialBuffer;
      _position = 0;
   }

   public readonly ReadOnlySpan<T> WrittenSpan => _buffer.Slice(0, _position);

   public void Write(T value)
   {
      EnsureCapacity(1);
      _buffer[_position++] = value;
   }

   public void Write(ReadOnlySpan<T> values)
   {
      if (values.IsEmpty)
      {
         return;
      }

      EnsureCapacity(values.Length);
      values.CopyTo(_buffer.Slice(_position));
      _position += values.Length;
   }

   public void EnsureCapacity(int additionalCount)
   {
      var required = _position + additionalCount;

      if (required <= _buffer.Length)
      {
         return;
      }

      var nextSize = Math.Max(required, Math.Max(_buffer.Length * 2, 256));
      var newArray = ArrayPool<T>.Shared.Rent(nextSize);
      _buffer.Slice(0, _position).CopyTo(newArray);

      if (_rented is not null)
      {
         ArrayPool<T>.Shared.Return(_rented);
      }

      _rented = newArray;
      _buffer = newArray;
   }

   public void Dispose()
   {
      if (_rented is not null)
      {
         ArrayPool<T>.Shared.Return(_rented);
         _rented = null;
      }

      _buffer = default;
      _position = 0;
   }
}
