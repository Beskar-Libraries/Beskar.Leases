using System;
using System.Collections;
using System.Collections.Generic;
using System.Collections.Immutable;

namespace Beskar.Leases.Generator.Helpers;

internal readonly struct SequenceArray<T> : IEquatable<SequenceArray<T>>, IReadOnlyList<T>
   where T : IEquatable<T>
{
   private readonly ImmutableArray<T> _items;

   public SequenceArray(ImmutableArray<T> items)
   {
      _items = items.IsDefault ? ImmutableArray<T>.Empty : items;
   }

   public static SequenceArray<T> Empty => new(ImmutableArray<T>.Empty);

   public int Count => _items.IsDefault ? 0 : _items.Length;

   public T this[int index] => _items[index];

   public bool Equals(SequenceArray<T> other)
   {
      if (Count != other.Count)
      {
         return false;
      }

      for (var i = 0; i < Count; i++)
      {
         if (!_items[i].Equals(other._items[i]))
         {
            return false;
         }
      }

      return true;
   }

   public override bool Equals(object? obj) => obj is SequenceArray<T> other && Equals(other);

   public override int GetHashCode()
   {
      unchecked
      {
         var hash = 17;

         for (var i = 0; i < Count; i++)
         {
            hash = (hash * 31) + _items[i].GetHashCode();
         }

         return hash;
      }
   }

   public IEnumerator<T> GetEnumerator()
      => ((IEnumerable<T>)(_items.IsDefault ? ImmutableArray<T>.Empty : _items)).GetEnumerator();

   IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
