using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Beskar.Leases.Contracts.Enums;
using Beskar.Memory.Owners;

namespace Beskar.Leases.Contracts.Primitives;

/// <summary>
/// Allocation-free, canonically orderable identifier for a lockable resource across global,
/// entity/identifier, database table/row, partition, tenant, and custom scopes.
/// </summary>
/// <param name="Kind">Logical scope category.</param>
/// <param name="Scope">Namespace, entity type, schema, or tenant identifier.</param>
/// <param name="Key">Specific resource identifier within <paramref name="Scope"/>.</param>
public readonly record struct LeaseResource(LeaseResourceKind Kind, string Scope, string Key)
   : IComparable<LeaseResource>, ISpanFormattable
{
   /// <summary>Creates a cluster-wide global lock resource.</summary>
   public static LeaseResource Global(string name)
      => new(LeaseResourceKind.Global, "global", name);

   /// <summary>Creates an entity-scoped lock resource for a string identifier.</summary>
   public static LeaseResource Entity(string entityType, string id)
      => new(LeaseResourceKind.Entity, entityType, id);

   /// <summary>Creates an entity-scoped lock resource for a <see cref="Guid"/> identifier.</summary>
   public static LeaseResource Entity(string entityType, Guid id)
      => new(LeaseResourceKind.Entity, entityType, id.ToString("N", CultureInfo.InvariantCulture));

   /// <summary>Creates an entity-scoped lock resource for a 64-bit integer identifier.</summary>
   public static LeaseResource Entity(string entityType, long id)
      => new(LeaseResourceKind.Entity, entityType, id.ToString(CultureInfo.InvariantCulture));

   /// <summary>Creates an entity-scoped lock resource for a 32-bit integer identifier.</summary>
   public static LeaseResource Entity(string entityType, int id)
      => new(LeaseResourceKind.Entity, entityType, id.ToString(CultureInfo.InvariantCulture));

   /// <summary>Creates a database table-level lock resource.</summary>
   public static LeaseResource Table(string schema, string tableName)
      => new(LeaseResourceKind.Table, schema, tableName);

   /// <summary>Creates a database table-level lock resource using the default <c>public</c> schema.</summary>
   public static LeaseResource Table(string tableName)
      => new(LeaseResourceKind.Table, "public", tableName);

   /// <summary>Creates a row-level logical lock resource within a database table.</summary>
   public static LeaseResource TableRow(string schema, string tableName, string rowId)
      => new(LeaseResourceKind.TableRow, $"{schema}.{tableName}", rowId);

   /// <summary>Creates a shard or stream partition lock resource.</summary>
   public static LeaseResource Partition(string streamName, int partitionId)
      => new(LeaseResourceKind.Partition, streamName, partitionId.ToString(CultureInfo.InvariantCulture));

   /// <summary>Creates a tenant-scoped lock resource.</summary>
   public static LeaseResource Tenant(string tenantId, string resourceKey)
      => new(LeaseResourceKind.Tenant, tenantId, resourceKey);

   /// <summary>Creates a custom-scoped lock resource.</summary>
   public static LeaseResource Custom(string scope, string key)
      => new(LeaseResourceKind.Custom, scope, key);

   /// <summary>Computes a deterministic 64-bit FNV-1a hash suitable for sharding and notification routing.</summary>
   public ulong ComputeHash64()
   {
      var hash = 14695981039346656037UL;
      hash = MixByte(hash, (byte)Kind);
      hash = MixByte(hash, (byte)':');
      hash = MixChars(hash, Scope);
      hash = MixByte(hash, (byte)':');
      hash = MixChars(hash, Key);
      return hash;
   }

   /// <summary>
   /// Writes a collision-resistant, length-delimited 32-byte SHA-256 digest of this resource into <paramref name="destination"/>.
   /// </summary>
   public void ComputeSha256(Span<byte> destination)
   {
      if (destination.Length < SHA256.HashSizeInBytes)
      {
         throw new ArgumentException("Destination buffer must be at least 32 bytes.", nameof(destination));
      }

      var scopeSpan = Scope.AsSpan();
      var keySpan = Key.AsSpan();
      var scopeBytes = Encoding.UTF8.GetByteCount(scopeSpan);
      var keyBytes = Encoding.UTF8.GetByteCount(keySpan);
      var totalBytes = 1 + 4 + scopeBytes + 4 + keyBytes;

      if (totalBytes <= 512)
      {
         Span<byte> buffer = stackalloc byte[totalBytes];
         WriteHashInput(buffer, (byte)Kind, scopeSpan, scopeBytes, keySpan, keyBytes);
         SHA256.HashData(buffer, destination);
         return;
      }

      using var owner = SpanOwner<byte>.Allocate(totalBytes);
      var rented = owner.Span;
      WriteHashInput(rented, (byte)Kind, scopeSpan, scopeBytes, keySpan, keyBytes);
      SHA256.HashData(rented, destination);
   }

   /// <summary>Computes a collision-resistant 32-byte SHA-256 digest of this resource.</summary>
   public byte[] ComputeSha256()
   {
      var digest = new byte[SHA256.HashSizeInBytes];
      ComputeSha256(digest);
      return digest;
   }

   /// <summary>Computes a 64-character lowercase hexadecimal SHA-256 digest of this resource.</summary>
   public string ComputeSha256Hex()
   {
      Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
      ComputeSha256(digest);
      return Convert.ToHexStringLower(digest);
   }

   private static void WriteHashInput(
      Span<byte> buffer,
      byte kind,
      ReadOnlySpan<char> scope,
      int scopeByteCount,
      ReadOnlySpan<char> key,
      int keyByteCount)
   {
      buffer[0] = kind;
      BinaryPrimitives.WriteInt32LittleEndian(buffer[1..], scopeByteCount);
      var pos = 5;

      if (scopeByteCount > 0)
      {
         Encoding.UTF8.GetBytes(scope, buffer.Slice(pos, scopeByteCount));
         pos += scopeByteCount;
      }

      BinaryPrimitives.WriteInt32LittleEndian(buffer[pos..], keyByteCount);
      pos += 4;

      if (keyByteCount > 0)
      {
         Encoding.UTF8.GetBytes(key, buffer.Slice(pos, keyByteCount));
      }
   }

   /// <summary>Formats the canonical storage key (<c>"{kind}:{scope}:{key}"</c>).</summary>
   public string ToCanonicalKey()
      => $"{Kind.ToFastString()}:{Scope}:{Key}";

   /// <inheritdoc />
   public bool TryFormat(Span<char> destination, out int charsWritten, ReadOnlySpan<char> format = default, IFormatProvider? provider = null)
   {
      var kindText = Kind.ToFastString().AsSpan();
      var scopeSpan = Scope.AsSpan();
      var keySpan = Key.AsSpan();
      var required = kindText.Length + 1 + scopeSpan.Length + 1 + keySpan.Length;

      if (destination.Length < required)
      {
         charsWritten = 0;
         return false;
      }

      var pos = 0;
      kindText.CopyTo(destination[pos..]);
      pos += kindText.Length;
      destination[pos++] = ':';
      scopeSpan.CopyTo(destination[pos..]);
      pos += scopeSpan.Length;
      destination[pos++] = ':';
      keySpan.CopyTo(destination[pos..]);
      pos += keySpan.Length;

      charsWritten = pos;
      return true;
   }

   /// <inheritdoc />
   public string ToString(string? format, IFormatProvider? formatProvider) => ToCanonicalKey();

   /// <inheritdoc />
   public int CompareTo(LeaseResource other)
   {
      var kindCompare = ((byte)Kind).CompareTo((byte)other.Kind);

      if (kindCompare != 0)
      {
         return kindCompare;
      }

      var scopeCompare = string.CompareOrdinal(Scope, other.Scope);
      return scopeCompare != 0 ? scopeCompare : string.CompareOrdinal(Key, other.Key);
   }

   /// <inheritdoc />
   public bool Equals(LeaseResource other)
      => Kind == other.Kind
         && string.Equals(Scope, other.Scope, StringComparison.Ordinal)
         && string.Equals(Key, other.Key, StringComparison.Ordinal);

   /// <inheritdoc />
   public override int GetHashCode()
      => HashCode.Combine(
         (byte)Kind,
         StringComparer.Ordinal.GetHashCode(Scope ?? string.Empty),
         StringComparer.Ordinal.GetHashCode(Key ?? string.Empty));

   /// <inheritdoc />
   public override string ToString() => ToCanonicalKey();

   private static ulong MixByte(ulong hash, byte value)
   {
      hash ^= value;
      hash *= 1099511628211UL;
      return hash;
   }

   private static ulong MixChars(ulong hash, string? text)
   {
      if (string.IsNullOrEmpty(text))
      {
         return hash;
      }

      for (var i = 0; i < text.Length; i++)
      {
         var ch = text[i];
         hash = MixByte(hash, (byte)(ch & 0xFF));
         hash = MixByte(hash, (byte)(ch >> 8));
      }

      return hash;
   }
}
