using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Memory.Results;

namespace Beskar.Leases.Contracts.Primitives;

/// <summary>
/// Allocation-free validation helpers shared across all lease stores and managers for resources,
/// owner/lease identifiers, TTLs, metadata, and semaphore concurrency limits.
/// </summary>
public static class LeaseValidation
{
   /// <summary>Maximum permitted length for resource scope and key segments.</summary>
   public const int MaxSegmentLength = 256;

   /// <summary>Maximum permitted length for owner and lease identifiers.</summary>
   public const int MaxIdentifierLength = 128;

   /// <summary>Maximum permitted length for optional lease metadata.</summary>
   public const int MaxMetadataLength = 1024;

   /// <summary>Validates a <see cref="LeaseResource"/>.</summary>
   public static VoidResult<LeaseError> ValidateResource(LeaseResource resource)
   {
      if ((byte)resource.Kind is < 1 or > 7)
      {
         return new(LeaseError.InvalidResource("Lease resource kind is invalid."));
      }

      if (string.IsNullOrWhiteSpace(resource.Scope) || resource.Scope.Length > MaxSegmentLength || HasInvalidResourceChars(resource.Scope))
      {
         return new(LeaseError.InvalidResource(
            $"Lease resource scope must be non-empty, control-free, colon-free, and at most {MaxSegmentLength.ToString(CultureInfo.InvariantCulture)} characters."));
      }

      if (string.IsNullOrWhiteSpace(resource.Key) || resource.Key.Length > MaxSegmentLength || HasInvalidResourceChars(resource.Key))
      {
         return new(LeaseError.InvalidResource(
            $"Lease resource key must be non-empty, control-free, colon-free, and at most {MaxSegmentLength.ToString(CultureInfo.InvariantCulture)} characters."));
      }

      return new();
   }

   /// <summary>Validates an owner or lease identifier.</summary>
   public static VoidResult<LeaseError> ValidateOwnerId(string ownerId)
   {
      if (string.IsNullOrWhiteSpace(ownerId) || ownerId.Length > MaxIdentifierLength || HasControlChars(ownerId))
      {
         return new(LeaseError.InvalidOwner(
            $"Lease owner identifier must be non-empty, control-free, and at most {MaxIdentifierLength.ToString(CultureInfo.InvariantCulture)} characters."));
      }

      return new();
   }

   /// <summary>Validates that a lease duration is strictly positive.</summary>
   public static VoidResult<LeaseError> ValidateTtl(TimeSpan ttl)
   {
      if (ttl <= TimeSpan.Zero)
      {
         return new(LeaseError.InvalidOptions("Lease TTL must be strictly positive."));
      }

      return new();
   }

   /// <summary>Validates optional lease metadata bounds.</summary>
   public static VoidResult<LeaseError> ValidateMetadata(string? metadata)
   {
      if (metadata is not null && metadata.Length > MaxMetadataLength)
      {
         return new(LeaseError.InvalidOptions(
            $"Lease metadata must be at most {MaxMetadataLength.ToString(CultureInfo.InvariantCulture)} characters."));
      }

      return new();
   }

   /// <summary>Validates resource, mode, owner ID, lease ID, TTL, semaphore limit, and optional metadata.</summary>
   public static VoidResult<LeaseError> ValidateAcquireParameters(
      LeaseResource resource,
      LeaseMode mode,
      string ownerId,
      string leaseId,
      TimeSpan ttl,
      int maxConcurrency,
      string? metadata = null)
   {
      var resValidation = ValidateResource(resource);

      if (resValidation.Failed)
      {
         return resValidation;
      }

      if ((byte)mode is < 1 or > 3)
      {
         return new(LeaseError.InvalidOptions("Lease mode is invalid."));
      }

      var ownerValidation = ValidateOwnerId(ownerId);

      if (ownerValidation.Failed)
      {
         return ownerValidation;
      }

      if (string.IsNullOrWhiteSpace(leaseId) || leaseId.Length > MaxIdentifierLength || HasControlChars(leaseId))
      {
         return new(LeaseError.InvalidOwner(
            $"Lease identifier must be non-empty, control-free, and at most {MaxIdentifierLength.ToString(CultureInfo.InvariantCulture)} characters."));
      }

      var ttlValidation = ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return ttlValidation;
      }

      if (mode == LeaseMode.Semaphore && maxConcurrency < 1)
      {
         return new(LeaseError.InvalidOptions("Semaphore MaxConcurrency must be at least 1."));
      }

      return ValidateMetadata(metadata);
   }

   /// <summary>Returns <see langword="true"/> when <paramref name="ticks"/> lies within valid <see cref="DateTimeOffset"/> UTC bounds.</summary>
   public static bool IsValidUtcTicks(long ticks)
      => ticks >= DateTimeOffset.MinValue.UtcTicks && ticks <= DateTimeOffset.MaxValue.UtcTicks;

   /// <summary>Returns <see langword="true"/> when <paramref name="rawCode"/> maps to a defined <see cref="LeaseErrorCode"/>.</summary>
   public static bool IsValidErrorCode(byte rawCode)
      => rawCode <= (byte)LeaseErrorCode.InvalidModeTransition;

   private static bool HasInvalidResourceChars(ReadOnlySpan<char> text)
   {
      for (var i = 0; i < text.Length; i++)
      {
         var ch = text[i];

         if (ch < 0x20 || ch == 0x7F || ch == ':')
         {
            return true;
         }
      }

      return false;
   }

   private static bool HasControlChars(ReadOnlySpan<char> text)
   {
      for (var i = 0; i < text.Length; i++)
      {
         var ch = text[i];

         if (ch < 0x20 || ch == 0x7F)
         {
            return true;
         }
      }

      return false;
   }
}
