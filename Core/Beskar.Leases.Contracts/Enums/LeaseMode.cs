using Beskar.Memory.Code.EnumGenerator.Attributes;

namespace Beskar.Leases.Contracts.Enums;

/// <summary>
/// Concurrency mode under which a distributed lease is acquired or held.
/// </summary>
[FastEnum]
public enum LeaseMode : byte
{
   /// <summary>Exclusive mutual-exclusion lock allowing at most one active holder at a time.</summary>
   Exclusive = 1,

   /// <summary>Shared reader lock allowing concurrent readers while blocking exclusive writers.</summary>
   Read = 2,

   /// <summary>Distributed counting semaphore allowing up to <c>MaxConcurrency</c> concurrent permit holders.</summary>
   Semaphore = 3
}
