namespace Beskar.Leases.Generator.Models;

internal enum LeaseEntryKind : byte
{
   Global = 1,
   Keyed = 2,
   Table = 3,
   Semaphore = 4,
   Tenant = 5,
   Partition = 6,
   LeaderElection = 7
}
