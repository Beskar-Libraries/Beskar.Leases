# Raft Consensus Adapter (`Beskar.Leases.Raft`)

`Beskar.Leases.Raft` implements strongly consistent, zero-database distributed leases on top of `Beskar.Networking.Raft`. Every lease acquisition, renewal, upgrade, downgrade, release, and revocation commits through the Raft quorum log before returning.

## Architecture

- **`RaftLeaseStateMachine`** (`IRaftStateMachine`): Deterministically applies compact binary commands (`RaftLeaseWireProtocol`) onto an internal `InMemoryLeaseStore` (with local pending-writer tracking disabled) using monotonic replicated leader timestamps so all replicas converge to identical state and strictly monotonic fencing tokens.
- **Fail-closed snapshot compaction**: `TakeSnapshotAsync` exports a compact versioned `BSLR` binary snapshot anchored at the monotonic replicated timestamp (never local wall clocks), and `RestoreSnapshotAsync` validates and restores it atomically, throwing on corrupted snapshot payloads rather than silently applying partial state.
- **`RaftLeaseStore`** (`IWaitableLeaseStore`): Validates requests fail-fast via `LeaseValidation`, proposes mutations to the local `RaftNode` (returning `LeaseErrorCode.NotLeader` if contacted on a follower), and serves read inspections (`InspectAsync`, `ListActiveAsync`, `ListByOwnerAsync`) from the local applied state machine without a quorum read barrier.

## Usage

```csharp
using Beskar.Leases.Execution;
using Beskar.Leases.Raft;
using Beskar.Networking.Raft;

var stateMachine = new RaftLeaseStateMachine();
var raftNode = new RaftNode(raftOptions, logStorage, stateMachine, transport);
await raftNode.StartAsync();

await using var manager = LeaseManager.CreateBuilder()
   .WithOwnerId(raftOptions.NodeId)
   .UseRaftStore(raftNode, stateMachine)
   .Build();
```

See [Examples/Beskar.Leases.Example.Raft](../../Examples/Beskar.Leases.Example.Raft/Program.cs) for a complete runnable 3-node cluster with follower rejection, snapshot restoration, and leader crash failover.
