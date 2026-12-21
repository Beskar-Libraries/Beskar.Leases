namespace Beskar.Leases.Contracts.Interfaces;

/// <summary>
/// Deadlock-free composite handle holding multiple canonically ordered distributed leases.
/// Disposing releases all constituent leases in reverse acquisition order.
/// </summary>
public interface IMultiLeaseHandle : IAsyncDisposable
{
   /// <summary>Gets the ordered collection of constituent leases held by this batch.</summary>
   public IReadOnlyList<ILeaseHandle> Leases { get; }

   /// <summary>Gets a linked <see cref="CancellationToken"/> that cancels immediately if any constituent lease is lost.</summary>
   public CancellationToken LostToken { get; }

   /// <summary>Gets a value indicating whether any constituent lease has been lost or released.</summary>
   public bool IsLost { get; }
}
