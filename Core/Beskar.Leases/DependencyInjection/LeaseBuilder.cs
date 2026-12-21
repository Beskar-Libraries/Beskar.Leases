using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Execution;
using Beskar.Leases.Fencing;
using Beskar.Leases.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace Beskar.Leases.DependencyInjection;

/// <summary>
/// Unified fluent builder supporting both standalone <see cref="LeaseManager.CreateBuilder"/>
/// and dependency injection via <see cref="LeaseServiceCollectionExtensions"/>.
/// Swap backends (InMemory, SQLite, PostgreSQL, SQL Server, Raft, MQTT) and push wakeup buses with one line.
/// </summary>
public sealed class LeaseBuilder
{
   private readonly LeaseManagerOptions _options = new();
   private readonly List<Func<IServiceProvider?, ILeaseObserver>> _observerFactories = [];

   private Func<IServiceProvider?, TimeProvider, ILeaseStore>? _storeFactory;
   private Func<IServiceProvider?, TimeProvider, ILeaseNotificationBus>? _busFactory;

   private TimeProvider? _timeProvider;
   private bool _ownsStore = true;
   private bool _ownsBus = true;

   /// <summary>Gets the mutable options instance being configured.</summary>
   public LeaseManagerOptions Options => _options;

   /// <summary>Configures the CPU-sharded single-binary <see cref="InMemoryLeaseStore"/>.</summary>
   public LeaseBuilder UseInMemoryStore(Action<InMemoryLeaseStoreOptions>? configure = null)
   {
      var storeOptions = new InMemoryLeaseStoreOptions();
      configure?.Invoke(storeOptions);

      _storeFactory = (_, clock) => new InMemoryLeaseStore(storeOptions, clock);
      _ownsStore = true;
      return this;
   }

   /// <summary>Configures a pre-constructed <see cref="ILeaseStore"/> instance.</summary>
   public LeaseBuilder UseStore(ILeaseStore store, bool ownsStore = false)
   {
      ArgumentNullException.ThrowIfNull(store);

      _storeFactory = (_, _) => store;
      _ownsStore = ownsStore;
      return this;
   }

   /// <summary>Configures a custom <see cref="ILeaseStore"/> factory.</summary>
   public LeaseBuilder UseStore(Func<IServiceProvider?, TimeProvider, ILeaseStore> factory, bool ownsStore = true)
   {
      ArgumentNullException.ThrowIfNull(factory);

      _storeFactory = factory;
      _ownsStore = ownsStore;
      return this;
   }

   /// <summary>Configures a cross-node <see cref="ILeaseNotificationBus"/> for zero-polling release wakeups.</summary>
   public LeaseBuilder UseNotificationBus(ILeaseNotificationBus bus, bool ownsBus = false)
   {
      ArgumentNullException.ThrowIfNull(bus);

      _busFactory = (_, _) => bus;
      _ownsBus = ownsBus;
      return this;
   }

   /// <summary>Configures a custom <see cref="ILeaseNotificationBus"/> factory.</summary>
   public LeaseBuilder UseNotificationBus(Func<IServiceProvider?, TimeProvider, ILeaseNotificationBus> factory, bool ownsBus = true)
   {
      ArgumentNullException.ThrowIfNull(factory);

      _busFactory = factory;
      _ownsBus = ownsBus;
      return this;
   }

   /// <summary>Sets the cluster node or worker owner identifier.</summary>
   public LeaseBuilder WithOwnerId(string ownerId)
   {
      ArgumentException.ThrowIfNullOrWhiteSpace(ownerId);

      _options.OwnerId = ownerId;
      return this;
   }

   /// <summary>Sets the default lease TTL.</summary>
   public LeaseBuilder WithDefaultTtl(TimeSpan ttl)
   {
      _options.DefaultTtl = ttl;
      return this;
   }

   /// <summary>Sets the default acquisition wait timeout.</summary>
   public LeaseBuilder WithDefaultAcquireTimeout(TimeSpan timeout)
   {
      _options.DefaultAcquireTimeout = timeout;
      return this;
   }

   /// <summary>Enables or disables automatic background heartbeat renewal.</summary>
   public LeaseBuilder WithAutoRenew(bool enabled, double renewRatio = 0.45)
   {
      _options.AutoRenew = enabled;
      _options.RenewRatio = renewRatio;
      return this;
   }

   /// <summary>Sets the hard-expiry safety margin before TTL expiration at which <see cref="ILeaseHandle.LostToken"/> cancels.</summary>
   public LeaseBuilder WithExpirySafetyMargin(TimeSpan margin)
   {
      _options.ExpirySafetyMargin = margin;
      return this;
   }

   /// <summary>Sets the base and maximum polling intervals for stores without native push wakeups.</summary>
   public LeaseBuilder WithPolling(TimeSpan baseInterval, TimeSpan? maxInterval = null)
   {
      _options.PollingInterval = baseInterval;

      if (maxInterval.HasValue)
      {
         _options.MaxPollingInterval = maxInterval.Value;
      }

      return this;
   }

   /// <summary>Injects a deterministic or custom <see cref="TimeProvider"/>.</summary>
   public LeaseBuilder UseTimeProvider(TimeProvider timeProvider)
   {
      ArgumentNullException.ThrowIfNull(timeProvider);

      _timeProvider = timeProvider;
      return this;
   }

   /// <summary>Registers a lifecycle <see cref="ILeaseObserver"/> instance.</summary>
   public LeaseBuilder AddObserver(ILeaseObserver observer)
   {
      ArgumentNullException.ThrowIfNull(observer);

      _observerFactories.Add(_ => observer);
      return this;
   }

   /// <summary>Registers a lifecycle <see cref="ILeaseObserver"/> factory supporting DI resolution.</summary>
   public LeaseBuilder AddObserver(Func<IServiceProvider?, ILeaseObserver> factory)
   {
      ArgumentNullException.ThrowIfNull(factory);

      _observerFactories.Add(factory);
      return this;
   }

   /// <summary>Builds a standalone <see cref="LeaseManager"/> without DI.</summary>
   public LeaseManager Build()
   {
      var clock = _timeProvider ?? TimeProvider.System;
      var store = _storeFactory is not null
         ? _storeFactory(null, clock)
         : new InMemoryLeaseStore(timeProvider: clock);

      var bus = _busFactory is not null
         ? _busFactory(null, clock)
         : NullLeaseNotificationBus.Instance;

      var observers = new List<ILeaseObserver>(_observerFactories.Count);

      for (var i = 0; i < _observerFactories.Count; i++)
      {
         observers.Add(_observerFactories[i](null));
      }

      return new LeaseManager(store, _options, bus, clock, observers, _ownsStore, _ownsBus);
   }

   internal void RegisterServices(IServiceCollection services)
   {
      services.AddSingleton(_options);
      services.AddSingleton<FencingGuard>();

      services.AddSingleton<ILeaseStore>(sp =>
      {
         var clock = _timeProvider ?? sp.GetService<TimeProvider>() ?? TimeProvider.System;
         return _storeFactory is not null
            ? _storeFactory(sp, clock)
            : new InMemoryLeaseStore(timeProvider: clock);
      });

      services.AddSingleton<ILeaseNotificationBus>(sp =>
      {
         var clock = _timeProvider ?? sp.GetService<TimeProvider>() ?? TimeProvider.System;
         return _busFactory is not null
            ? _busFactory(sp, clock)
            : NullLeaseNotificationBus.Instance;
      });

      for (var i = 0; i < _observerFactories.Count; i++)
      {
         var factory = _observerFactories[i];
         services.AddSingleton(sp => factory(sp));
      }

      services.AddSingleton<ILeaseManager>(sp =>
      {
         var store = sp.GetRequiredService<ILeaseStore>();
         var bus = sp.GetRequiredService<ILeaseNotificationBus>();
         var clock = _timeProvider ?? sp.GetService<TimeProvider>() ?? TimeProvider.System;
         var observers = sp.GetServices<ILeaseObserver>();

         return new LeaseManager(store, _options, bus, clock, observers, ownsStore: false, ownsNotificationBus: false);
      });
   }
}
