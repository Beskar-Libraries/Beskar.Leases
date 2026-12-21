using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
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
   private readonly List<(Func<IServiceProvider?, ILeaseObserver>? Factory, ILeaseObserver? Instance, bool Owns)> _observers = [];

   private ILeaseStore? _storeInstance;
   private Func<IServiceProvider?, TimeProvider, ILeaseStore>? _storeFactory;
   private ILeaseNotificationBus? _busInstance;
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

      _storeInstance = null;
      _storeFactory = (_, clock) => new InMemoryLeaseStore(storeOptions, clock);
      _ownsStore = true;
      return this;
   }

   /// <summary>Configures a pre-constructed <see cref="ILeaseStore"/> instance.</summary>
   public LeaseBuilder UseStore(ILeaseStore store, bool ownsStore = false)
   {
      ArgumentNullException.ThrowIfNull(store);

      _storeInstance = store;
      _storeFactory = null;
      _ownsStore = ownsStore;
      return this;
   }

   /// <summary>Configures a custom <see cref="ILeaseStore"/> factory.</summary>
   public LeaseBuilder UseStore(Func<IServiceProvider?, TimeProvider, ILeaseStore> factory, bool ownsStore = true)
   {
      ArgumentNullException.ThrowIfNull(factory);

      _storeInstance = null;
      _storeFactory = factory;
      _ownsStore = ownsStore;
      return this;
   }

   /// <summary>Configures a cross-node <see cref="ILeaseNotificationBus"/> for zero-polling release wakeups.</summary>
   public LeaseBuilder UseNotificationBus(ILeaseNotificationBus bus, bool ownsBus = false)
   {
      ArgumentNullException.ThrowIfNull(bus);

      _busInstance = bus;
      _busFactory = null;
      _ownsBus = ownsBus;
      return this;
   }

   /// <summary>Configures a custom <see cref="ILeaseNotificationBus"/> factory.</summary>
   public LeaseBuilder UseNotificationBus(Func<IServiceProvider?, TimeProvider, ILeaseNotificationBus> factory, bool ownsBus = true)
   {
      ArgumentNullException.ThrowIfNull(factory);

      _busInstance = null;
      _busFactory = factory;
      _ownsBus = ownsBus;
      return this;
   }

   /// <summary>Sets the cluster node or worker owner identifier.</summary>
   public LeaseBuilder WithOwnerId(string ownerId)
   {
      var validation = LeaseValidation.ValidateOwnerId(ownerId);

      if (validation.Failed)
      {
         throw new ArgumentException(validation.Error.Message, nameof(ownerId));
      }

      _options.OwnerId = ownerId;
      return this;
   }

   /// <summary>Sets the default lease TTL.</summary>
   public LeaseBuilder WithDefaultTtl(TimeSpan ttl)
   {
      if (ttl <= TimeSpan.Zero)
      {
         throw new ArgumentOutOfRangeException(nameof(ttl), "Default lease TTL must be strictly positive.");
      }

      _options.DefaultTtl = ttl;
      return this;
   }

   /// <summary>Sets the default acquisition wait timeout.</summary>
   public LeaseBuilder WithDefaultAcquireTimeout(TimeSpan timeout)
   {
      if (timeout < TimeSpan.Zero && timeout != Timeout.InfiniteTimeSpan)
      {
         throw new ArgumentOutOfRangeException(nameof(timeout), "Default acquire timeout must be non-negative or Timeout.InfiniteTimeSpan.");
      }

      _options.DefaultAcquireTimeout = timeout;
      return this;
   }

   /// <summary>Enables or disables automatic background heartbeat renewal.</summary>
   public LeaseBuilder WithAutoRenew(bool enabled, double renewRatio = 0.45)
   {
      if (double.IsNaN(renewRatio) || double.IsInfinity(renewRatio) || renewRatio <= 0.0 || renewRatio >= 1.0)
      {
         throw new ArgumentOutOfRangeException(nameof(renewRatio), "Renew ratio must be a finite number strictly between 0 and 1.");
      }

      _options.AutoRenew = enabled;
      _options.RenewRatio = renewRatio;
      return this;
   }

   /// <summary>Sets the hard-expiry safety margin before TTL expiration at which <see cref="ILeaseHandle.LostToken"/> cancels.</summary>
   public LeaseBuilder WithExpirySafetyMargin(TimeSpan margin)
   {
      if (margin < TimeSpan.Zero)
      {
         throw new ArgumentOutOfRangeException(nameof(margin), "Expiry safety margin must be non-negative.");
      }

      _options.ExpirySafetyMargin = margin;
      return this;
   }

   /// <summary>Sets the base and maximum polling intervals for stores without native push wakeups.</summary>
   public LeaseBuilder WithPolling(TimeSpan baseInterval, TimeSpan? maxInterval = null)
   {
      if (baseInterval <= TimeSpan.Zero)
      {
         throw new ArgumentOutOfRangeException(nameof(baseInterval), "Base polling interval must be strictly positive.");
      }

      if (maxInterval.HasValue && maxInterval.Value < baseInterval)
      {
         throw new ArgumentOutOfRangeException(nameof(maxInterval), "Maximum polling interval must be greater than or equal to the base interval.");
      }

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
   public LeaseBuilder AddObserver(ILeaseObserver observer, bool ownsObserver = false)
   {
      ArgumentNullException.ThrowIfNull(observer);

      _observers.Add((Factory: null, Instance: observer, Owns: ownsObserver));
      return this;
   }

   /// <summary>Registers a lifecycle <see cref="ILeaseObserver"/> factory supporting DI resolution.</summary>
   public LeaseBuilder AddObserver(Func<IServiceProvider?, ILeaseObserver> factory)
   {
      ArgumentNullException.ThrowIfNull(factory);

      _observers.Add((Factory: factory, Instance: null, Owns: true));
      return this;
   }

   /// <summary>Builds a standalone <see cref="LeaseManager"/> without DI.</summary>
   public LeaseManager Build()
   {
      var clock = _timeProvider ?? TimeProvider.System;
      var store = _storeInstance
         ?? (_storeFactory is not null
            ? _storeFactory(null, clock)
            : new InMemoryLeaseStore(timeProvider: clock));

      var bus = _busInstance
         ?? (_busFactory is not null
            ? _busFactory(null, clock)
            : NullLeaseNotificationBus.Instance);

      var observers = new List<ILeaseObserver>(_observers.Count);
      List<ILeaseObserver>? ownedObservers = null;

      for (var i = 0; i < _observers.Count; i++)
      {
         var entry = _observers[i];
         var resolved = entry.Instance ?? entry.Factory!(null);
         observers.Add(resolved);

         if (entry.Owns)
         {
            ownedObservers ??= [];
            ownedObservers.Add(resolved);
         }
      }

      return new LeaseManager(store, _options, bus, clock, observers, ownedObservers, _ownsStore, _ownsBus);
   }

   internal void RegisterServices(IServiceCollection services)
   {
      services.AddSingleton(_options);
      services.AddSingleton<FencingGuard>();

      if (_storeInstance is not null && !_ownsStore)
      {
         services.AddSingleton(_storeInstance);
      }
      else if (_storeInstance is not null)
      {
         var ownedStore = _storeInstance;
         services.AddSingleton<ILeaseStore>(_ => ownedStore);
      }
      else
      {
         var storeFactory = _storeFactory;
         var configuredClock = _timeProvider;
         services.AddSingleton<ILeaseStore>(sp =>
         {
            var clock = configuredClock ?? sp.GetService<TimeProvider>() ?? TimeProvider.System;
            return storeFactory is not null
               ? storeFactory(sp, clock)
               : new InMemoryLeaseStore(timeProvider: clock);
         });
      }

      if (_busInstance is not null && !_ownsBus)
      {
         services.AddSingleton(_busInstance);
      }
      else if (_busInstance is not null)
      {
         var ownedBus = _busInstance;
         services.AddSingleton<ILeaseNotificationBus>(_ => ownedBus);
      }
      else
      {
         var busFactory = _busFactory;
         var configuredClock = _timeProvider;
         services.AddSingleton<ILeaseNotificationBus>(sp =>
         {
            var clock = configuredClock ?? sp.GetService<TimeProvider>() ?? TimeProvider.System;
            return busFactory is not null
               ? busFactory(sp, clock)
               : NullLeaseNotificationBus.Instance;
         });
      }

      for (var i = 0; i < _observers.Count; i++)
      {
         var entry = _observers[i];

         if (entry.Instance is not null && !entry.Owns)
         {
            services.AddSingleton(entry.Instance);
         }
         else if (entry.Instance is not null)
         {
            var ownedInstance = entry.Instance;
            services.AddSingleton<ILeaseObserver>(_ => ownedInstance);
         }
         else
         {
            var factory = entry.Factory!;
            services.AddSingleton(sp => factory(sp));
         }
      }

      var managerClock = _timeProvider;
      var managerOptions = _options;

      services.AddSingleton<ILeaseManager>(sp =>
      {
         var store = sp.GetRequiredService<ILeaseStore>();
         var bus = sp.GetRequiredService<ILeaseNotificationBus>();
         var clock = managerClock ?? sp.GetService<TimeProvider>() ?? TimeProvider.System;
         var observers = sp.GetServices<ILeaseObserver>();

         return new LeaseManager(store, managerOptions, bus, clock, observers, ownedObservers: null, ownsStore: false, ownsNotificationBus: false);
      });
   }
}
