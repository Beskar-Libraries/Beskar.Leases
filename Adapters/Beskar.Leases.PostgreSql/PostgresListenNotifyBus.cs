using System.Globalization;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Primitives;
using Npgsql;
using NpgsqlTypes;

namespace Beskar.Leases.PostgreSql;

/// <summary>
/// Zero-polling cross-node <see cref="ILeaseNotificationBus"/> powered by native PostgreSQL
/// <c>LISTEN</c> / <c>NOTIFY</c>, waking waiting cluster nodes instantaneously whenever any lease
/// is released, downgraded, or revoked without polling or extra broker infrastructure.
/// </summary>
public sealed class PostgresListenNotifyBus : ILeaseNotificationBus
{
   private readonly NpgsqlDataSource _dataSource;
   private readonly bool _ownsDataSource;
   private readonly string _channelName;
   private readonly TimeProvider _timeProvider;
   private readonly Lock _waiterGate = new();
   private readonly Dictionary<ulong, PostgresListenWaiterEntry> _waiters = [];
   private readonly SemaphoreSlim _startGate = new(1, 1);
   private readonly CancellationTokenSource _shutdownCts = new();
   private NpgsqlConnection? _listenConnection;
   private Task? _listenLoopTask;
   private volatile bool _started;
   private int _disposed;

   /// <summary>Initializes a new <see cref="PostgresListenNotifyBus"/> from a PostgreSQL connection string.</summary>
   public PostgresListenNotifyBus(
      string connectionString,
      string channelName = "beskar_leases_released",
      TimeProvider? timeProvider = null)
   {
      ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
      PostgreSqlLeaseSql.ValidateIdentifier(channelName, nameof(channelName));

      _dataSource = NpgsqlDataSource.Create(connectionString);
      _ownsDataSource = true;
      _channelName = channelName;
      _timeProvider = timeProvider ?? TimeProvider.System;
   }

   /// <summary>Initializes a new <see cref="PostgresListenNotifyBus"/> from an existing <see cref="NpgsqlDataSource"/>.</summary>
   public PostgresListenNotifyBus(
      NpgsqlDataSource dataSource,
      string channelName = "beskar_leases_released",
      TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(dataSource);
      PostgreSqlLeaseSql.ValidateIdentifier(channelName, nameof(channelName));

      _dataSource = dataSource;
      _ownsDataSource = false;
      _channelName = channelName;
      _timeProvider = timeProvider ?? TimeProvider.System;
   }

   /// <summary>Gets the PostgreSQL <c>LISTEN</c>/<c>NOTIFY</c> channel name.</summary>
   public string ChannelName => _channelName;

   /// <summary>Gets the number of distinct resource waiter entries currently registered.</summary>
   internal int PendingWaiterCount
   {
      get
      {
         lock (_waiterGate)
         {
            return _waiters.Count;
         }
      }
   }

   /// <summary>Opens the dedicated listener connection and subscribes with <c>LISTEN</c>.</summary>
   public async ValueTask StartAsync(CancellationToken ct = default)
   {
      if (_started || Volatile.Read(ref _disposed) != 0)
      {
         return;
      }

      await _startGate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (_started || Volatile.Read(ref _disposed) != 0)
         {
            return;
         }

         var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

         try
         {
            conn.Notification += OnNotification;

            await using (var listenCmd = new NpgsqlCommand($"LISTEN \"{_channelName}\";", conn))
            {
               await listenCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (Volatile.Read(ref _disposed) != 0)
            {
               conn.Notification -= OnNotification;
               await conn.DisposeAsync().ConfigureAwait(false);
               return;
            }

            Volatile.Write(ref _listenConnection, conn);
            _listenLoopTask = Task.Run(() => RunListenLoopAsync(conn, _shutdownCts.Token), CancellationToken.None);
            _started = true;
         }
         catch
         {
            conn.Notification -= OnNotification;
            await conn.DisposeAsync().ConfigureAwait(false);
            throw;
         }
      }
      finally
      {
         _startGate.Release();
      }
   }

   /// <inheritdoc />
   public async ValueTask PublishReleasedAsync(LeaseResource resource, CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return;
      }

      var payload = resource.ComputeHash64().ToString("x16", CultureInfo.InvariantCulture);

      try
      {
         await using var cmd = _dataSource.CreateCommand("SELECT pg_notify(@channel, @payload);");
         cmd.Parameters.AddWithValue("channel", NpgsqlDbType.Text, _channelName);
         cmd.Parameters.AddWithValue("payload", NpgsqlDbType.Text, payload);
         await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         // ignored
      }
   }

   /// <inheritdoc />
   public async ValueTask<bool> WaitForReleaseAsync(
      LeaseResource resource,
      TimeSpan timeout,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0 || timeout <= TimeSpan.Zero)
      {
         return false;
      }

      if (!_started)
      {
         try
         {
            await StartAsync(ct).ConfigureAwait(false);
         }
         catch (Exception ex) when (ex is not OperationCanceledException)
         {
            return false;
         }
      }

      var hash = resource.ComputeHash64();
      PostgresListenWaiterEntry entry;

      lock (_waiterGate)
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return false;
         }

         if (!_waiters.TryGetValue(hash, out entry!))
         {
            entry = new PostgresListenWaiterEntry();
            _waiters[hash] = entry;
         }

         entry.ActiveWaiters++;
      }

      try
      {
         return await entry.Signal.Task.WaitAsync(timeout, _timeProvider, ct).ConfigureAwait(false);
      }
      catch (TimeoutException)
      {
         return false;
      }
      finally
      {
         lock (_waiterGate)
         {
            entry.ActiveWaiters--;

            if (entry.ActiveWaiters == 0
               && _waiters.TryGetValue(hash, out var current)
               && ReferenceEquals(current, entry))
            {
               _waiters.Remove(hash);
            }
         }
      }
   }

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      await _shutdownCts.CancelAsync().ConfigureAwait(false);

      List<PostgresListenWaiterEntry>? pending = null;

      lock (_waiterGate)
      {
         if (_waiters.Count > 0)
         {
            pending = [.. _waiters.Values];
            _waiters.Clear();
         }
      }

      if (pending is not null)
      {
         for (var i = 0; i < pending.Count; i++)
         {
            pending[i].Signal.TrySetResult(false);
         }
      }

      Task? loopTask;
      NpgsqlConnection? listenConn;

      await _startGate.WaitAsync().ConfigureAwait(false);

      try
      {
         loopTask = _listenLoopTask;
         _listenLoopTask = null;
         _started = false;
      }
      finally
      {
         _startGate.Release();
      }

      if (loopTask is not null)
      {
         try
         {
            await loopTask.ConfigureAwait(false);
         }
         catch
         {
            // ignored
         }
      }

      listenConn = Interlocked.Exchange(ref _listenConnection, null);

      if (listenConn is not null)
      {
         listenConn.Notification -= OnNotification;

         try
         {
            await listenConn.DisposeAsync().ConfigureAwait(false);
         }
         catch
         {
            // ignored
         }
      }

      if (_ownsDataSource)
      {
         await _dataSource.DisposeAsync().ConfigureAwait(false);
      }

      _shutdownCts.Dispose();
   }

   private void OnNotification(object sender, NpgsqlNotificationEventArgs e)
   {
      if (!string.Equals(e.Channel, _channelName, StringComparison.Ordinal))
      {
         return;
      }

      if (ulong.TryParse(e.Payload, NumberStyles.HexNumber, CultureInfo.InvariantCulture, out var hash))
      {
         PostgresListenWaiterEntry? entry;

         lock (_waiterGate)
         {
            _waiters.Remove(hash, out entry);
         }

         entry?.Signal.TrySetResult(true);
      }
   }

   private async Task RunListenLoopAsync(NpgsqlConnection initialConnection, CancellationToken ct)
   {
      NpgsqlConnection? current = initialConnection;

      while (!ct.IsCancellationRequested)
      {
         if (current is null)
         {
            current = await TryReconnectAsync(ct).ConfigureAwait(false);

            if (current is null)
            {
               return;
            }
         }

         try
         {
            await current.WaitAsync(ct).ConfigureAwait(false);
         }
         catch (OperationCanceledException) when (ct.IsCancellationRequested)
         {
            return;
         }
         catch
         {
            Interlocked.CompareExchange(ref _listenConnection, null, current);
            current.Notification -= OnNotification;

            try
            {
               await current.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
               // ignored
            }

            current = null;
         }
      }
   }

   private async Task<NpgsqlConnection?> TryReconnectAsync(CancellationToken ct)
   {
      while (!ct.IsCancellationRequested)
      {
         NpgsqlConnection? reconnected = null;

         try
         {
            await Task.Delay(TimeSpan.FromMilliseconds(250), _timeProvider, ct).ConfigureAwait(false);
            reconnected = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
            reconnected.Notification += OnNotification;

            await using (var listenCmd = new NpgsqlCommand($"LISTEN \"{_channelName}\";", reconnected))
            {
               await listenCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (ct.IsCancellationRequested)
            {
               reconnected.Notification -= OnNotification;
               await reconnected.DisposeAsync().ConfigureAwait(false);
               return null;
            }

            Volatile.Write(ref _listenConnection, reconnected);
            return reconnected;
         }
         catch (OperationCanceledException) when (ct.IsCancellationRequested)
         {
            if (reconnected is not null)
            {
               reconnected.Notification -= OnNotification;

               try
               {
                  await reconnected.DisposeAsync().ConfigureAwait(false);
               }
               catch
               {
                  // ignored
               }
            }

            return null;
         }
         catch
         {
            if (reconnected is not null)
            {
               reconnected.Notification -= OnNotification;

               try
               {
                  await reconnected.DisposeAsync().ConfigureAwait(false);
               }
               catch
               {
                  // ignored
               }
            }
         }
      }

      return null;
   }
}
