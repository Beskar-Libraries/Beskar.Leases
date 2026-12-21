using System.Collections.Concurrent;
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
   private readonly ConcurrentDictionary<ulong, PostgresListenWaiterEntry> _waiters = [];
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
   internal int PendingWaiterCount => _waiters.Count;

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

            _listenConnection = conn;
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
      var entry = _waiters.GetOrAdd(hash, static _ => new PostgresListenWaiterEntry());
      Interlocked.Increment(ref entry.ActiveWaiters);

      try
      {
         await entry.Signal.Task.WaitAsync(timeout, _timeProvider, ct).ConfigureAwait(false);
         return true;
      }
      catch (TimeoutException)
      {
         return false;
      }
      finally
      {
         if (Interlocked.Decrement(ref entry.ActiveWaiters) == 0)
         {
            _waiters.TryRemove(new KeyValuePair<ulong, PostgresListenWaiterEntry>(hash, entry));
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

      foreach (var pair in _waiters)
      {
         if (_waiters.TryRemove(pair.Key, out var entry))
         {
            entry.Signal.TrySetCanceled();
         }
      }

      if (_listenLoopTask is not null)
      {
         try
         {
            await _listenLoopTask.ConfigureAwait(false);
         }
         catch
         {
            // ignored
         }
      }

      if (_listenConnection is not null)
      {
         _listenConnection.Notification -= OnNotification;
         await _listenConnection.DisposeAsync().ConfigureAwait(false);
         _listenConnection = null;
      }

      if (_ownsDataSource)
      {
         await _dataSource.DisposeAsync().ConfigureAwait(false);
      }

      _shutdownCts.Dispose();
      _startGate.Dispose();
   }

   private void OnNotification(object sender, NpgsqlNotificationEventArgs e)
   {
      if (!string.Equals(e.Channel, _channelName, StringComparison.Ordinal))
      {
         return;
      }

      if (ulong.TryParse(e.Payload, NumberStyles.HexNumber, CultureInfo.InvariantCulture, out var hash)
         && _waiters.TryRemove(hash, out var entry))
      {
         entry.Signal.TrySetResult(true);
      }
   }

   private async Task RunListenLoopAsync(NpgsqlConnection initialConnection, CancellationToken ct)
   {
      var current = initialConnection;

      while (!ct.IsCancellationRequested)
      {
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
            current.Notification -= OnNotification;

            try
            {
               await current.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
               // ignored
            }

            if (ct.IsCancellationRequested)
            {
               return;
            }

            try
            {
               await Task.Delay(TimeSpan.FromMilliseconds(250), _timeProvider, ct).ConfigureAwait(false);
               current = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
               current.Notification += OnNotification;

               await using var listenCmd = new NpgsqlCommand($"LISTEN \"{_channelName}\";", current);
               await listenCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

               _listenConnection = current;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
               return;
            }
            catch
            {
               // ignored
            }
         }
      }
   }
}
