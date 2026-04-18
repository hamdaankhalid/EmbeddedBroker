using FASTER.core;

namespace EmbeddedBroker;

public class EmbeddedBrokerTopic : IDisposable, IEmbeddedBrokerTopic
{
  public string Name { get; init; }

  private readonly FasterLog _topic;
  private readonly object _subscriberLock = new();
  private readonly Dictionary<int, long> _subscriberCheckpoints = new();
  private int _nextSubscriberId = 0;

  private TaskCompletionSource _notificationTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
  private readonly object _notificationLock = new();

  private long _lastSafeCheckpointedOffset;
  private int _disposeState; // 0 = active, 1 = disposed
  private int _completedState; // 0 = active, 1 = completed

  internal bool IsDisposed => Volatile.Read(ref _disposeState) != 0;
  public bool IsCompleted => Volatile.Read(ref _completedState) != 0;

  public EmbeddedBrokerTopic(string name, FasterLog topic)
  {
    Name = name;
    _topic = topic;
    _lastSafeCheckpointedOffset = topic.BeginAddress;
  }

  public IEmbeddedBrokerSubscriber CreateSubscriber()
  {
    ThrowIfDisposed();

    var startAddress = _topic.TailAddress;
    var iterator = _topic.Scan(startAddress, long.MaxValue);

    int subscriberId;
    lock (_subscriberLock)
    {
      // Re-check after acquiring lock — Dispose may have run between
      // the ThrowIfDisposed above and this point.
      if (IsDisposed)
      {
        iterator.Dispose();
        throw new ObjectDisposedException(GetType().FullName);
      }

      subscriberId = _nextSubscriberId++;
      _subscriberCheckpoints[subscriberId] = startAddress;
    }

    return new EmbeddedBrokerSubscriber(this, iterator, subscriberId);
  }

  public IEmbeddedBrokerPublisher CreatePublisher()
  {
    ThrowIfDisposed();
    return new EmbeddedBrokerPublisher(this, _topic);
  }

  internal void CheckpointNotification(int subscriberId, long offset)
  {
    lock (_subscriberLock)
    {
      if (IsDisposed) return;

      if (_subscriberCheckpoints.ContainsKey(subscriberId))
      {
        _subscriberCheckpoints[subscriberId] = offset;
      }

      if (_subscriberCheckpoints.Count > 0)
      {
        _lastSafeCheckpointedOffset = _subscriberCheckpoints.Values.Min();
        _topic.TruncateUntil(_lastSafeCheckpointedOffset);
      }
    }
  }

  internal void RemoveSubscriber(int subscriberId)
  {
    lock (_subscriberLock)
    {
      _subscriberCheckpoints.Remove(subscriberId);

      if (IsDisposed) return;

      if (_subscriberCheckpoints.Count > 0)
      {
        _lastSafeCheckpointedOffset = _subscriberCheckpoints.Values.Min();
        _topic.TruncateUntil(_lastSafeCheckpointedOffset);
      }
    }
  }

  // Returns the current notification task so callers can capture it
  // BEFORE checking for data, preventing lost wakeups.
  internal Task GetCurrentNotificationTask()
  {
    lock (_notificationLock)
    {
      return _notificationTcs.Task;
    }
  }

  internal Task NotifySubscribers()
  {
    TaskCompletionSource tcsToSignal;
    lock (_notificationLock)
    {
      tcsToSignal = _notificationTcs;
      _notificationTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    tcsToSignal.TrySetResult();
    return Task.CompletedTask;
  }

  public async Task Complete()
  {
    ThrowIfDisposed();
    if (Interlocked.Exchange(ref _completedState, 1) != 0)
      return;

    // Commit any pending writes so subscribers can drain them
    await _topic.CommitAsync();

    // Wake all subscribers so they can drain remaining data and observe completion
    TaskCompletionSource tcsToSignal;
    lock (_notificationLock)
    {
      tcsToSignal = _notificationTcs;
    }
    tcsToSignal.TrySetResult();
  }

  protected virtual void Dispose(bool disposing)
  {
    if (Interlocked.Exchange(ref _disposeState, 1) != 0)
      return;

    if (disposing)
    {
      // Wake all blocked subscribers so they can observe disposal and exit.
      // Must happen before FasterLog disposal so subscribers see IsDisposed
      // before any log access attempt.
      TaskCompletionSource tcsToSignal;
      lock (_notificationLock)
      {
        tcsToSignal = _notificationTcs;
      }
      tcsToSignal.TrySetResult();

      // Wait for any in-flight checkpoint/truncate operations to finish
      // before disposing the underlying log.
      lock (_subscriberLock)
      {
        _topic.Dispose();
      }
    }
  }

  public void Dispose()
  {
    Dispose(disposing: true);
    GC.SuppressFinalize(this);
  }

  private void ThrowIfDisposed()
  {
    ObjectDisposedException.ThrowIf(IsDisposed, this);
  }
}