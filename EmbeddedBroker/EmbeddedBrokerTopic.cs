using FASTER.core;

namespace EmbeddedBroker;

public class EmbeddedBrokerTopic : IDisposable, IEmbeddedBrokerTopic
{
  public string Name { get; init; }

  private readonly FasterLog _topic;
  private readonly object _subscriberLock = new();
  private readonly Dictionary<int, long> _subscriberCheckpoints = new();
  private int _nextSubscriberId = 0;

  // Notification mechanism - readers only wake when NotifyReaders() is called
  private TaskCompletionSource _notificationTcs = new();
  private readonly object _notificationLock = new();

  private long _lastSafeCheckpointedOffset;
  private bool disposedValue;

  public EmbeddedBrokerTopic(string name, FasterLog topic)
  {
    Name = name;
    _topic = topic;
    _lastSafeCheckpointedOffset = topic.BeginAddress;
  }

  public EmbeddedBrokerSubscriber CreateSubscriber()
  {
    // Each subscriber gets its own independent iterator starting from current tail
    // This ensures we only read initialized pages and see new messages going forward
    var startAddress = _topic.TailAddress;
    var iterator = _topic.Scan(startAddress, long.MaxValue);

    int subscriberId;
    lock (_subscriberLock)
    {
      subscriberId = _nextSubscriberId++;
      _subscriberCheckpoints[subscriberId] = startAddress;
    }

    return new EmbeddedBrokerSubscriber(this, iterator, subscriberId);
  }

  public EmbeddedBrokerPublisher CreatePublisher()
  {
    return new EmbeddedBrokerPublisher(this, _topic);
  }

  // Each time a subscriber checkpoints
  // the topic can update the last safe checkpointed offset which is the minimum of all subscribers checkpointed offsets
  internal void CheckpointNotification(int subscriberId, long offset)
  {
    lock (_subscriberLock)
    {
      if (_subscriberCheckpoints.ContainsKey(subscriberId))
      {
        _subscriberCheckpoints[subscriberId] = offset;
      }

      // Calculate the minimum checkpoint across all active subscribers
      if (_subscriberCheckpoints.Count > 0)
      {
        _lastSafeCheckpointedOffset = _subscriberCheckpoints.Values.Min();

        // Truncate the log up to the safe offset to reclaim disk space
        _topic.TruncateUntil(_lastSafeCheckpointedOffset);
      }
    }
  }

  internal void RemoveSubscriber(int subscriberId)
  {
    lock (_subscriberLock)
    {
      _subscriberCheckpoints.Remove(subscriberId);

      // Recalculate safe checkpoint after subscriber removal
      if (_subscriberCheckpoints.Count > 0)
      {
        _lastSafeCheckpointedOffset = _subscriberCheckpoints.Values.Min();
        _topic.TruncateUntil(_lastSafeCheckpointedOffset);
      }
    }
  }

  internal async Task WaitForNotificationAsync(CancellationToken cancellationToken)
  {
    Task waitTask;
    lock (_notificationLock)
    {
      waitTask = _notificationTcs.Task;
    }

    // Wait for the notification with cancellation support
    await waitTask.WaitAsync(cancellationToken);
  }

  internal Task NotifyAllReaders()
  {
    TaskCompletionSource tcsToSignal;
    lock (_notificationLock)
    {
      tcsToSignal = _notificationTcs;
      // Create a new TCS for the next notification cycle
      _notificationTcs = new TaskCompletionSource();
    }

    // Wake up all waiting readers
    tcsToSignal.TrySetResult();
    return Task.CompletedTask;
  }

  protected virtual void Dispose(bool disposing)
  {
    if (!disposedValue)
    {
      if (disposing)
      {
        // Dispose managed state (managed objects)
        _topic.Dispose();
      }

      // TODO: free unmanaged resources (unmanaged objects) and override finalizer
      // TODO: set large fields to null
      disposedValue = true;
    }
  }

  // // TODO: override finalizer only if 'Dispose(bool disposing)' has code to free unmanaged resources
  // ~EmbeddedBrokerTopic()
  // {
  //     // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
  //     Dispose(disposing: false);
  // }

  public void Dispose()
  {
    // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
    Dispose(disposing: true);
    GC.SuppressFinalize(this);
  }
}