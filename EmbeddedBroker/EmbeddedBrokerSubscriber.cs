using FASTER.core;

namespace EmbeddedBroker;

public class EmbeddedBrokerSubscriber : IDisposable, IEmbeddedBrokerSubscriber
{
  private readonly EmbeddedBrokerTopic _topic;
  private readonly FasterLogScanIterator _iterator;
  private long _lastCheckpointedOffset;
  private readonly int _subscriberId;
  private bool _disposed;

  internal EmbeddedBrokerSubscriber(EmbeddedBrokerTopic topic, FasterLogScanIterator iterator, int subscriberId)
  {
    _topic = topic;
    _iterator = iterator;
    _subscriberId = subscriberId;
    _lastCheckpointedOffset = iterator.BeginAddress;
  }

  public async Task<byte[]?> ReceiveMessageAsync(CancellationToken cancellationToken = default)
  {
    byte[] result;
    int length;
    long currentAddress;

    while (true)
    {
      // Capture the notification task BEFORE checking for data.
      // This prevents lost wakeups: if a publisher notifies between
      // GetNext and the await, we already hold the pre-notify task
      // which will complete immediately.
      var notificationTask = _topic.GetCurrentNotificationTask();

      if (_iterator.GetNext(out result, out length, out currentAddress))
      {
        _lastCheckpointedOffset = _iterator.CurrentAddress;
        return result;
      }

      if (_disposed || _topic.IsDisposed)
        return null;

      // Caller cancellation propagates as OperationCanceledException
      await notificationTask.WaitAsync(cancellationToken);
    }
  }

  public void Checkpoint()
  {
    _topic.CheckpointNotification(_subscriberId, _lastCheckpointedOffset);
  }

  public void Dispose()
  {
    if (!_disposed)
    {
      _disposed = true;
      _iterator?.Dispose();
      _topic.RemoveSubscriber(_subscriberId);
    }
  }
}
