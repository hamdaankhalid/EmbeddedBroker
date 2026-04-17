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
    // Try to get next entry from the log
    byte[] result;
    int length;
    long currentAddress;

    while (!_iterator.GetNext(out result, out length, out currentAddress))
    {
      if (_disposed) return null;

      // Wait for explicit notification from publisher via NotifyReaders()
      // Not relying on FasterLog's automatic commit notifications
      await _topic.WaitForNotificationAsync(cancellationToken);
    }

    // Update our position
    _lastCheckpointedOffset = _iterator.CurrentAddress;
    return result;
  }

  public void Checkpoint()
  {
    // checkpoint lets a subscriber remember that it has processed the log till this point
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
