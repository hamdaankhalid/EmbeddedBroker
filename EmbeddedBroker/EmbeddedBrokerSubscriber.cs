using FASTER.core;

namespace EmbeddedBroker;

public class EmbeddedBrokerSubscriber : IDisposable, IEmbeddedBrokerSubscriber
{
  private readonly EmbeddedBrokerTopic _topic;
  private readonly FasterLogScanIterator _iterator;
  private long _lastCheckpointedOffset;
  private readonly int _subscriberId;
  private readonly CancellationTokenSource _disposalCts = new();
  private int _disposeState; // 0 = active, 1 = disposed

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

    // Link caller cancellation with our disposal token so either can unblock the wait.
    using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
      cancellationToken, _disposalCts.Token);

    while (true)
    {
      if (Volatile.Read(ref _disposeState) != 0 || _topic.IsDisposed)
        return null;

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

      // No more data available. If the topic is completed, all messages
      // have been drained — signal end-of-stream.
      if (_topic.IsCompleted)
        return null;

      if (Volatile.Read(ref _disposeState) != 0 || _topic.IsDisposed)
        return null;

      try
      {
        // Caller cancellation propagates as OperationCanceledException.
        // Subscriber/topic disposal wakes us via _disposalCts or the TCS signal,
        // and we'll return null on the next loop iteration.
        await notificationTask.WaitAsync(linkedCts.Token);
      }
      catch (OperationCanceledException) when (_disposalCts.IsCancellationRequested)
      {
        // Subscriber was disposed — return null (end-of-stream)
        return null;
      }
      // If the caller's token was cancelled, the OCE propagates out naturally.
    }
  }

  public void Checkpoint()
  {
    _topic.CheckpointNotification(_subscriberId, _lastCheckpointedOffset);
  }

  public void Dispose()
  {
    if (Interlocked.Exchange(ref _disposeState, 1) != 0)
      return;

    // Cancel any pending ReceiveMessageAsync calls
    _disposalCts.Cancel();
    _disposalCts.Dispose();

    _iterator?.Dispose();
    _topic.RemoveSubscriber(_subscriberId);
  }
}
