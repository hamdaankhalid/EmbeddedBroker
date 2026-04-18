using FASTER.core;

namespace EmbeddedBroker;

public class EmbeddedBrokerPublisher : IDisposable, IEmbeddedBrokerPublisher
{
  private readonly FasterLog _log;
  private readonly EmbeddedBrokerTopic _topic;
  private int _disposeState; // 0 = active, 1 = disposed

  internal EmbeddedBrokerPublisher(EmbeddedBrokerTopic topic, FasterLog log)
  {
    _topic = topic;
    _log = log;
  }

  public void WriteBatch(byte[] message)
  {
    ThrowIfDisposed();
    if (_topic.IsCompleted)
      throw new InvalidOperationException("Cannot write to a completed topic.");
    _log.Enqueue(message);
  }

  public async Task NotifySubscribers()
  {
    ThrowIfDisposed();
    await _log.CommitAsync();
    await _topic.NotifySubscribers();
  }

  public void Dispose()
  {
    Interlocked.Exchange(ref _disposeState, 1);
  }

  private void ThrowIfDisposed()
  {
    ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeState) != 0, this);
    ObjectDisposedException.ThrowIf(_topic.IsDisposed, this);
  }
}
