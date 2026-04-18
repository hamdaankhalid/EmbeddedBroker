using FASTER.core;

namespace EmbeddedBroker;

public class EmbeddedBrokerPublisher : IDisposable, IEmbeddedBrokerPublisher
{
  private readonly FasterLog _log;
  private readonly EmbeddedBrokerTopic _topic;
  private bool _disposed;

  internal EmbeddedBrokerPublisher(EmbeddedBrokerTopic topic, FasterLog log)
  {
    _topic = topic;
    _log = log;
  }

  public void WriteBatch(byte[] message)
  {
    ObjectDisposedException.ThrowIf(_disposed, this);
    _log.Enqueue(message);
  }

  public async Task NotifyReaders()
  {
    ObjectDisposedException.ThrowIf(_disposed, this);
    await _log.CommitAsync();
    await _topic.NotifyAllReaders();
  }

  public void Dispose()
  {
    _disposed = true;
  }
}
