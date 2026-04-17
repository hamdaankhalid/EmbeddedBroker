using FASTER.core;

namespace EmbeddedBroker;

public class EmbeddedBrokerPublisher : IEmbeddedBrokerPublisher
{
  private readonly FasterLog _log;
  private readonly EmbeddedBrokerTopic _topic;

  internal EmbeddedBrokerPublisher(EmbeddedBrokerTopic topic, FasterLog log)
  {
    _topic = topic;
    _log = log;
  }

  public void WriteBatch(byte[] message)
  {
    // Enqueue the message to the FasterLog
    _log.Enqueue(message);
  }

  public async Task NotifyReaders()
  {
    // Commit all pending writes - this makes them visible to all readers
    await _log.CommitAsync();

    // Explicitly wake up all waiting readers
    await _topic.NotifyAllReaders();
  }
}
