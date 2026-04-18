using System.Collections.Concurrent;
using FASTER.core;

namespace EmbeddedBroker;

public class EmbeddedBroker : IDisposable, IEmbeddedBroker
{
  private readonly ConcurrentDictionary<string, EmbeddedBrokerTopic> _topics = new();
  private readonly string _dataPath;
  private int disposedValue; // 0 = active, 1 = disposed

  public string DataPath => _dataPath;

  public EmbeddedBroker(string dataPath = "./data")
  {
    _dataPath = dataPath;
    // Create the data directory if it doesn't exist
    Directory.CreateDirectory(_dataPath);
  }

  public IEmbeddedBrokerTopic CreateTopic(string topicName, long thresholdMillis, int thresholdBytes)
  {
    ObjectDisposedException.ThrowIf(Volatile.Read(ref disposedValue) != 0, this);
    var topicDirectory = Path.Combine(_dataPath, topicName);
    Directory.CreateDirectory(topicDirectory);
    
    // Create the log device in the topic's directory
    var logFilePath = Path.Combine(topicDirectory, $"{topicName}.log");
    
    var topic = new EmbeddedBrokerTopic(
      topicName,
      new FasterLog(
          new FasterLogSettings { LogDevice = Devices.CreateLogDevice(logFilePath), LogCommitPolicy = LogCommitPolicy.RateLimit(thresholdMillis, thresholdBytes) }
        )
      );
    if (!_topics.TryAdd(topicName, topic))
    {
      topic.Dispose();
      throw new InvalidOperationException($"Topic with name {topicName} already exists");
    }
    return topic;
  }

  public void RemoveTopic(string topicName)
  {
    ObjectDisposedException.ThrowIf(Volatile.Read(ref disposedValue) != 0, this);

    if (_topics.TryRemove(topicName, out var topic))
    {
      topic.Dispose();
      return;
    }
    throw new InvalidOperationException($"Topic with name {topicName} does not exist");
  }

  protected virtual void Dispose(bool disposing)
  {
    if (Interlocked.Exchange(ref disposedValue, 1) != 0)
      return;

    if (disposing)
    {
      // disposedValue is already 1, so no new CreateTopic/RemoveTopic can proceed.
      // Drain and dispose all topics.
      foreach (var topic in _topics.Values)
      {
        topic.Dispose();
      }
      _topics.Clear();
    }
  }

  public void Dispose()
  {
    Dispose(disposing: true);
    GC.SuppressFinalize(this);
  }
}