using System.Collections.Concurrent;
using FASTER.core;

namespace EmbeddedBroker;

public class EmbeddedBroker : IDisposable, IEmbeddedBroker
{
  private readonly ConcurrentDictionary<string, EmbeddedBrokerTopic> _topics = new();
  private readonly string _dataPath;
  private bool disposedValue;

  public string DataPath => _dataPath;

  public EmbeddedBroker(string dataPath = "./data")
  {
    _dataPath = dataPath;
    // Create the data directory if it doesn't exist
    Directory.CreateDirectory(_dataPath);
  }

  public IEmbeddedBrokerTopic CreateTopic(string topicName, long thresholdMillis, int thresholdBytes)
  {
    ObjectDisposedException.ThrowIf(disposedValue, this);

    // Create a dedicated directory for this topic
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
    ObjectDisposedException.ThrowIf(disposedValue, this);

    if (_topics.TryRemove(topicName, out var topic))
    {
      topic.Dispose();
      return;
    }
    throw new InvalidOperationException($"Topic with name {topicName} does not exist");
  }

  protected virtual void Dispose(bool disposing)
  {
    if (!disposedValue)
    {
      if (disposing)
      {
        // TODO: dispose managed state (managed objects)
        foreach (var topic in _topics.Values)
        {
          topic.Dispose();
        }
        _topics.Clear();
      }

      // TODO: free unmanaged resources (unmanaged objects) and override finalizer
      // TODO: set large fields to null
      disposedValue = true;
    }
  }

  // // TODO: override finalizer only if 'Dispose(bool disposing)' has code to free unmanaged resources
  // ~EmbeddedBroker()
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