namespace EmbeddedBroker;

public interface IEmbeddedBroker : IDisposable
{
  string DataPath { get; }
  IEmbeddedBrokerTopic CreateTopic(string topicName, long thresholdMillis, int thresholdBytes);
  void RemoveTopic(string topicName);
}
