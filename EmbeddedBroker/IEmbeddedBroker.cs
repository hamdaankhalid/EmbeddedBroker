namespace EmbeddedBroker;

public interface IEmbeddedBroker
{
  string DataPath { get; }
  EmbeddedBrokerTopic CreateTopic(string topicName, long thresholdMillis, int thresholdBytes);
  void Dispose();
  EmbeddedBrokerTopic RemoveTopic(string topicName);
}
