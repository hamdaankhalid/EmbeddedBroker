namespace EmbeddedBroker;

public interface IEmbeddedBrokerTopic
{
  string Name { get; init; }

  EmbeddedBrokerPublisher CreatePublisher();
  EmbeddedBrokerSubscriber CreateSubscriber();
  void Dispose();
}
