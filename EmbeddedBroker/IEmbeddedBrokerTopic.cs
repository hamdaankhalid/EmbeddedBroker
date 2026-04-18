namespace EmbeddedBroker;

public interface IEmbeddedBrokerTopic : IDisposable
{
  string Name { get; init; }

  IEmbeddedBrokerPublisher CreatePublisher();
  IEmbeddedBrokerSubscriber CreateSubscriber();
}
