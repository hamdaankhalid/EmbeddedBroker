namespace EmbeddedBroker;

public interface IEmbeddedBrokerTopic : IDisposable
{
  string Name { get; init; }
  bool IsCompleted { get; }

  IEmbeddedBrokerPublisher CreatePublisher();
  IEmbeddedBrokerSubscriber CreateSubscriber();

  /// <summary>
  /// Marks the topic as complete. No further writes are allowed.
  /// Subscribers will drain remaining messages, then ReceiveMessageAsync returns null.
  /// </summary>
  Task Complete();
}
