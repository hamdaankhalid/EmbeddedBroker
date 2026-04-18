namespace EmbeddedBroker;

public interface IEmbeddedBrokerPublisher : IDisposable
{
  Task NotifySubscribers();
  void WriteBatch(byte[] message);
}
