namespace EmbeddedBroker;

public interface IEmbeddedBrokerPublisher
{
  Task NotifyReaders();
  void WriteBatch(byte[] message);
}
