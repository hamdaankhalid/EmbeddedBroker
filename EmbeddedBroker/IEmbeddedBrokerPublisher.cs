namespace EmbeddedBroker;

public interface IEmbeddedBrokerPublisher : IDisposable
{
  Task NotifyReaders();
  void WriteBatch(byte[] message);
}
