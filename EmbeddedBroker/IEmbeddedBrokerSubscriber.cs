namespace EmbeddedBroker;

public interface IEmbeddedBrokerSubscriber
{
  void Checkpoint();
  void Dispose();
  Task<byte[]?> ReceiveMessageAsync(CancellationToken cancellationToken = default);
}
