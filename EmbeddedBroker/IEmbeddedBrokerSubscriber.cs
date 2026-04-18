namespace EmbeddedBroker;

public interface IEmbeddedBrokerSubscriber : IDisposable
{
  void Checkpoint();
  Task<byte[]?> ReceiveMessageAsync(CancellationToken cancellationToken = default);
}
