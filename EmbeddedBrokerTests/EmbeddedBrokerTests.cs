using System.Text;

namespace EmbeddedBrokerTests;

public class EmbeddedBrokerTests : IDisposable
{
    private readonly string _dataPath;
    private readonly EmbeddedBroker.EmbeddedBroker _broker;

    public EmbeddedBrokerTests()
    {
        _dataPath = Path.Combine(Path.GetTempPath(), $"broker-test-{Guid.NewGuid():N}");
        _broker = new EmbeddedBroker.EmbeddedBroker(_dataPath);
    }

    public void Dispose()
    {
        _broker.Dispose();
        if (Directory.Exists(_dataPath))
            Directory.Delete(_dataPath, recursive: true);
    }

    [Fact]
    public void CreateTopic_ReturnsTopic()
    {
        var topic = _broker.CreateTopic("test", 100, 1024);
        Assert.NotNull(topic);
    }

    [Fact]
    public void CreateTopic_DuplicateName_Throws()
    {
        _broker.CreateTopic("dup", 100, 1024);
        Assert.Throws<InvalidOperationException>(() => _broker.CreateTopic("dup", 100, 1024));
    }

    [Fact]
    public void RemoveTopic_ExistingTopic_Succeeds()
    {
        _broker.CreateTopic("rm", 100, 1024);
        _broker.RemoveTopic("rm");
    }

    [Fact]
    public void RemoveTopic_NonExistent_Throws()
    {
        Assert.Throws<InvalidOperationException>(() => _broker.RemoveTopic("nope"));
    }

    [Fact]
    public void CreateTopic_AfterDispose_Throws()
    {
        _broker.Dispose();
        Assert.Throws<ObjectDisposedException>(() => _broker.CreateTopic("t", 100, 1024));
    }

    [Fact]
    public void RemoveTopic_AfterDispose_Throws()
    {
        _broker.Dispose();
        Assert.Throws<ObjectDisposedException>(() => _broker.RemoveTopic("t"));
    }

    [Fact]
    public async Task PubSub_BasicFlow()
    {
        var topic = _broker.CreateTopic("basic", 100, 1024);
        var pub = topic.CreatePublisher();
        var sub = topic.CreateSubscriber();

        var payload = Encoding.UTF8.GetBytes("hello");
        pub.WriteBatch(payload);
        await pub.NotifySubscribers();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var received = await sub.ReceiveMessageAsync(cts.Token);

        Assert.NotNull(received);
        Assert.Equal("hello", Encoding.UTF8.GetString(received));

        pub.Dispose();
        sub.Dispose();
        topic.Dispose();
    }

    [Fact]
    public async Task MultipleSubscribers_EachGetsAllMessages()
    {
        var topic = _broker.CreateTopic("multi-sub", 100, 1024);
        var pub = topic.CreatePublisher();
        var sub1 = topic.CreateSubscriber();
        var sub2 = topic.CreateSubscriber();

        pub.WriteBatch(Encoding.UTF8.GetBytes("msg1"));
        pub.WriteBatch(Encoding.UTF8.GetBytes("msg2"));
        await pub.NotifySubscribers();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var s1m1 = await sub1.ReceiveMessageAsync(cts.Token);
        var s1m2 = await sub1.ReceiveMessageAsync(cts.Token);
        var s2m1 = await sub2.ReceiveMessageAsync(cts.Token);
        var s2m2 = await sub2.ReceiveMessageAsync(cts.Token);

        Assert.Equal("msg1", Encoding.UTF8.GetString(s1m1!));
        Assert.Equal("msg2", Encoding.UTF8.GetString(s1m2!));
        Assert.Equal("msg1", Encoding.UTF8.GetString(s2m1!));
        Assert.Equal("msg2", Encoding.UTF8.GetString(s2m2!));

        pub.Dispose();
        sub1.Dispose();
        sub2.Dispose();
        topic.Dispose();
    }

    [Fact]
    public async Task TopicDisposal_UnblocksSubscriber()
    {
        var topic = _broker.CreateTopic("dispose-unblock", 100, 1024);
        var sub = topic.CreateSubscriber();

        var receiveTask = Task.Run(async () =>
        {
            return await sub.ReceiveMessageAsync();
        });

        // Give subscriber time to start waiting
        await Task.Delay(200);
        topic.Dispose();

        var result = await receiveTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Null(result);

        sub.Dispose();
    }

    [Fact]
    public async Task CallerCancellation_ThrowsOCE()
    {
        var topic = _broker.CreateTopic("cancel", 100, 1024);
        var sub = topic.CreateSubscriber();

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            await sub.ReceiveMessageAsync(cts.Token);
        });

        sub.Dispose();
        topic.Dispose();
    }

    [Fact]
    public void Publisher_AfterDispose_Throws()
    {
        var topic = _broker.CreateTopic("pub-dispose", 100, 1024);
        var pub = topic.CreatePublisher();
        pub.Dispose();

        Assert.Throws<ObjectDisposedException>(() => pub.WriteBatch(new byte[] { 1 }));
    }

    [Fact]
    public void Topic_CreatePublisher_AfterDispose_Throws()
    {
        var topic = _broker.CreateTopic("topic-dispose-pub", 100, 1024);
        topic.Dispose();
        Assert.Throws<ObjectDisposedException>(() => topic.CreatePublisher());
    }

    [Fact]
    public void Topic_CreateSubscriber_AfterDispose_Throws()
    {
        var topic = _broker.CreateTopic("topic-dispose-sub", 100, 1024);
        topic.Dispose();
        Assert.Throws<ObjectDisposedException>(() => topic.CreateSubscriber());
    }

    [Fact]
    public async Task Checkpoint_DoesNotThrow()
    {
        var topic = _broker.CreateTopic("checkpoint", 100, 1024);
        var pub = topic.CreatePublisher();
        var sub = topic.CreateSubscriber();

        pub.WriteBatch(Encoding.UTF8.GetBytes("data"));
        await pub.NotifySubscribers();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await sub.ReceiveMessageAsync(cts.Token);
        sub.Checkpoint();

        pub.Dispose();
        sub.Dispose();
        topic.Dispose();
    }

    [Fact]
    public async Task ConcurrentPublishers_AllMessagesDelivered()
    {
        var topic = _broker.CreateTopic("concurrent-pub", 100, 4096);
        var sub = topic.CreateSubscriber();
        const int publisherCount = 3;
        const int messagesPerPublisher = 10;

        var publishTasks = Enumerable.Range(0, publisherCount).Select(async i =>
        {
            var pub = topic.CreatePublisher();
            for (int j = 0; j < messagesPerPublisher; j++)
            {
                pub.WriteBatch(Encoding.UTF8.GetBytes($"pub{i}-msg{j}"));
            }
            await pub.NotifySubscribers();
            pub.Dispose();
        });

        await Task.WhenAll(publishTasks);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var received = new List<string>();
        for (int i = 0; i < publisherCount * messagesPerPublisher; i++)
        {
            var msg = await sub.ReceiveMessageAsync(cts.Token);
            Assert.NotNull(msg);
            received.Add(Encoding.UTF8.GetString(msg));
        }

        Assert.Equal(publisherCount * messagesPerPublisher, received.Count);

        sub.Dispose();
        topic.Dispose();
    }

    [Fact]
    public async Task LostWakeup_PublishBetweenCheckAndWait()
    {
        // Regression test: publish happens between empty GetNext and await.
        // With the capture-before-check pattern, subscriber should still receive.
        var topic = _broker.CreateTopic("lost-wakeup", 100, 1024);
        var sub = topic.CreateSubscriber();

        // Start subscriber waiting (no messages yet)
        var receiveTask = sub.ReceiveMessageAsync();

        // Small delay to let subscriber enter wait
        await Task.Delay(100);

        // Publish exactly one message — no further publishes
        var pub = topic.CreatePublisher();
        pub.WriteBatch(Encoding.UTF8.GetBytes("only-message"));
        await pub.NotifySubscribers();

        var result = await receiveTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(result);
        Assert.Equal("only-message", Encoding.UTF8.GetString(result));

        pub.Dispose();
        sub.Dispose();
        topic.Dispose();
    }

    [Fact]
    public async Task SubscriberDispose_UnblocksPendingReceive()
    {
        var topic = _broker.CreateTopic("sub-dispose-unblock", 100, 1024);
        var sub = topic.CreateSubscriber();

        var receiveTask = Task.Run(async () => await sub.ReceiveMessageAsync());

        // Give subscriber time to start waiting
        await Task.Delay(200);

        // Disposing the subscriber itself should unblock the pending receive
        sub.Dispose();

        var result = await receiveTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Null(result);

        topic.Dispose();
    }

    [Fact]
    public void Publisher_WriteBatch_AfterTopicDispose_Throws()
    {
        var topic = _broker.CreateTopic("pub-topic-dispose", 100, 1024);
        var pub = topic.CreatePublisher();

        topic.Dispose();

        Assert.Throws<ObjectDisposedException>(() => pub.WriteBatch(new byte[] { 1 }));
        pub.Dispose();
    }

    [Fact]
    public async Task Publisher_NotifyReaders_AfterTopicDispose_Throws()
    {
        var topic = _broker.CreateTopic("pub-notify-topic-dispose", 100, 1024);
        var pub = topic.CreatePublisher();

        topic.Dispose();

        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await pub.NotifySubscribers());
        pub.Dispose();
    }

    [Fact]
    public async Task SpuriousNotify_SubscriberContinuesReceiving()
    {
        var topic = _broker.CreateTopic("spurious-notify", 100, 1024);
        var pub = topic.CreatePublisher();
        var sub = topic.CreateSubscriber();

        // Notify with no data — subscriber should survive the spurious wakeup
        await pub.NotifySubscribers();
        await pub.NotifySubscribers();

        // Now publish a real message
        pub.WriteBatch(Encoding.UTF8.GetBytes("after-spurious"));
        await pub.NotifySubscribers();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var msg = await sub.ReceiveMessageAsync(cts.Token);

        Assert.NotNull(msg);
        Assert.Equal("after-spurious", Encoding.UTF8.GetString(msg));

        pub.Dispose();
        sub.Dispose();
        topic.Dispose();
    }

    [Fact]
    public async Task Complete_SubscriberDrainsAndGetsNull()
    {
        var topic = _broker.CreateTopic("complete-drain", 100, 1024);
        var pub = topic.CreatePublisher();
        var sub = topic.CreateSubscriber();

        pub.WriteBatch(Encoding.UTF8.GetBytes("msg1"));
        pub.WriteBatch(Encoding.UTF8.GetBytes("msg2"));
        await pub.NotifySubscribers();

        // Complete the topic — no more writes
        await topic.Complete();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        // Subscriber should drain both messages
        var m1 = await sub.ReceiveMessageAsync(cts.Token);
        var m2 = await sub.ReceiveMessageAsync(cts.Token);
        Assert.Equal("msg1", Encoding.UTF8.GetString(m1!));
        Assert.Equal("msg2", Encoding.UTF8.GetString(m2!));

        // Then get null (end-of-stream)
        var m3 = await sub.ReceiveMessageAsync(cts.Token);
        Assert.Null(m3);

        pub.Dispose();
        sub.Dispose();
        topic.Dispose();
    }

    [Fact]
    public async Task Complete_WriteBatchAfterComplete_Throws()
    {
        var topic = _broker.CreateTopic("complete-no-write", 100, 1024);
        var pub = topic.CreatePublisher();

        await topic.Complete();

        Assert.Throws<InvalidOperationException>(() => pub.WriteBatch(new byte[] { 1 }));

        pub.Dispose();
        topic.Dispose();
    }

    [Fact]
    public async Task Complete_UnblocksWaitingSubscriber()
    {
        var topic = _broker.CreateTopic("complete-unblock", 100, 1024);
        var sub = topic.CreateSubscriber();

        // Subscriber starts waiting with no data
        var receiveTask = Task.Run(async () => await sub.ReceiveMessageAsync());

        await Task.Delay(200);

        // Complete with no messages — subscriber should return null
        await topic.Complete();

        var result = await receiveTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Null(result);

        sub.Dispose();
        topic.Dispose();
    }

    [Fact]
    public async Task Complete_MultipleSubscribers_AllDrainAndComplete()
    {
        var topic = _broker.CreateTopic("complete-multi", 100, 1024);
        var pub = topic.CreatePublisher();
        var sub1 = topic.CreateSubscriber();
        var sub2 = topic.CreateSubscriber();

        pub.WriteBatch(Encoding.UTF8.GetBytes("shared"));
        await pub.NotifySubscribers();
        await topic.Complete();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        // Both subscribers get the message, then null
        Assert.Equal("shared", Encoding.UTF8.GetString((await sub1.ReceiveMessageAsync(cts.Token))!));
        Assert.Null(await sub1.ReceiveMessageAsync(cts.Token));

        Assert.Equal("shared", Encoding.UTF8.GetString((await sub2.ReceiveMessageAsync(cts.Token))!));
        Assert.Null(await sub2.ReceiveMessageAsync(cts.Token));

        pub.Dispose();
        sub1.Dispose();
        sub2.Dispose();
        topic.Dispose();
    }
}
