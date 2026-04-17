using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using EmbeddedBroker;

namespace EmbeddedBrokerSample
{
    public class Program
    {
        // ===== Configuration =====
        private const int NUM_TOPICS = 5;
        private const int MESSAGE_SIZE_BYTES = 1024 * 1024; // 1MB
        private const int MESSAGES_PER_TOPIC = 1_000_000;
        private const int MIN_SUBSCRIBERS_PER_TOPIC = 1;
        private const int MAX_SUBSCRIBERS_PER_TOPIC = 3;
        private const int CHECKPOINT_INTERVAL = 10; // Checkpoint every N messages
        private const int STATS_INTERVAL_MS = 2000; // Print stats every 2 seconds
        private const string DATA_PATH = "./broker-data"; // Data directory for all topics
        
        public static async Task Main(string[] args)
        {
            Console.WriteLine("=== EmbeddedBroker Stress Test ===");
            Console.WriteLine($"Data Path: {DATA_PATH}");
            Console.WriteLine($"Topics: {NUM_TOPICS}");
            Console.WriteLine($"Message Size: {MESSAGE_SIZE_BYTES / 1024.0:F2} KB");
            Console.WriteLine($"Messages per Topic: {MESSAGES_PER_TOPIC}");
            Console.WriteLine($"Subscribers per Topic: {MIN_SUBSCRIBERS_PER_TOPIC}-{MAX_SUBSCRIBERS_PER_TOPIC}");
            Console.WriteLine();

            // Create the broker with custom data path
            using var broker = new EmbeddedBroker.EmbeddedBroker(DATA_PATH);
            var cancellationSource = new CancellationTokenSource();
            var random = new Random();
            
            // Track statistics
            var topicStats = new ConcurrentDictionary<string, TopicStats>();
            var allTasks = new List<Task>();
            
            // Start statistics reporter
            var statsTask = Task.Run(async () =>
            {
                while (!cancellationSource.Token.IsCancellationRequested)
                {
                    await Task.Delay(STATS_INTERVAL_MS, cancellationSource.Token);
                    PrintStatistics(topicStats);
                }
            });
            allTasks.Add(statsTask);
            
            // Create and start all topics
            for (int topicIndex = 0; topicIndex < NUM_TOPICS; topicIndex++)
            {
                var topicName = $"topic-{topicIndex}";
                var stats = new TopicStats(topicName);
                topicStats[topicName] = stats;
                
                // Create topic with reasonable commit thresholds
                var topic = broker.CreateTopic(
                    topicName,
                    thresholdMillis: 100,
                    thresholdBytes: MESSAGE_SIZE_BYTES * 5
                );
                
                // Determine number of subscribers for this topic
                var numSubscribers = random.Next(MIN_SUBSCRIBERS_PER_TOPIC, MAX_SUBSCRIBERS_PER_TOPIC + 1);
                
                // Create publisher task
                var publisherTask = CreatePublisherTask(
                    topic,
                    topicName,
                    stats,
                    cancellationSource.Token
                );
                allTasks.Add(publisherTask);
                
                // Create subscriber tasks
                for (int subIndex = 0; subIndex < numSubscribers; subIndex++)
                {
                    var subscriberTask = CreateSubscriberTask(
                        topic,
                        topicName,
                        subIndex,
                        stats,
                        cancellationSource.Token
                    );
                    allTasks.Add(subscriberTask);
                }
                
                Console.WriteLine($"Started {topicName} with 1 publisher and {numSubscribers} subscriber(s)");
            }
            
            Console.WriteLine("\nAll topics started. Press Ctrl+C to stop...\n");
            
            // Wait for all publisher tasks to complete (subscribers run until cancellation)
            var publisherTasks = allTasks.Where((t, i) => i > 0 && (i - 1) % (MAX_SUBSCRIBERS_PER_TOPIC + 1) == 0).ToList();
            await Task.WhenAll(publisherTasks);
            
            // Give subscribers a moment to catch up
            await Task.Delay(2000);
            
            // Cancel remaining tasks
            cancellationSource.Cancel();
            
            // Print final statistics
            Console.WriteLine("\n=== Final Statistics ===");
            PrintStatistics(topicStats);
            
            Console.WriteLine("\nStress test completed!");
        }
        
        private static async Task CreatePublisherTask(
            EmbeddedBrokerTopic topic,
            string topicName,
            TopicStats stats,
            CancellationToken cancellationToken)
        {
            var publisher = topic.CreatePublisher();
            var message = new byte[MESSAGE_SIZE_BYTES];
            var random = new Random();
            random.NextBytes(message); // Fill with random data
            
            var sw = Stopwatch.StartNew();
            var lastNotifyTime = Stopwatch.StartNew();
            var messagesSinceLastNotify = 0;
            const int NOTIFY_MESSAGE_THRESHOLD = 100;
            const int NOTIFY_TIME_THRESHOLD_MS = 30000; // 30 seconds
            
            for (int i = 0; i < MESSAGES_PER_TOPIC && !cancellationToken.IsCancellationRequested; i++)
            {
                publisher.WriteBatch(message);
                stats.RecordWrite(MESSAGE_SIZE_BYTES);
                messagesSinceLastNotify++;
                
                // Notify if we've written 100 messages OR 30 seconds have elapsed
                if (messagesSinceLastNotify >= NOTIFY_MESSAGE_THRESHOLD || 
                    lastNotifyTime.ElapsedMilliseconds >= NOTIFY_TIME_THRESHOLD_MS)
                {
                    await publisher.NotifyReaders();
                    messagesSinceLastNotify = 0;
                    lastNotifyTime.Restart();
                }
            }
            
            // Final notification for any remaining messages
            if (messagesSinceLastNotify > 0)
            {
                await publisher.NotifyReaders();
            }
            
            sw.Stop();
            stats.MarkPublisherComplete(sw.Elapsed);
        }
        
        private static async Task CreateSubscriberTask(
            EmbeddedBrokerTopic topic,
            string topicName,
            int subscriberIndex,
            TopicStats stats,
            CancellationToken cancellationToken)
        {
            var subscriber = topic.CreateSubscriber();
            var messageCount = 0;
            
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var message = await subscriber.ReceiveMessageAsync(cancellationToken);
                    if (message != null)
                    {
                        messageCount++;
                        stats.RecordRead(message.Length);
                        
                        // Checkpoint periodically
                        if (messageCount % CHECKPOINT_INTERVAL == 0)
                        {
                            subscriber.Checkpoint();
                        }
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // Expected on cancellation
            }
            finally
            {
                // Final checkpoint
                subscriber.Checkpoint();
                subscriber.Dispose();
            }
        }
        
        private static void PrintStatistics(ConcurrentDictionary<string, TopicStats> topicStats)
        {
            Console.WriteLine($"\n[{DateTime.Now:HH:mm:ss}] === Statistics ===");
            
            long totalWrittenBytes = 0;
            long totalReadBytes = 0;
            double totalWriteMBps = 0;
            double totalReadMBps = 0;
            
            foreach (var kvp in topicStats.OrderBy(k => k.Key))
            {
                var stats = kvp.Value;
                var writeMBps = stats.GetWriteThroughputMBps();
                var readMBps = stats.GetReadThroughputMBps();
                
                Console.WriteLine($"  {kvp.Key}:");
                Console.WriteLine($"    Written: {stats.MessagesWritten} msgs ({stats.BytesWritten / (1024.0 * 1024.0):F2} MB) @ {writeMBps:F2} MB/s");
                Console.WriteLine($"    Read:    {stats.MessagesRead} msgs ({stats.BytesRead / (1024.0 * 1024.0):F2} MB) @ {readMBps:F2} MB/s");
                
                totalWrittenBytes += stats.BytesWritten;
                totalReadBytes += stats.BytesRead;
                totalWriteMBps += writeMBps;
                totalReadMBps += readMBps;
            }
            
            Console.WriteLine($"  TOTAL:");
            Console.WriteLine($"    Written: {totalWrittenBytes / (1024.0 * 1024.0):F2} MB @ {totalWriteMBps:F2} MB/s");
            Console.WriteLine($"    Read:    {totalReadBytes / (1024.0 * 1024.0):F2} MB @ {totalReadMBps:F2} MB/s");
        }
    }
    
    public class TopicStats
    {
        public string TopicName { get; }
        public long MessagesWritten => _messagesWritten;
        public long MessagesRead => _messagesRead;
        public long BytesWritten => _bytesWritten;
        public long BytesRead => _bytesRead;
        
        private long _messagesWritten;
        private long _messagesRead;
        private long _bytesWritten;
        private long _bytesRead;
        private readonly Stopwatch _writeStopwatch = Stopwatch.StartNew();
        private readonly Stopwatch _readStopwatch = Stopwatch.StartNew();
        private TimeSpan? _publisherDuration;
        
        public TopicStats(string topicName)
        {
            TopicName = topicName;
        }
        
        public void RecordWrite(long bytes)
        {
            Interlocked.Increment(ref _messagesWritten);
            Interlocked.Add(ref _bytesWritten, bytes);
        }
        
        public void RecordRead(long bytes)
        {
            Interlocked.Increment(ref _messagesRead);
            Interlocked.Add(ref _bytesRead, bytes);
        }
        
        public void MarkPublisherComplete(TimeSpan duration)
        {
            _publisherDuration = duration;
        }
        
        public double GetWriteThroughputMBps()
        {
            var duration = _publisherDuration ?? _writeStopwatch.Elapsed;
            if (duration.TotalSeconds == 0) return 0;
            return (_bytesWritten / (1024.0 * 1024.0)) / duration.TotalSeconds;
        }
        
        public double GetReadThroughputMBps()
        {
            var duration = _readStopwatch.Elapsed;
            if (duration.TotalSeconds == 0) return 0;
            return (_bytesRead / (1024.0 * 1024.0)) / duration.TotalSeconds;
        }
    }
}
