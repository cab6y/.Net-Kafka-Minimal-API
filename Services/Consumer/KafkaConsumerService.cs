using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace Kafka.Minimal.API.Services.Consumer
{
    public class KafkaConsumerService : BackgroundService
    {
        private readonly IConsumer<string, string> _consumer;
        private readonly string _topic;
        private readonly string _bootstrapServers;
        private readonly ILogger<KafkaConsumerService> _logger;

        public KafkaConsumerService(
            IConfiguration configuration,
            ILogger<KafkaConsumerService> logger)
        {
            _logger = logger;
            _bootstrapServers = configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

            var config = new ConsumerConfig
            {
                BootstrapServers = _bootstrapServers,
                GroupId = configuration["Kafka:GroupId"] ?? "my-consumer-group",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false,
                AllowAutoCreateTopics = true // Topic'in otomatik oluşmasına izin ver
            };

            _consumer = new ConsumerBuilder<string, string>(config).Build();
            _topic = configuration["Kafka:Topic"] ?? "test-topic";
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            // Topic'in var olup olmadığını kontrol et ve gerekirse oluştur
            await EnsureTopicExistsAsync(stoppingToken);

            // Consumer'ı başlat
            await Task.Run(() => StartConsuming(stoppingToken), stoppingToken);
        }

        private async Task EnsureTopicExistsAsync(CancellationToken cancellationToken)
        {
            try
            {
                using var adminClient = new AdminClientBuilder(new AdminClientConfig
                {
                    BootstrapServers = _bootstrapServers
                }).Build();

                var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(10));
                var topicExists = metadata.Topics.Any(t => t.Topic == _topic);

                if (!topicExists)
                {
                    _logger.LogWarning($"Topic '{_topic}' bulunamadı. Oluşturuluyor...");

                    await adminClient.CreateTopicsAsync(new[]
                    {
                        new TopicSpecification
                        {
                            Name = _topic,
                            NumPartitions = 3,
                            ReplicationFactor = 1
                        }
                    });

                    _logger.LogInformation($"Topic '{_topic}' başarıyla oluşturuldu.");

                    // Topic'in tamamen oluşması için kısa bir bekleme
                    await Task.Delay(2000, cancellationToken);
                }
                else
                {
                    _logger.LogInformation($"Topic '{_topic}' zaten mevcut.");
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, $"Topic kontrolü/oluşturma hatası. Consumer yine de başlatılacak: {ex.Message}");
            }
        }

        private void StartConsuming(CancellationToken cancellationToken)
        {
            _consumer.Subscribe(_topic);
            _logger.LogInformation($"Kafka Consumer başlatıldı. Topic: {_topic}");

            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    try
                    {
                        var consumeResult = _consumer.Consume(TimeSpan.FromSeconds(1));

                        if (consumeResult?.Message != null)
                        {
                            _logger.LogInformation(
                                "Mesaj alındı - Key: {Key}, Value: {Value}, Partition: {Partition}, Offset: {Offset}",
                                consumeResult.Message.Key,
                                consumeResult.Message.Value,
                                consumeResult.Partition.Value,
                                consumeResult.Offset.Value);

                            Console.WriteLine("Mesaj alındı - Key: {Key}, Value: {Value}, Partition: {Partition}, Offset: {Offset}"+
                                consumeResult.Message.Key+
                                consumeResult.Message.Value+
                                consumeResult.Partition.Value+
                                consumeResult.Offset.Value);

                            ProcessMessage(consumeResult.Message);
                            _consumer.Commit(consumeResult);
                        }
                    }
                    catch (ConsumeException ex) when (ex.Error.Code == ErrorCode.UnknownTopicOrPart)
                    {
                        _logger.LogWarning("Topic henüz mevcut değil, bekleniyor...");
                        Task.Delay(5000, cancellationToken).Wait(cancellationToken);
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogError(ex, "Kafka consume hatası: {Reason}", ex.Error.Reason);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("Kafka Consumer durduruluyor...");
            }
            finally
            {
                _consumer.Close();
                _logger.LogInformation("Kafka Consumer kapatıldı.");
            }
        }

        private void ProcessMessage(Message<string, string> message)
        {
            _logger.LogInformation("Mesaj işleniyor: {Value}", message.Value);
        }

        public override void Dispose()
        {
            _consumer?.Dispose();
            base.Dispose();
        }
    }
}