using Confluent.Kafka;

namespace Kafka.Minimal.API.Services.Producer
{
    public interface IKafkaProducer
    {
        Task SendMessageAsync(string topic, string key, string message);
    }

    public class KafkaProducer : IKafkaProducer, IDisposable
    {
        private readonly IProducer<string, string> producer;
        private readonly ILogger<KafkaProducer> logger;

        public KafkaProducer(IConfiguration configuration, ILogger<KafkaProducer> logger)
        {
            this.logger = logger;

            var config = new ProducerConfig
            {
                BootstrapServers = configuration["Kafka:BootstrapServers"] ?? "localhost:9092",
                ClientId = "my-producer-client"
            };

            producer = new ProducerBuilder<string, string>(config).Build();
        }

        public async Task SendMessageAsync(string topic, string key, string message)
        {
            try
            {
                var result = await producer.ProduceAsync(topic,
                    new Message<string, string>
                    {
                        Key = key,
                        Value = message
                    });

                logger.LogInformation($"Mesaj gönderildi: {result.Topic}/{result.Partition} @ {result.Offset}");
            }
            catch (ProduceException<string, string> ex)
            {
                logger.LogError($"Producer hatası: {ex.Error.Reason}");
                throw;
            }
        }

        public void Dispose()
        {
            producer?.Flush(TimeSpan.FromSeconds(10));
            producer?.Dispose();
        }
    }
}