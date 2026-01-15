using Kafka.Minimal.API.Services.Consumer;
using Kafka.Minimal.API.Services.Producer;
using Microsoft.OpenApi;

var builder = WebApplication.CreateBuilder(args);

// 1. ADIM: CORS Servisini ekleyin
builder.Services.AddCors(options =>
{
    options.AddPolicy("AllowAll",
        builder =>
        {
            builder.AllowAnyOrigin()
                   .AllowAnyMethod()
                   .AllowAnyHeader();
        });
});

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new OpenApiInfo
    {
        Version = "v1",
        Title = "Kafka Minimal API",
        Description = "Kafka Producer ve Consumer API"
    });
});

// Kafka servisleri
builder.Services.AddSingleton<IKafkaProducer, KafkaProducer>();
builder.Services.AddHostedService<KafkaConsumerService>(); // Debug yaparken Consumer'ý kapatabilirsiniz, loglarý karýþtýrmasýn.

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI(options =>
    {
        options.SwaggerEndpoint("/swagger/v1/swagger.json", "Kafka API v1");
        options.RoutePrefix = string.Empty; // Swagger'ý ana ekranda aç
    });
}

// 2. ADIM: CORS Middleware'ini kullan (UseHttpsRedirection'dan ÖNCE olmalý)
app.UseCors("AllowAll");

// 3. ADIM: Geliþtirme ortamýnda SSL hatasý almamak için bu satýrý geçici olarak kapatýn
// app.UseHttpsRedirection(); 

app.UseAuthorization();

app.MapPost("/api/kafka/send", async (IKafkaProducer producer, SendMessageRequest request) =>
{
    try
    {
        // Topic adýný Docker'daki ile ayný yaptýðýnýzdan emin olun
        var topicName = "test-topic";

        await producer.SendMessageAsync(
            topicName,
            request.Key ?? Guid.NewGuid().ToString(),
            request.Message
        );

        return Results.Ok(new
        {
            Status = "Success",
            Message = "Mesaj baþarýyla Kafka'ya iletildi",
            Topic = topicName,
            Key = request.Key
        });
    }
    catch (Exception ex)
    {
        // Hata detayýný görmek için konsola da yazdýralým
        Console.WriteLine($"Kafka Hatasý: {ex.Message}");

        return Results.BadRequest(new
        {
            Status = "Error",
            Message = ex.Message,
            InnerException = ex.InnerException?.Message
        });
    }
})
.WithName("SendMessage")
.WithTags("Kafka")
.WithOpenApi();

app.Run();

public record SendMessageRequest(string? Topic, string? Key, string Message);