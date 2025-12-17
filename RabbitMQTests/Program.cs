// See https://aka.ms/new-console-template for more information
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using System.Net;
using System.Text;

var streamSystem = await StreamSystem.Create(
  new StreamSystemConfig
  {
      UserName = "guest",
      Password = "guest",
      Endpoints = new List<EndPoint>
      {
            new IPEndPoint(IPAddress.Loopback, 5552)
      }
  }
);

await streamSystem.CreateStream(new StreamSpec("hello-stream")
{
    MaxLengthBytes = 5_000_000_000
});

await streamSystem.CreateStream(new StreamSpec("stream-offset-tracking-dotnet")
{
    MaxLengthBytes = 5_000_000_000
});

//await SendMessage(streamSystem);
//await ReceiveMessage(streamSystem);

await SendManyMessages(streamSystem);
await ReceiveManyMessages(streamSystem);

Console.WriteLine("Consumer ativo. Pressione ENTER para sair.");
Console.ReadLine();

await streamSystem.Close();


async Task SendMessage(StreamSystem streamSystem)
{
    var producer = await Producer.Create(new ProducerConfig(streamSystem, "hello-stream"));
    await producer.Send(new Message(Encoding.UTF8.GetBytes($"Hello, World 2")));
    await producer.Close();
}

async Task ReceiveMessage(StreamSystem streamSystem)
{
    var consumer = await Consumer.Create(new ConsumerConfig(streamSystem, "hello-stream")
    {
        OffsetSpec = new OffsetTypeFirst(),
        MessageHandler = async (stream, _, _, message) =>
        {
            Console.WriteLine($"Stream: {stream} - " +
                $"Received message: {Encoding.UTF8.GetString(message.Data.Contents)}");

            await Task.CompletedTask;
        }
    });
}

async Task SendManyMessages(StreamSystem streamSystem)
{
    var messageCount = 100;
    var confirmedCde = new CountdownEvent(messageCount);
    var producer = await Producer.Create(new ProducerConfig(streamSystem, "stream-offset-tracking-dotnet")
    {
        ConfirmationHandler = async confirmation =>
        {
           if(confirmation.Status == ConfirmationStatus.Confirmed)
            {
                confirmedCde.Signal();
            }

            await Task.CompletedTask.ConfigureAwait(false);
        }
    });

    Console.WriteLine("Publishing {0} messages...", messageCount);

    for(int i = 0; i < messageCount; i++)
    {
        var body = i == messageCount - 1 ? "marker" : "hello";
        await producer.Send(new Message(Encoding.UTF8.GetBytes(body)));
    }

    confirmedCde.Wait();
    Console.WriteLine("Messages confirmed.");
    await producer.Close();
}
async Task ReceiveManyMessages(StreamSystem streamSystem)
{
    IOffsetType offsetSpecification = new OffsetTypeFirst();
    ulong initialValue = UInt64.MaxValue;
    ulong firstOffset = initialValue;
    ulong lastOffset = initialValue;
    var consumedCde = new CountdownEvent(1);
    var consumer = await Consumer.Create(new ConsumerConfig(streamSystem, "stream-offset-tracking-dotnet")
    {
        OffsetSpec = offsetSpecification,
        MessageHandler = async (_, consumer, context, message) =>
        {
            if (Interlocked.CompareExchange(ref firstOffset, context.Offset, initialValue) == initialValue)
            {
                Console.WriteLine("First message received");
            }

            if ("marker".Equals(Encoding.UTF8.GetString(message.Data.Contents)))
            {
                Interlocked.Exchange(ref lastOffset, context.Offset);
                await consumer.Close();
                consumedCde.Signal();
            }

            await Task.CompletedTask;
        }
    });

    Console.WriteLine("Started consuming");

    consumedCde.Wait();
    Console.WriteLine("Done consuming, first offset {0}, last offset {1}.", firstOffset, lastOffset);
}