using System;
using System.Threading.Tasks;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using Xunit;
using RabbitMQ.Client;

namespace Phyros.Configuration.EventBus.RabbitMq.Tests
{
    public class RabbitMqFixture : IAsyncLifetime
    {
        private readonly IContainer _rabbitMqContainer;
        public string HostName { get; private set; }
        public int Port { get; private set; }
        public string UserName { get; private set; } = "guest";
        public string Password { get; private set; } = "guest";

        public RabbitMqFixture()
        {
            _rabbitMqContainer = new ContainerBuilder()
                .WithImage("rabbitmq:3-management")
                .WithPortBinding(5672, true)
                .WithPortBinding(15672, true)
                .WithEnvironment("RABBITMQ_DEFAULT_USER", UserName)
                .WithEnvironment("RABBITMQ_DEFAULT_PASS", Password)
                .WithWaitStrategy(Wait.ForUnixContainer().UntilPortIsAvailable(5672))
                .Build();
        }

        public async Task InitializeAsync()
        {
            await _rabbitMqContainer.StartAsync();
            
            HostName = _rabbitMqContainer.Hostname;
            Port = _rabbitMqContainer.GetMappedPublicPort(5672);
        }

        public async Task DisposeAsync()
        {
            if (_rabbitMqContainer != null)
            {
                await _rabbitMqContainer.StopAsync();
                await _rabbitMqContainer.DisposeAsync();
            }
        }
        
        public IConnection CreateConnection()
        {
            var factory = new ConnectionFactory
            {
                HostName = HostName,
                Port = Port,
                UserName = UserName,
                Password = Password
            };
            
            return factory.CreateConnection();
        }
        
        public IModel CreateChannel()
        {
            var connection = CreateConnection();
            return connection.CreateModel();
        }
        
        public RabbitMqEventBusAdapter CreateAdapter()
        {
            return new RabbitMqEventBusAdapter(HostName, Port, UserName, Password);
        }
        
        public void SetupDeadLetterQueue(IModel channel)
        {
            const string deadLetterExchange = "phyros.dead-letter";
            const string deadLetterQueue = "phyros.dead-letter-queue";
            const string deadLetterRoutingKey = "#"; // Catch all routing keys
            
            // Declare the dead letter exchange
            channel.ExchangeDeclare(
                exchange: deadLetterExchange,
                type: ExchangeType.Topic,
                durable: true,
                autoDelete: false);
            
            // Declare the dead letter queue
            channel.QueueDeclare(
                queue: deadLetterQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null);
            
            // Bind the queue to the exchange
            channel.QueueBind(
                queue: deadLetterQueue,
                exchange: deadLetterExchange,
                routingKey: deadLetterRoutingKey);
            
            // Now declare the main exchange with dead letter configuration
            const string mainExchange = "phyros.configuration";
            
            // For setting up queues with dead letter exchange
            var arguments = new Dictionary<string, object>
            {
                {"x-dead-letter-exchange", deadLetterExchange}
            };
            
            // Redeclare the main queue with dead letter exchange
            channel.QueueDeclare(
                queue: "phyros.configuration.test-queue",
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: arguments);
            
            // Bind to the main exchange
            channel.QueueBind(
                queue: "phyros.configuration.test-queue",
                exchange: mainExchange,
                routingKey: "configuration.setting.#"); // Wildcard for both changed and deleted
        }
    }
}