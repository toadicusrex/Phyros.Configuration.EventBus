using System;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Phyros.Configuration.EventBus.EventModels;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Phyros.Configuration.EventBus.RabbitMq
{
	public class RabbitMqEventBusAdapter : IConfigurationEventPublisher, IConfigurationEventSubscriber, IDisposable
	{
		private readonly string _exchangeName = "phyros.configuration";
		private readonly string _configChangedRoutingKey = "configuration.setting.changed";
		private readonly string _configDeletedRoutingKey = "configuration.setting.deleted";

		private readonly IConnection _connection;
		private readonly IModel _channel;
		private readonly string _queueName;

		public RabbitMqEventBusAdapter(string hostName = "localhost", int port = 5672,
				string userName = "guest", string password = "guest")
		{
			var factory = new ConnectionFactory
			{
				HostName = hostName,	
				Port = port,
				UserName = userName,
				Password = password
			};

			_connection = factory.CreateConnection();
			_channel = _connection.CreateModel();

			// Declare exchange
			_channel.ExchangeDeclare(exchange: _exchangeName, type: ExchangeType.Topic, durable: true);

			// Declare queue with a generated name
			_queueName = _channel.QueueDeclare().QueueName;
		}

		public Task PublishAsync(ConfigurationSettingChanged eventMessage)
		{
			// Implementation with console output
			Console.WriteLine($"Publishing ConfigurationSettingChanged: Key={eventMessage.Key}, OU={eventMessage.OrganizationalUnit}");

			var json = JsonSerializer.Serialize(eventMessage);
			var body = Encoding.UTF8.GetBytes(json);

			var properties = _channel.CreateBasicProperties();
			properties.Persistent = true; // Persistent flag for delivery mode

			_channel.BasicPublish(
					exchange: _exchangeName,
					routingKey: _configChangedRoutingKey,
					basicProperties: properties,
					body: body);

			return Task.CompletedTask;
		}

		public Task PublishAsync(ConfigurationSettingDeleted eventMessage)
		{
			// Implementation with console output
			Console.WriteLine($"Publishing ConfigurationSettingDeleted: Key={eventMessage.Key}, OU={eventMessage.OrganizationalUnit}");

			var json = JsonSerializer.Serialize(eventMessage);
			var body = Encoding.UTF8.GetBytes(json);

			var properties = _channel.CreateBasicProperties();
			properties.Persistent = true; // Persistent flag for delivery mode

			_channel.BasicPublish(
					exchange: _exchangeName,
					routingKey: _configDeletedRoutingKey,
					basicProperties: properties,
					body: body);

			return Task.CompletedTask;
		}

		public Task SubscribeAsync(Func<ConfigurationSettingChanged, Task> handler)
		{
			// Implementation with console output
			Console.WriteLine("Subscribed to ConfigurationSettingChanged events");

			// Bind queue to exchange with specific routing key
			_channel.QueueBind(
					queue: _queueName,
					exchange: _exchangeName,
					routingKey: _configChangedRoutingKey);

			// Create consumer for this queue
			var consumer = new EventingBasicConsumer(_channel);

			// Handle received message
			consumer.Received += async (model, ea) =>
			{
				var body = ea.Body.ToArray();
				var message = Encoding.UTF8.GetString(body);
				var configEvent = JsonSerializer.Deserialize<ConfigurationSettingChanged>(message);

				if (configEvent != null)
				{
					await handler(configEvent);
				}

				_channel.BasicAck(ea.DeliveryTag, false);
			};

			_channel.BasicConsume(queue: _queueName, autoAck: false, consumer: consumer);

			return Task.CompletedTask;
		}

		public Task SubscribeAsync(Func<ConfigurationSettingDeleted, Task> handler)
		{
			// Implementation with console output
			Console.WriteLine("Subscribed to ConfigurationSettingDeleted events");

			// Bind queue to exchange with specific routing key
			_channel.QueueBind(
					queue: _queueName,
					exchange: _exchangeName,
					routingKey: _configDeletedRoutingKey);

			// Create consumer for this queue
			var consumer = new EventingBasicConsumer(_channel);

			// Handle received message
			consumer.Received += async (model, ea) =>
			{
				var body = ea.Body.ToArray();
				var message = Encoding.UTF8.GetString(body);
				var configEvent = JsonSerializer.Deserialize<ConfigurationSettingDeleted>(message);

				if (configEvent != null)
				{
					await handler(configEvent);
				}

				_channel.BasicAck(ea.DeliveryTag, false);
			};

			_channel.BasicConsume(queue: _queueName, autoAck: false, consumer: consumer);

			return Task.CompletedTask;
		}

		public void Dispose()
		{
			_channel?.Dispose();
			_connection?.Dispose();
		}
	}
}