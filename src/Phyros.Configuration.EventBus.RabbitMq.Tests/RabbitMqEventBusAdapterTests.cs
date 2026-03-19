using System;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Generic;
using System.Text;
using Xunit;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Phyros.Configuration.EventBus.EventModels;

namespace Phyros.Configuration.EventBus.RabbitMq.Tests
{
    public class RabbitMqEventBusAdapterTests
    {
        // Note: These tests require a running RabbitMQ server
        // For real implementations, consider using Testcontainers or similar to spin up a RabbitMQ instance

        private const string TestHostName = "localhost";
        private const int TestPort = 5672;
        private const string TestUserName = "guest";
        private const string TestPassword = "guest";

        [Fact]
        public async Task PublishAndSubscribe_ConfigurationSettingChanged_Success()
        {
            // Arrange
            var adapter = new RabbitMqEventBusAdapter(TestHostName, TestPort, TestUserName, TestPassword);
            var testEvent = new ConfigurationSettingChanged 
            { 
                Key = "test-key",
                OrganizationalUnit = "test-ou"
            };
            
            var receivedEvent = (ConfigurationSettingChanged)null;
            var eventReceived = new ManualResetEventSlim(false);
            
            // Act
            await adapter.SubscribeAsync(async (ConfigurationSettingChanged e) => 
            {
                receivedEvent = e;
                eventReceived.Set();
                await Task.CompletedTask;
            });
            
            await adapter.PublishAsync(testEvent);
            
            // Assert
            bool received = eventReceived.Wait(TimeSpan.FromSeconds(5));
            Assert.True(received, "Event was not received within timeout period");
            Assert.NotNull(receivedEvent);
            Assert.Equal(testEvent.Key, receivedEvent.Key);
            Assert.Equal(testEvent.OrganizationalUnit, receivedEvent.OrganizationalUnit);
            
            // Cleanup
            (adapter as IDisposable).Dispose();
        }

        [Fact]
        public async Task PublishAndSubscribe_ConfigurationSettingDeleted_Success()
        {
            // Arrange
            var adapter = new RabbitMqEventBusAdapter(TestHostName, TestPort, TestUserName, TestPassword);
            var testEvent = new ConfigurationSettingDeleted 
            { 
                Key = "test-key-delete",
                OrganizationalUnit = "test-ou-delete"
            };
            
            var receivedEvent = (ConfigurationSettingDeleted)null;
            var eventReceived = new ManualResetEventSlim(false);
            
            // Act
            await adapter.SubscribeAsync(async (ConfigurationSettingDeleted e) => 
            {
                receivedEvent = e;
                eventReceived.Set();
                await Task.CompletedTask;
            });
            
            await adapter.PublishAsync(testEvent);
            
            // Assert
            bool received = eventReceived.Wait(TimeSpan.FromSeconds(5));
            Assert.True(received, "Event was not received within timeout period");
            Assert.NotNull(receivedEvent);
            Assert.Equal(testEvent.Key, receivedEvent.Key);
            Assert.Equal(testEvent.OrganizationalUnit, receivedEvent.OrganizationalUnit);
            
            // Cleanup
            (adapter as IDisposable).Dispose();
        }

        [Fact]
        public async Task TestDeadLetterQueue_WhenMessageRejected_MovesToDeadLetterQueue()
        {
            // This test demonstrates dead letter queue functionality
            // For a proper implementation, we need to:
            // 1. Set up a queue with dead letter exchange configuration
            // 2. Subscribe to the main queue and reject a message
            // 3. Verify the message appears in the dead letter queue
            
            // Arrange - Set up connections and channels
            var factory = new ConnectionFactory
            {
                HostName = TestHostName,
                Port = TestPort,
                UserName = TestUserName,
                Password = TestPassword
            };
            
            using var connection = factory.CreateConnection();
            using var channel = connection.CreateModel();
            
            // Declare exchanges and queues
            const string mainExchange = "phyros.test.main";
            const string mainQueue = "phyros.test.main-queue";
            const string deadLetterExchange = "phyros.test.dlx";
            const string deadLetterQueue = "phyros.test.dlq";
            const string routingKey = "test.key";
            
            // Dead letter exchange setup
            channel.ExchangeDeclare(deadLetterExchange, ExchangeType.Direct, true);
            channel.QueueDeclare(deadLetterQueue, true, false, false, null);
            channel.QueueBind(deadLetterQueue, deadLetterExchange, routingKey);
            
            // Main exchange with dead letter configuration
            channel.ExchangeDeclare(mainExchange, ExchangeType.Direct, true);
            
            var mainQueueArgs = new Dictionary<string, object>
            {
                { "x-dead-letter-exchange", deadLetterExchange },
                { "x-dead-letter-routing-key", routingKey }
            };
            
            channel.QueueDeclare(mainQueue, true, false, false, mainQueueArgs);
            channel.QueueBind(mainQueue, mainExchange, routingKey);
            
            // Create test message
            var testMessage = "Test DLQ Message";
            var messageBody = Encoding.UTF8.GetBytes(testMessage);
            
            // Act - Publish and reject a message
            channel.BasicPublish(mainExchange, routingKey, null, messageBody);
            
            // Set up consumer to reject the message
            var consumer = new EventingBasicConsumer(channel);
            consumer.Received += (model, ea) => 
            {
                // Reject the message (requeue=false)
                channel.BasicReject(ea.DeliveryTag, false);
            };
            
            channel.BasicConsume(mainQueue, false, consumer);
            
            // Wait for message to be processed
            await Task.Delay(1000);
            
            // Check DLQ - we should see our rejected message
            var dlqMessageFound = false;
            var dlqConsumer = new EventingBasicConsumer(channel);
            
            var dlqWaitHandle = new ManualResetEventSlim(false);
            dlqConsumer.Received += (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);
                
                if (message == testMessage)
                {
                    dlqMessageFound = true;
                }
                
                channel.BasicAck(ea.DeliveryTag, false);
                dlqWaitHandle.Set();
            };
            
            channel.BasicConsume(deadLetterQueue, false, dlqConsumer);
            
            // Assert
            bool received = dlqWaitHandle.Wait(TimeSpan.FromSeconds(5));
            Assert.True(received, "Message was not found in DLQ within timeout period");
            Assert.True(dlqMessageFound, "The specific test message was not found in the DLQ");
        }
    }
}