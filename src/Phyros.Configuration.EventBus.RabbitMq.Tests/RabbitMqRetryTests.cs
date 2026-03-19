using System;
using System.Threading.Tasks;
using Xunit;
using Phyros.Configuration.EventBus.EventModels;
using RabbitMQ.Client;
using System.Threading;
using System.Text;

namespace Phyros.Configuration.EventBus.RabbitMq.Tests
{
    public class RabbitMqRetryTests
    {
        [Fact]
        public async Task TestMessageRetry_FailsFirstTime_SucceedsSecondTime()
        {
            // Arrange
            var adapter = new RabbitMqEventBusAdapter();
            var testEvent = new ConfigurationSettingChanged 
            { 
                Key = "retry-test",
                OrganizationalUnit = "retry-ou"
            };
            
            int attemptCount = 0;
            var eventProcessed = new ManualResetEventSlim(false);
            
            // Act
            await adapter.SubscribeAsync(async (ConfigurationSettingChanged e) => 
            {
                attemptCount++;
                
                if (attemptCount == 1)
                {
                    // First attempt fails
                    throw new Exception("Simulated failure on first attempt");
                }
                
                // Second attempt succeeds
                eventProcessed.Set();
                await Task.CompletedTask;
            });
            
            await adapter.PublishAsync(testEvent);
            
            // Assert
            bool processed = eventProcessed.Wait(TimeSpan.FromSeconds(10));
            Assert.True(processed, "Event was not successfully processed after retry");
            Assert.Equal(2, attemptCount);
            
            // Cleanup
            (adapter as IDisposable).Dispose();
        }
    }
}