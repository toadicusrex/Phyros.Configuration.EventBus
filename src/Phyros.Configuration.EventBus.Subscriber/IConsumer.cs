namespace Phyros.Configuration.EventBus
{
    /// <summary>
    /// Interface for message consumers
    /// </summary>
    /// <typeparam name="TMessage">The type of message to consume</typeparam>
    public interface IConsumer<in TMessage> where TMessage : class
    {
        /// <summary>
        /// Consumes the specified message.
        /// </summary>
        /// <param name="context">The consume context containing the message.</param>
        /// <returns>A task that represents the asynchronous consume operation.</returns>
        Task Consume(ConsumeContext<TMessage> context);
    }
}