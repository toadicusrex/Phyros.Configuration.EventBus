using Phyros.Configuration.EventBus.EventModels;

namespace Phyros.Configuration.EventBus
{

	public interface IConfigurationEventSubscriber
	{
		Task SubscribeAsync(Func<ConfigurationSettingChanged, Task> handler);
		Task SubscribeAsync(Func<ConfigurationSettingDeleted, Task> handler);
	}

}
