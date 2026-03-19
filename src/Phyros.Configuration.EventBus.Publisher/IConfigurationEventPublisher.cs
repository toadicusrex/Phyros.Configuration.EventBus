using Phyros.Configuration.EventBus.EventModels;

namespace Phyros.Configuration.EventBus
{
	public interface IConfigurationEventPublisher
	{
		Task PublishAsync(ConfigurationSettingChanged eventMessage);
		Task PublishAsync(ConfigurationSettingDeleted eventMessage);
	}

}
