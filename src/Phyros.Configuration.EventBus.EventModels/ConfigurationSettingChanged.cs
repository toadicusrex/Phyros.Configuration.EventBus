using System;
using System.Collections.Generic;
using System.Text;

namespace Phyros.Configuration.EventBus.EventModels
{
	public class ConfigurationSettingChanged
	{
		public string Key { get; set; } = null!;
		public string OrganizationalUnit { get; set; } = null!;
	}
}
