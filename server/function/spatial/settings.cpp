#include "iresearch/spatial/spatial_settings.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

bool SpatialSettings::AlwaysXY(ClientContext &context, bool &is_set) {
	Value value;
	if (context.TryGetCurrentSetting(GeometryAlwaysXySetting::Name, value)) {
		is_set = true;
		return value.GetValue<bool>();
	}

	is_set = false;
	return false;
}

} // namespace duckdb
