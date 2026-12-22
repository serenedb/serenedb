#include "server/function/spatial/settings.hpp"

#include "server/session/client_context.hpp"
#include "server/session/settings/settings.hpp"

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
