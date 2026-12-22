#pragma once

#include <string>
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class ClientContext;

struct SpatialSettings {
	static bool AlwaysXY(ClientContext &context, bool &is_set);
};

} // namespace duckdb
