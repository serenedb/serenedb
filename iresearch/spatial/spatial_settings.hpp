#pragma once

#include "iresearch/common/string.hpp"
#include "iresearch/common/typedefs.hpp"

namespace duckdb {

class BuiltinFunctions;
class ClientContext;

struct SpatialSettings {

	static bool AlwaysXY(ClientContext &context, bool &is_set);

	static void Register(BuiltinFunctions &loader);
};

} // namespace duckdb
