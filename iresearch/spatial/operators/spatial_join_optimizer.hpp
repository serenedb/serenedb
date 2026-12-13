#pragma once

namespace duckdb {

class BuiltinFunctions;

struct SpatialJoinOptimizer {
	static void Register(BuiltinFunctions &loader);
};

} // namespace duckdb
