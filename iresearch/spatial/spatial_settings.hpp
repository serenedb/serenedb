#pragma once

#include "iresearch/common/string.hpp"
#include "iresearch/common/typedefs.hpp"

namespace duckdb {

class ExtensionLoader;
class ClientContext;

struct SpatialSettings {

	static bool AlwaysXY(ClientContext &context, bool &is_set);

	static double RTreeIndexScanRatio(ClientContext &context);
	static idx_t RTreeIndexScanMinRows(ClientContext &context);

	static void Register(ExtensionLoader &loader);
};

} // namespace duckdb
