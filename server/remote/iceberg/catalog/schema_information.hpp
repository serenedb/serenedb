#pragma once
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/types/timestamp.hpp"

namespace duckdb {
struct IcebergSchemaInformation {
	case_insensitive_map_t<std::string> properties;
	bool properties_loaded = false;
};

} // namespace duckdb
