//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/profiler/metric_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <string>
#include "iresearch/utils/system/winapi.hpp"

namespace duckdb {

struct MetricInfo {
	std::string name;
	std::string metric_type; // "double" | "uint64" | "string" | "map"
	std::string description;
	std::string unit;
};

} // namespace duckdb
