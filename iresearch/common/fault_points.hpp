//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/fault_points.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <optional>
#include <string>
#include <vector>

#include <string_view>

namespace duckdb {

struct FaultPoints {
	static bool Armed(std::string_view name) noexcept;
	static std::optional<std::string> ArmedValue(std::string_view name);
	static bool Arm(std::string_view name);
	static bool Disarm(std::string_view name);
	static void Clear() noexcept;
	static std::vector<std::string> List();
	static void WaitWhileArmed(std::string_view name);
	static void ParkOnce(std::string_view name);
};

} // namespace duckdb

#ifdef SDB_FAULT_INJECTION
#define SDB_IF_FAILURE(name)           if (::duckdb::FaultPoints::Armed(name))
#define SDB_WAIT_ON_FAILURE(name)      ::duckdb::FaultPoints::WaitWhileArmed(name)
#define SDB_PARK_ONCE_ON_FAILURE(name) ::duckdb::FaultPoints::ParkOnce(name)
#define SDB_FAILURE_ARMED(name)        ::duckdb::FaultPoints::Armed(name)
#define SDB_FAILURE_VALUE(name)        ::duckdb::FaultPoints::ArmedValue(name)
#else
#define SDB_IF_FAILURE(name) if constexpr (false)
#define SDB_WAIT_ON_FAILURE(name)
#define SDB_PARK_ONCE_ON_FAILURE(name)
#define SDB_FAILURE_ARMED(name) false
#define SDB_FAILURE_VALUE(name) std::optional<std::string>()
#endif
