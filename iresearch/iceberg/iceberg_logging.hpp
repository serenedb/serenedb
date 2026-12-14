#pragma once

#include "iresearch/logging/logging.hpp"
#include "iresearch/logging/log_type.hpp"
#include "iresearch/common/string_util.hpp"

namespace duckdb {

struct IcebergLogType : public LogType {
	static constexpr const char *NAME = "Iceberg";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	//! Construct the log type
	IcebergLogType();

	static LogicalType GetLogType() {
		return LogicalType::VARCHAR;
	}

	template <typename... ARGS>
	static std::string ConstructLogMessage(std::string_view str, const ARGS &...params) {
		return StringUtil::Format(str, params...);
	}
};

} // namespace duckdb
