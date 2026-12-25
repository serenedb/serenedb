#include "iresearch/planner/operator/logical_copy_database.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalCopyDatabase::LogicalCopyDatabase(std::unique_ptr<CopyDatabaseInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_COPY_DATABASE), info(std::move(info_p)) {
}

LogicalCopyDatabase::LogicalCopyDatabase(std::unique_ptr<ParseInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_COPY_DATABASE),
      info(irs::utils::downCast<CopyDatabaseInfo>(std::move(info_p))) {
}

LogicalCopyDatabase::~LogicalCopyDatabase() = default;

void LogicalCopyDatabase::ResolveTypes() {
	types.emplace_back(LogicalType::BOOLEAN);
}

} // namespace duckdb
