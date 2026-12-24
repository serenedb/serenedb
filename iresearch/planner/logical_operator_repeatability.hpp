#pragma once

#include "iresearch/common/common.hpp"

namespace duckdb {

class LogicalOperator;

enum class LogicalOperatorRepeatability : uint8_t { REPEATABLE, NON_REPEATABLE, UNKNOWN };

LogicalOperatorRepeatability ClassifyLogicalOperatorRepeatability(LogicalOperator &op);
bool LogicalSubtreeIsRepeatable(LogicalOperator &op);
bool HasExternalCTEReferences(const LogicalOperator &op);

} // namespace duckdb
