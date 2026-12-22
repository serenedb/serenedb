//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/merge_action_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"

#include <string_view>

namespace duckdb {

enum class MergeActionType : uint8_t { MERGE_UPDATE, MERGE_DELETE, MERGE_INSERT, MERGE_DO_NOTHING, MERGE_ERROR };

inline constexpr std::string_view MERGE_ACTION_COLUMN = "merge_action";

std::string_view MergeActionName(MergeActionType action_type);

enum class MergeActionCondition : uint8_t { WHEN_MATCHED, WHEN_NOT_MATCHED_BY_SOURCE, WHEN_NOT_MATCHED_BY_TARGET };

} // namespace duckdb
