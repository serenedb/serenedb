////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <string_view>

#include "iresearch/common/constants.hpp"

namespace duckdb {

enum class MergeActionType : uint8_t {
  MERGE_UPDATE,
  MERGE_DELETE,
  MERGE_INSERT,
  MERGE_DO_NOTHING,
  MERGE_ERROR,
};

inline constexpr std::string_view MERGE_ACTION_COLUMN = "merge_action";

std::string_view MergeActionName(MergeActionType action_type);

enum class MergeActionCondition : uint8_t {
  WHEN_MATCHED,
  WHEN_NOT_MATCHED_BY_SOURCE,
  WHEN_NOT_MATCHED_BY_TARGET,
};

}  // namespace duckdb
