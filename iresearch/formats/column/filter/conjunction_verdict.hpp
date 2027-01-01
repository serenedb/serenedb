////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/types/statistics/propagate_result.hpp"

namespace duckdb {

template<bool IS_AND>
FilterPropagateResult CombineConjunction(FilterPropagateResult result,
                                         FilterPropagateResult child_result) {
  if constexpr (IS_AND) {
    if (child_result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
        child_result == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
      return child_result;
    }
    if (result == FilterPropagateResult::FILTER_ALWAYS_TRUE &&
        child_result == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
      return result;
    }
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  } else {
    switch (child_result) {
      case FilterPropagateResult::NO_PRUNING_POSSIBLE:
      case FilterPropagateResult::FILTER_ALWAYS_TRUE:
      case FilterPropagateResult::FILTER_TRUE_OR_NULL:
        return child_result;
      case FilterPropagateResult::FILTER_FALSE_OR_NULL:
        return result == FilterPropagateResult::FILTER_ALWAYS_FALSE
                 ? child_result
                 : result;
      default:
        return result;
    }
  }
}

template<bool IS_AND>
bool IsTerminal(FilterPropagateResult result) {
  if constexpr (IS_AND) {
    return result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
           result == FilterPropagateResult::FILTER_FALSE_OR_NULL;
  } else {
    return result == FilterPropagateResult::NO_PRUNING_POSSIBLE ||
           result == FilterPropagateResult::FILTER_ALWAYS_TRUE;
  }
}

//! The opposite of a condition that no row fulfils isn't known: it can be NULL
//! instead of false, and then the opposite is NULL too
inline FilterPropagateResult NotVerdict(FilterPropagateResult child_result) {
  switch (child_result) {
    case FilterPropagateResult::FILTER_ALWAYS_TRUE:
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    case FilterPropagateResult::FILTER_TRUE_OR_NULL:
      return FilterPropagateResult::FILTER_FALSE_OR_NULL;
    default:
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
}

template<bool IS_AND>
FilterPropagateResult ConjunctionIdentity() {
  return IS_AND ? FilterPropagateResult::FILTER_ALWAYS_TRUE
                : FilterPropagateResult::FILTER_ALWAYS_FALSE;
}

}  // namespace duckdb
