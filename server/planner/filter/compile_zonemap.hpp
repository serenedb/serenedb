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

#include <memory>
#include <span>

#include "iresearch/formats/column/filter/zonemap_checker.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/utils/constants.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

std::unique_ptr<ZonemapChecker> CompileZonemapChecker(const Expression& expr);

class MultiColumnChecker {
 public:
  explicit MultiColumnChecker(const ExpressionFilter& filter);

  FilterPropagateResult Check(std::span<const BaseStatistics> columns,
                              ClientContext& context) const;

 private:
  std::unique_ptr<ZonemapChecker> _checker;
  idx_t _column_count;
};

}  // namespace duckdb
