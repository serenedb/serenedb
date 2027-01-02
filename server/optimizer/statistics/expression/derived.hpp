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

#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

class DerivedStatistics {
 public:
  DerivedStatistics(const Expression& expr, idx_t column_count);

  bool CanDerive() const;

  optional_ptr<const BaseStatistics> Derive(
    optional_ptr<ClientContext> context,
    std::span<const BaseStatistics> columns);

 private:
  enum class Kind : uint8_t {
    Unknown,
    Column,
    EnumColumn,
    Constant,
    Barrier,
    Cast,
    Field,
    Invoke,
    Function,
    Case,
    Coalesce,
  };

  static Kind KindOf(const Expression& expr, idx_t column_count);

  optional_ptr<const BaseStatistics> DeriveEnumColumn(
    const BaseStatistics& column);
  optional_ptr<const BaseStatistics> DeriveCast(
    optional_ptr<ClientContext> context,
    std::span<const BaseStatistics> columns);
  optional_ptr<const BaseStatistics> DeriveField(
    optional_ptr<ClientContext> context,
    std::span<const BaseStatistics> columns);
  optional_ptr<const BaseStatistics> DeriveInvoke(
    optional_ptr<ClientContext> context,
    std::span<const BaseStatistics> columns);
  optional_ptr<const BaseStatistics> DeriveFunction(
    ClientContext& context, std::span<const BaseStatistics> columns);
  optional_ptr<const BaseStatistics> MergeChildren(
    optional_ptr<ClientContext> context,
    std::span<const BaseStatistics> columns);
  std::unique_ptr<BaseStatistics> CallStatisticsCallback(
    ClientContext& context);

  void SetArgument(idx_t position, const BaseStatistics& stats);
  BoundFunctionExpression& RewritableCopy();

  const Expression& _expr;
  std::vector<DerivedStatistics> _children;
  std::vector<BaseStatistics> _arguments;
  std::unique_ptr<Expression> _rewritable;
  std::unique_ptr<BaseStatistics> _result;
  idx_t _index = 0;
  Kind _kind;
};

}  // namespace duckdb
