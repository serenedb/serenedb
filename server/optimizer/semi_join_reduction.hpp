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

<<<<<<<< HEAD:server/optimizer/semi_join_reduction.hpp
#include <memory>

#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class LogicalComparisonJoin;
class Optimizer;

class SemiJoinReduction : public LogicalOperatorVisitor {
 public:
  explicit SemiJoinReduction(Optimizer& optimizer) : optimizer(optimizer) {}

  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;

 private:
  void KeepDecidingRows(LogicalComparisonJoin& join);

  Optimizer& optimizer;
========
namespace duckdb {

class LogicalOperator;

struct DistinctPushdown {
  static void Optimize(LogicalOperator& plan);
>>>>>>>> origin/main:server/optimizer/distinct_pushdown.hpp
};

}  // namespace duckdb
