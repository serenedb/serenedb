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

#include <vector>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class BaseStatistics;
class ClientContext;
class Expression;

//! A filter expression's statistics check compiled once per filter, so zonemap
//! probes (row groups, parquet row groups and pages, codec-internal groups)
//! stop re-walking the expression tree and re-building Values on every call -
//! the pruning counterpart of the fast filter executors. Nodes exist only for
//! shapes whose CheckExpressionStatistics semantics they reproduce exactly;
//! everything else compiles to a fallback node that delegates its subtree to
//! the generic walk, so a compiled check is never less capable than the walk it
//! replaces.
class ZonemapChecker {
 public:
  virtual ~ZonemapChecker() = default;

  //! Compile the statistics check of a filter expression; never fails. The
  //! expression must outlive the checker (fallback nodes reference their
  //! subtrees).
  static std::unique_ptr<ZonemapChecker> Compile(const Expression& expr);
  static std::unique_ptr<ZonemapChecker> CompileComparison(
    ExpressionType comparison, const Value& constant);

  //! Verdict against the given statistics. `context` is only consulted by
  //! fallback nodes (context-dependent function statistics), like
  //! CheckExpressionStatistics.
  virtual FilterPropagateResult Check(
    const BaseStatistics& stats, optional_ptr<ClientContext> context) const = 0;

  //! True when no node in this subtree delegates to the expression walk. Hot
  //! paths that probe at fine granularity (per codec group) gate on this to
  //! stay cheap.
  virtual bool IsFullyCompiled() const { return true; }
};

}  // namespace duckdb
