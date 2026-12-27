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

#include <absl/functional/function_ref.h>

#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <optional>
#include <span>
#include <vector>

#include "connector/optimizer/plan_index.hpp"
#include "connector/scan/scan_bind.hpp"
#include "connector/search_filter_builder.hpp"

namespace duckdb {

class BoundFunctionExpression;
class ClientContext;
class LogicalGet;
struct FunctionData;

}  // namespace duckdb
namespace sdb::optimizer {

void IResearchPushdownComplexFilter(
  duckdb::ClientContext& context, duckdb::LogicalGet& get,
  duckdb::FunctionData* bind_data,
  std::vector<std::unique_ptr<duckdb::Expression>>& filters);

bool IResearchPushdownRemainingFilter(
  duckdb::LogicalGet& get, std::unique_ptr<duckdb::Expression>& filter);

const duckdb::BoundColumnRefExpression* ScoreAnchor(
  const duckdb::BoundFunctionExpression& call);

struct GuardMark {
  duckdb::Expression* node;
  duckdb::RewriteGuard guard;
  bool in_place = false;
};

class SearchClaims {
 public:
  explicit SearchClaims(duckdb::LogicalOperator& plan,
                        duckdb::ClientContext& context,
                        std::span<const duckdb::ColumnBinding> score_anchors);

  bool Scored(const duckdb::Expression& predicate);
  void Ask(duckdb::Expression& conjunct, std::vector<GuardMark> marks);
  void MarkAnswered();

 private:
  struct Asked {
    duckdb::Expression* conjunct;
    std::vector<GuardMark> marks;
    bool whole = false;
    uint32_t guarded_parts = 0;
    uint32_t claimed_parts = 0;
  };

  // The branch taken of a UNION that a column leads to.
  struct Branch {
    const duckdb::LogicalOperator* set_operation;
    duckdb::idx_t child = 0;
    std::vector<duckdb::ColumnBinding> bindings;
  };

  void AddUnions(duckdb::LogicalOperator& op);
  ScanColumn Resolve(duckdb::ColumnBinding binding, duckdb::idx_t cte_ref);
  // Visits once for every combination of branches that the columns resolved by
  // the visit lead to, until it returns false.
  bool EachBranch(absl::FunctionRef<bool()> visit);
  void VisitColumns(const duckdb::Expression& expr, duckdb::idx_t cte_ref,
                    absl::FunctionRef<void(const ScanColumn&)> visit);
  bool BindToScan(std::unique_ptr<duckdb::Expression>& expr,
                  duckdb::idx_t cte_ref, ScanColumn& source);
  bool OneScoredScan(const duckdb::Expression& conjunct);
  void ClaimEach(std::vector<std::unique_ptr<duckdb::Expression>> copies,
                 absl::FunctionRef<void(size_t)> claimed);

  PlanIndex _index;
  duckdb::ClientContext& _context;
  irs::containers::FlatHashSet<const PlannedScan*> _scored;
  irs::containers::FlatHashMap<duckdb::idx_t, const duckdb::LogicalOperator*>
    _unions;
  std::vector<Branch> _branches;
  std::vector<Asked> _asked;
};

std::unique_ptr<duckdb::Expression> SubstituteParameters(
  std::unique_ptr<duckdb::Expression> expr, bool with_values);

std::unique_ptr<duckdb::Expression> NormalizeClaimShape(
  duckdb::ClientContext& context, std::unique_ptr<duckdb::Expression> expr);

struct RowForm {
  std::vector<const duckdb::BoundColumnRefExpression*> columns;
  std::unique_ptr<duckdb::Expression> expr;
};

std::optional<RowForm> RowFormOf(const duckdb::Expression& conjunct);

std::unique_ptr<duckdb::Expression> ColumnFormOf(
  std::unique_ptr<duckdb::Expression> conjunct);

std::optional<connector::SearchColumnInfo> ResolveSearchColumnById(
  const connector::ScanBindData& scan, duckdb::ClientContext& context,
  connector::ColumnId col_id, bool column_stored);

}  // namespace sdb::optimizer
