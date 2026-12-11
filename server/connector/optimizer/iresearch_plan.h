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

#include <iresearch/common/vector.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <optional>
#include <span>
#include <vector>

#include "connector/optimizer/plan_index.h"
#include "connector/scan/scan_bind.h"
#include "connector/search_filter_builder.hpp"

namespace duckdb {

class BoundFunctionExpression;
class ClientContext;
class DatabaseInstance;
class LogicalGet;
struct FunctionData;

}  // namespace duckdb
namespace sdb::optimizer {

void IResearchPushdownComplexFilter(
  duckdb::ClientContext& context, duckdb::LogicalGet& get,
  duckdb::FunctionData* bind_data,
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>& filters);

void IResearchPushdownRemainingFilters(
  duckdb::LogicalGet& get,
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>& filters);

void RegisterIResearchPlanOptimizer(duckdb::DatabaseInstance& db);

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

  void VisitColumns(const duckdb::Expression& expr, duckdb::idx_t cte_ref,
                    absl::FunctionRef<void(const ScanColumn&)> visit);
  bool BindToScan(duckdb::unique_ptr<duckdb::Expression>& expr,
                  duckdb::idx_t cte_ref, ScanColumn& source);
  bool OneScoredScan(const duckdb::Expression& conjunct);
  void ClaimEach(std::vector<duckdb::unique_ptr<duckdb::Expression>> copies,
                 absl::FunctionRef<void(size_t)> claimed);

  PlanIndex _index;
  duckdb::ClientContext& _context;
  irs::containers::FlatHashSet<const PlannedScan*> _scored;
  std::vector<Asked> _asked;
};

duckdb::unique_ptr<duckdb::Expression> SubstituteParameters(
  duckdb::unique_ptr<duckdb::Expression> expr, bool with_values);

duckdb::unique_ptr<duckdb::Expression> NormalizeClaimShape(
  duckdb::ClientContext& context, duckdb::unique_ptr<duckdb::Expression> expr);

struct RowForm {
  std::vector<const duckdb::BoundColumnRefExpression*> columns;
  duckdb::unique_ptr<duckdb::Expression> expr;
};

std::optional<RowForm> RowFormOf(const duckdb::Expression& conjunct);

duckdb::unique_ptr<duckdb::Expression> ColumnFormOf(
  duckdb::unique_ptr<duckdb::Expression> conjunct);

std::optional<connector::SearchColumnInfo> ResolveSearchColumnById(
  const connector::ScanBindData& scan, const catalog::IndexTokenizers& dicts,
  connector::ColumnId col_id, bool column_stored);

}  // namespace sdb::optimizer
