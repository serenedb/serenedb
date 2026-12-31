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

#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/optimizer/search/filter_builder.hpp"
#include "server/optimizer/search/plan_index.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class BoundFunctionExpression;
class ClientContext;
class LogicalGet;
class LogicalTopN;
struct FunctionData;

}  // namespace duckdb
namespace sdb::optimizer {

void IResearchPushdownComplexFilter(
  duckdb::ClientContext& context, duckdb::LogicalGet& get,
  duckdb::FunctionData* bind_data,
  std::vector<std::unique_ptr<duckdb::Expression>>& filters);

bool IResearchPushdownRemainingFilter(
  duckdb::LogicalGet& get, std::unique_ptr<duckdb::Expression>& filter);

void ClaimNearest(duckdb::ClientContext& context, duckdb::LogicalTopN& topn);

const duckdb::BoundColumnRefExpression* ScoreAnchor(
  const duckdb::BoundFunctionExpression& call);

struct GuardMark {
  duckdb::Expression* node;
  duckdb::RewriteGuard guard;
  bool in_place = false;
  size_t claim = 0;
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

  using BoundCopy =
    absl::FunctionRef<void(PlannedScan*, std::unique_ptr<duckdb::Expression>)>;

  void VisitColumn(duckdb::ColumnBinding binding, duckdb::idx_t cte_ref,
                   absl::FunctionRef<void(const ScanColumn&)> visit);
  void VisitColumns(const duckdb::Expression& expr, duckdb::idx_t cte_ref,
                    absl::FunctionRef<void(const ScanColumn&)> visit);
  bool Scored(const ScanColumn& column);
  bool BindToSource(std::unique_ptr<duckdb::Expression>& expr,
                    duckdb::idx_t cte_ref, ScanColumn& source);
  void BindToScans(std::unique_ptr<duckdb::Expression> expr,
                   duckdb::idx_t cte_ref, BoundCopy bound);
  bool OneScoredScan(const duckdb::Expression& conjunct);
  void ClaimEach(std::vector<std::unique_ptr<duckdb::Expression>> copies,
                 absl::FunctionRef<void(size_t)> claimed);

  PlanIndex _index;
  duckdb::ClientContext& _context;
  irs::containers::FlatHashSet<const PlannedScan*> _scored;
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
