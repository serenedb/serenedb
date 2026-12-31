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

#include "server/execution/index_scan/geo_check.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <memory>
#include <span>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/term_view.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/index_scan/deferred_check.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace sdb::connector {
namespace {

class PredicateWorker final : public irs::GeoCheck::Worker {
 public:
  PredicateWorker(duckdb::ClientContext& context,
                  const duckdb::LogicalType& stored,
                  const duckdb::Expression& matches)
    : _executor{context, matches}, _selected{STANDARD_VECTOR_SIZE} {
    _shapes.Initialize(context, std::span{&stored, 1});
  }

  void Check(std::span<const irs::bytes_view> shapes, bool* matches) final {
    SDB_ASSERT(shapes.size() <= STANDARD_VECTOR_SIZE);
    _shapes.Reset();
    auto& column = _shapes.data[0];
    auto* values = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(column);
    for (size_t i = 0; i != shapes.size(); ++i) {
      if (shapes[i].data()) {
        values[i] = duckdb::string_t::Unsafe(irs::ViewCast<char>(shapes[i]));
      } else {
        duckdb::FlatVector::SetNull(column, i, true);
      }
    }
    _shapes.SetChildCardinality(shapes.size());
    const auto count = _executor.SelectExpression(_shapes, _selected);
    std::fill_n(matches, shapes.size(), false);
    for (duckdb::idx_t i = 0; i != count; ++i) {
      matches[_selected.get_index(i)] = true;
    }
  }

 private:
  duckdb::ExpressionExecutor _executor;
  duckdb::DataChunk _shapes;
  duckdb::SelectionVector _selected;
};

}  // namespace

std::string DescribeGeoCheck(const duckdb::Expression& matches) {
  switch (matches.GetExpressionType()) {
    case duckdb::ExpressionType::COMPARE_DISTINCT_FROM:
      return absl::StrCat(
        "(",
        DescribeGeoCheck(duckdb::BoundComparisonExpression::Left(
          irs::utils::downCast<duckdb::BoundFunctionExpression>(matches))),
        ") IS NOT TRUE");
    case duckdb::ExpressionType::OPERATOR_NOT:
      return absl::StrCat(
        "NOT (",
        DescribeGeoCheck(
          *irs::utils::downCast<duckdb::BoundOperatorExpression>(matches)
             .GetChildren()[0]),
        ")");
    default:
      return matches.ToString();
  }
}

GeoPredicateCheck::GeoPredicateCheck(
  duckdb::ClientContext& context, duckdb::LogicalType stored,
  std::unique_ptr<duckdb::Expression> matches)
  : _context{context},
    _stored{std::move(stored)},
    _matches{std::move(matches)} {}

std::unique_ptr<irs::GeoCheck::Worker> GeoPredicateCheck::Start() const {
  return std::make_unique<PredicateWorker>(_context, _stored, *_matches);
}

bool GeoPredicateCheck::Equals(const irs::GeoCheck& other) const {
  return _matches->Equals(
    *irs::utils::downCast<GeoPredicateCheck>(other)._matches);
}

DeferredCheck MakeGeoCheck(const irs::GeoFilter& source, irs::field_id column) {
  const auto& check =
    irs::utils::downCast<GeoPredicateCheck>(*source.options().check);
  return {.source = &source,
          .column = column,
          .check = std::make_shared<const duckdb::ExpressionFilter>(
            check.Matches().Copy())};
}

}  // namespace sdb::connector
