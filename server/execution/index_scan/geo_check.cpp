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

#include <cstdint>
#include <memory>
#include <span>
#include <utility>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/index_scan/col_filter_verify.hpp"
#include "server/execution/index_scan/deferred_check.hpp"
#include "server/optimizer/read_axes.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/operator.hpp"

namespace sdb::connector {
namespace {

class FilteredShapes final : public irs::GeoCheck::Worker {
 public:
  FilteredShapes(duckdb::ClientContext& context,
                 const irs::SegmentView& segment,
                 const irs::ColFilterSpec& spec)
    : _spec{spec} {
    _filter.Begin(segment, {&_spec, 1}, context, _states);
  }

  size_t Keep(std::span<irs::doc_id_t> docs) final {
    return _filter.Narrow(docs.data(), nullptr,
                          static_cast<uint32_t>(docs.size()));
  }

 private:
  irs::ColFilterSpec _spec;
  irs::ColFilterStateCache _states;
  ColFilterVerify _filter;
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
  duckdb::ClientContext& context, std::unique_ptr<duckdb::Expression> matches,
  bool matches_null)
  : _context{context},
    _filter{
      std::make_shared<const duckdb::ExpressionFilter>(std::move(matches))},
    _matches_null{matches_null} {}

std::unique_ptr<irs::GeoCheck::Worker> GeoPredicateCheck::Start(
  const Source& source) const {
  return std::make_unique<FilteredShapes>(
    _context, source.segment,
    irs::ColFilterSpec{
      .field = source.shapes.Id(),
      .filter = _filter.get(),
      .axes = sdb::optimizer::AxesReadBy(Matches()),
      .row_gather = true,
      .type = &source.shapes.Type(),
      .source = source.doubtful.filter,
      .doubtful = {&source.doubtful, 1},
      .folds = source.folds,
    });
}

bool GeoPredicateCheck::Equals(const irs::GeoCheck& other) const {
  return Matches().Equals(
    irs::utils::downCast<GeoPredicateCheck>(other).Matches());
}

DeferredCheck MakeGeoCheck(const irs::GeoFilter& source, irs::field_id column,
                           const duckdb::LogicalType& type) {
  return {
    .source = &source,
    .column = column,
    .type = type,
    .check =
      irs::utils::downCast<GeoPredicateCheck>(*source.options().check).Filter(),
  };
}

}  // namespace sdb::connector
