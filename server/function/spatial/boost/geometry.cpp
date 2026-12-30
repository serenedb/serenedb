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

#include "server/function/spatial/boost/geometry.hpp"

#include <cmath>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {
namespace {

auto CoveredByMask() {
  return bg::de9im::mask("T*F**F***") || bg::de9im::mask("*TF**F***") ||
         bg::de9im::mask("**FT*F***") || bg::de9im::mask("**F*TF***");
}

bool HasNaNCoordinate(const BoostSingle& geom) {
  auto has_nan = false;
  boost::variant2::visit(
    [&](const auto& part) {
      bg::for_each_point(part, [&](const BoostPoint& point) {
        has_nan = has_nan || std::isnan(point.x()) || std::isnan(point.y());
      });
    },
    geom);
  return has_nan;
}

bool EvalSingle(BoostPredicate pred, const BoostSingle& lhs,
                const BoostSingle& rhs) {
  if (HasNaNCoordinate(lhs) || HasNaNCoordinate(rhs)) {
    return pred == BoostPredicate::DISJOINT;
  }
  switch (pred) {
    case BoostPredicate::INTERSECTS:
      return bg::intersects(lhs, rhs);
    case BoostPredicate::DISJOINT:
      return bg::disjoint(lhs, rhs);
    case BoostPredicate::TOUCHES:
      return bg::touches(lhs, rhs);
    case BoostPredicate::CROSSES:
      return bg::crosses(lhs, rhs);
    case BoostPredicate::OVERLAPS:
      return bg::overlaps(lhs, rhs);
    case BoostPredicate::EQUALS:
      return bg::equals(lhs, rhs);
    case BoostPredicate::WITHIN:
      return bg::relate(lhs, rhs, bg::de9im::mask("T*F**F***"));
    case BoostPredicate::CONTAINS:
      return bg::relate(rhs, lhs, bg::de9im::mask("T*F**F***"));
    case BoostPredicate::COVERED_BY:
      return bg::relate(lhs, rhs, CoveredByMask());
    case BoostPredicate::COVERS:
      return bg::relate(rhs, lhs, CoveredByMask());
    case BoostPredicate::CONTAINS_PROPERLY:
      return bg::relate(lhs, rhs, bg::de9im::mask("T**FF*FF*"));
    case BoostPredicate::WITHIN_PROPERLY:
      return bg::relate(rhs, lhs, bg::de9im::mask("T**FF*FF*"));
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("unknown spatial predicate"));
  }
}

}  // namespace

bool EvalPredicate(BoostPredicate pred, const BoostGeometry& lhs,
                   const BoostGeometry& rhs) {
  const auto lhs_empty = lhs.IsEmpty();
  const auto rhs_empty = rhs.IsEmpty();
  if (lhs_empty || rhs_empty) {
    return pred == BoostPredicate::DISJOINT ||
           (pred == BoostPredicate::EQUALS && lhs_empty && rhs_empty);
  }
  if (!lhs.IsCollection() && !rhs.IsCollection()) {
    return EvalSingle(pred, lhs.Single(), rhs.Single());
  }

  // Only INTERSECTS and DISJOINT decompose part-wise without recomputing the
  // full DE-9IM matrix of the union.
  switch (pred) {
    case BoostPredicate::INTERSECTS:
      for (const auto& a : lhs.Parts()) {
        for (const auto& b : rhs.Parts()) {
          if (EvalSingle(BoostPredicate::INTERSECTS, a, b)) {
            return true;
          }
        }
      }
      return false;
    case BoostPredicate::DISJOINT:
      for (const auto& a : lhs.Parts()) {
        for (const auto& b : rhs.Parts()) {
          if (!EvalSingle(BoostPredicate::DISJOINT, a, b)) {
            return false;
          }
        }
      }
      return true;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("this predicate does not support GEOMETRYCOLLECTION "
                "arguments"));
  }
}

}  // namespace duckdb
