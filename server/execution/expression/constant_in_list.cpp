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

#include "server/execution/expression/constant_in_list.hpp"

#include <algorithm>
#include <array>
#include <span>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/operator.hpp"

namespace duckdb {
namespace {

template<typename T>
IRS_NO_INLINE void Execute(const BoundOperatorExpression& expr, Vector& left,
                           idx_t count, Vector& result, bool negate) {
  std::array<T, ConstantInList::MAX_CONSTANTS> values;
  size_t value_count = 0;
  bool has_null = false;
  auto& children = expr.GetChildren();
  D_ASSERT(children.size() - 1 <= values.size());
  for (idx_t i = 1; i < children.size(); i++) {
    auto& value = downCast<BoundConstantExpression>(*children[i]).GetValue();
    if (value.IsNull()) {
      has_null = true;
    } else {
      values[value_count++] = value.GetValueUnsafe<T>();
    }
  }
  const auto constants = std::span{values}.first(value_count);
  auto found = [constants](const T& value) {
    bool match = false;
    for (const auto& constant : constants) {
      match |= Equals::Operation<T>(value, constant);
    }
    return match;
  };
  if (left.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    if (ConstantVector::IsNull(left)) {
      ConstantVector::SetNull(result, count_t(count));
      return;
    }
    const bool match = found(ConstantVector::GetData<T>(left)[0]);
    if (!match && has_null) {
      ConstantVector::SetNull(result, count_t(count));
      return;
    }
    ConstantVector::SetNull(result, false);
    ConstantVector::GetData<bool>(result)[0] = match != negate;
    return;
  }
  UnifiedVectorFormat format;
  left.ToUnifiedFormat(format);
  auto data = UnifiedVectorFormat::GetData<T>(format);
  auto writer = FlatVector::Writer<bool>(result, count);
  for (idx_t row = 0; row < count; row++) {
    auto idx = format.sel->get_index(row);
    if (!format.validity.RowIsValid(idx)) {
      writer.WriteNull();
      continue;
    }
    const bool match = found(data[idx]);
    if (!match && has_null) {
      writer.WriteNull();
      continue;
    }
    writer.WriteValue(match != negate);
  }
}

using ListTypes = NumericTypes::With<bool, string_t>;

}  // namespace

bool ConstantInList::Supports(const LogicalType& type) {
  return ListTypes::Contains(type.InternalType()) &&
         (type.InternalType() != PhysicalType::VARCHAR ||
          StringType::GetCollation(type).empty());
}

bool ConstantInList::Supports(const BoundOperatorExpression& expr) {
  const auto& children = expr.GetChildren();
  if (children.size() < 2 || children.size() - 1 > MAX_CONSTANTS) {
    return false;
  }
  const auto& type = children[0]->GetReturnType();
  return Supports(type) &&
         std::all_of(children.begin() + 1, children.end(),
                     [&](const auto& child) {
                       return child->GetExpressionClass() ==
                                ExpressionClass::BOUND_CONSTANT &&
                              child->GetReturnType() == type;
                     });
}

bool ConstantInList::TryExecute(const BoundOperatorExpression& expr,
                                Vector& left, idx_t count, Vector& result) {
  if (!Supports(expr)) {
    return false;
  }
  const bool negate =
    expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN;
  irs::Resolve<ListTypes>(left.GetType().InternalType(),
                          [&]<typename T> IRS_FORCE_INLINE {
                            Execute<T>(expr, left, count, result, negate);
                          });
  return true;
}

}  // namespace duckdb
