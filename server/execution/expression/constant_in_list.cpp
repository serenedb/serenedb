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

#include <array>
#include <span>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/operator.hpp"

namespace duckdb {
namespace {

template<typename T>
IRS_NO_INLINE void Execute(const BoundOperatorExpression& expr, Vector& left,
                           idx_t count, Vector& result, bool negate) {
  std::array<T, ConstantInList::MAX_CONSTANTS> constants;
  idx_t size = 0;
  bool has_null = false;
  const auto& children = expr.GetChildren();
  for (idx_t i = 1; i < children.size(); i++) {
    auto& value = downCast<BoundConstantExpression>(*children[i]).GetValue();
    if (value.IsNull()) {
      has_null = true;
      continue;
    }
    constants[size++] = value.GetValueUnsafe<T>();
  }
  const auto values = std::span{constants}.first(size);
  const auto found = [&](const T& value) {
    bool match = false;
    for (const auto& constant : values) {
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
  auto writer = FlatVector::Writer<bool>(result, count);
  const auto entries = left.Values<T>();
  for (idx_t row = 0; row < count; ++row) {
    const auto entry = entries[row];
    if (!entry.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const bool match = found(entry.GetValue());
    if (!match && has_null) {
      writer.WriteNull();
      continue;
    }
    writer.WriteValue(match != negate);
  }
}

}  // namespace

bool ConstantInList::Supports(const LogicalType& type) {
  switch (type.InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
    case PhysicalType::INT16:
    case PhysicalType::INT32:
    case PhysicalType::INT64:
    case PhysicalType::INT128:
    case PhysicalType::UINT8:
    case PhysicalType::UINT16:
    case PhysicalType::UINT32:
    case PhysicalType::UINT64:
    case PhysicalType::UINT128:
    case PhysicalType::FLOAT:
    case PhysicalType::DOUBLE:
      return true;
    case PhysicalType::VARCHAR:
      return StringType::GetCollation(type).empty();
    default:
      return false;
  }
}

bool ConstantInList::Supports(const BoundOperatorExpression& expr) {
  const auto& children = expr.GetChildren();
  if (children.size() < 2 || children.size() - 1 > MAX_CONSTANTS) {
    return false;
  }
  const auto& type = children[0]->GetReturnType();
  if (!Supports(type)) {
    return false;
  }
  for (idx_t i = 1; i < children.size(); ++i) {
    if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
        children[i]->GetReturnType() != type) {
      return false;
    }
  }
  return true;
}

void ConstantInList::Run(const BoundOperatorExpression& expr, Vector& left,
                         idx_t count, Vector& result) {
  const auto& type = left.GetType();
  const bool negate =
    expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN;
  switch (type.InternalType()) {
    case PhysicalType::BOOL:
      return Execute<bool>(expr, left, count, result, negate);
    case PhysicalType::INT8:
      return Execute<int8_t>(expr, left, count, result, negate);
    case PhysicalType::INT16:
      return Execute<int16_t>(expr, left, count, result, negate);
    case PhysicalType::INT32:
      return Execute<int32_t>(expr, left, count, result, negate);
    case PhysicalType::INT64:
      return Execute<int64_t>(expr, left, count, result, negate);
    case PhysicalType::INT128:
      return Execute<hugeint_t>(expr, left, count, result, negate);
    case PhysicalType::UINT8:
      return Execute<uint8_t>(expr, left, count, result, negate);
    case PhysicalType::UINT16:
      return Execute<uint16_t>(expr, left, count, result, negate);
    case PhysicalType::UINT32:
      return Execute<uint32_t>(expr, left, count, result, negate);
    case PhysicalType::UINT64:
      return Execute<uint64_t>(expr, left, count, result, negate);
    case PhysicalType::UINT128:
      return Execute<uhugeint_t>(expr, left, count, result, negate);
    case PhysicalType::FLOAT:
      return Execute<float>(expr, left, count, result, negate);
    case PhysicalType::DOUBLE:
      return Execute<double>(expr, left, count, result, negate);
    case PhysicalType::VARCHAR:
      return Execute<string_t>(expr, left, count, result, negate);
    default:
      SDB_UNREACHABLE();
  }
}

}  // namespace duckdb
