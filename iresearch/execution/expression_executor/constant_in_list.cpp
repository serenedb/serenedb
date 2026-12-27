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

#include "iresearch/execution/constant_in_list.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <ranges>

#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/type_util.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

auto Literals(const BoundOperatorExpression& expr) {
  return expr.GetChildren() | std::views::drop(1) |
         std::views::transform([](const auto& child) -> const Value& {
           return downCast<BoundConstantExpression>(*child).GetValue();
         });
}

template<typename T>
class TypedInList final : public ConstantInList {
 public:
  explicit TypedInList(const BoundOperatorExpression& expr)
    : ConstantInList(expr) {
    for (const auto& literal : Literals(expr)) {
      if (!literal.IsNull()) {
        constants.push_back(literal.template GetValueUnsafe<T>());
      }
    }
  }

 private:
  static constexpr idx_t WORD_ROWS = RowMask::WORD_ROWS;

  RowMask Match(const Vector& values, const RowMask& valid) const override {
    UnifiedVectorFormat format;
    values.ToUnifiedFormat(format);
    const auto* data = UnifiedVectorFormat::GetData<T>(format);
    return RowMask::OfWords(valid.size(), [&](idx_t word) {
      const auto rows = valid.data()[word];
      if (rows == 0) {
        return uint64_t(0);
      }
      const auto first = word * WORD_ROWS;
      const auto word_rows = std::min<idx_t>(valid.size() - first, WORD_ROWS);
      if (!format.sel->IsSet() && word_rows == WORD_ROWS) {
        return MatchWord(data + first, rows);
      }
      std::array<T, WORD_ROWS> gathered;
      for (idx_t i = 0; i < word_rows; i++) {
        gathered[i] = data[format.sel->get_index(first + i)];
      }
      return MatchWord(gathered.data(), rows);
    });
  }

  uint64_t MatchWord(const T* values, uint64_t valid) const {
    std::array<bool, WORD_ROWS> matches = {};
    for (const auto& constant : constants) {
      for (idx_t i = 0; i < WORD_ROWS; i++) {
        matches[i] |= Equals::Operation<T>(values[i], constant);
      }
    }
    return RowMask::Pack(matches.data()) & valid;
  }

  std::vector<T> constants;
};

template<>
uint64_t TypedInList<string_t>::MatchWord(const string_t* values,
                                          uint64_t valid) const {
  using Halves = std::array<uint64_t, 2>;
  static_assert(sizeof(Halves) == sizeof(string_t));
  std::array<Halves, WORD_ROWS> halves;
  std::memcpy(halves.data(), values, sizeof(halves));
  uint64_t found = 0;
  for (const auto& constant : constants) {
    const auto wanted = std::bit_cast<Halves>(constant);
    const auto compared = constant.IsInlined() ? ~uint64_t(0) : uint64_t(0);
    std::array<bool, WORD_ROWS> matches;
    for (idx_t i = 0; i < WORD_ROWS; i++) {
      matches[i] = ((halves[i][0] ^ wanted[0]) |
                    ((halves[i][1] ^ wanted[1]) & compared)) == 0;
    }
    const auto rows = RowMask::Pack(matches.data()) & valid;
    if (constant.IsInlined()) {
      found |= rows;
      continue;
    }
    irs::ForEachSetBit(rows & ~found, [&](uint32_t row) {
      found |= uint64_t(Equals::Operation(values[row], constant)) << row;
    });
  }
  return found;
}

}  // namespace

ConstantInList::ConstantInList(const BoundOperatorExpression& expr)
  : is_negated(expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN),
    has_null(absl::c_any_of(
      Literals(expr), [](const Value& literal) { return literal.IsNull(); })) {}

bool ConstantInList::Supports(const LogicalType& type) {
  const auto physical_type = type.InternalType();
  if (physical_type == PhysicalType::VARCHAR) {
    return StringType::GetCollation(type).empty();
  }
  return TypeIsConstantSize(physical_type) &&
         physical_type != PhysicalType::INTERVAL;
}

bool ConstantInList::Supports(const BoundOperatorExpression& expr) {
  const auto& children = expr.GetChildren();
  if (children.size() < 2 || children.size() - 1 > MAX_CONSTANTS) {
    return false;
  }
  const auto& type = children[0]->GetReturnType();
  return Supports(type) &&
         absl::c_all_of(children | std::views::drop(1), [&](const auto& child) {
           return child->GetExpressionClass() ==
                    ExpressionClass::BOUND_CONSTANT &&
                  child->GetReturnType() == type;
         });
}

std::unique_ptr<ConstantInList> ConstantInList::TryCreate(
  const BoundOperatorExpression& expr) {
  if (!Supports(expr)) {
    return nullptr;
  }
  return VisitPhysicalType<true>(
    expr.GetChildren()[0]->GetReturnType().InternalType(),
    [&]<typename T>() -> std::unique_ptr<ConstantInList> {
      using Stored = std::conditional_t<std::is_same_v<T, bool>, int8_t, T>;
      return std::make_unique<TypedInList<Stored>>(expr);
    });
}

void ConstantInList::Execute(const Vector& values, idx_t count,
                             Vector& result) const {
  const bool is_constant =
    values.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const auto valid = RowMask::OfValid(values, is_constant ? 1 : count);
  const auto accepted = Match(values, valid);
  auto refused = valid;
  refused -= accepted;
  auto null_rows = ~valid;
  if (has_null) {
    null_rows |= refused;
  }
  VectorOperations::SetBooleans(result, is_negated ? refused : accepted);
  VectorOperations::SetNull(result, null_rows);
  if (is_constant) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
}

}  // namespace duckdb
