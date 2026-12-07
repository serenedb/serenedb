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

#include <cstddef>
#include <cstdint>
#include <duckdb/common/enums/expression_type.hpp>
#include <duckdb/common/types.hpp>
#include <duckdb/common/types/string_type.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/function/scalar/string_common.hpp>
#include <duckdb/planner/expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <optional>
#include <string_view>
#include <utility>

#include "iresearch/utils/shared.hpp"

namespace irs {

enum class StringLength : uint8_t {
  Chars,
  Bytes,
};

inline constexpr size_t kStringLengthCount = 2;

IRS_FORCE_INLINE inline int64_t LengthOf(StringLength length,
                                         std::string_view value) noexcept {
  return static_cast<int64_t>(
    length == StringLength::Bytes
      ? value.size()
      : duckdb::Utf8CharacterCount(value.data(), value.size()));
}

IRS_FORCE_INLINE inline int64_t LengthOf(StringLength length,
                                         duckdb::string_t value) noexcept {
  return LengthOf(length, std::string_view{value.GetData(), value.GetSize()});
}

template<typename F>
IRS_FORCE_INLINE decltype(auto) DispatchLength(StringLength length, F&& f) {
  if (length == StringLength::Chars) {
    return f.template operator()<StringLength::Chars>();
  }
  return f.template operator()<StringLength::Bytes>();
}

inline std::optional<StringLength> StringLengthOf(
  const duckdb::BoundFunctionExpression& fn) {
  const auto& children = fn.GetChildren();
  if (children.size() != 1 ||
      fn.GetReturnType().id() != duckdb::LogicalTypeId::BIGINT) {
    return std::nullopt;
  }
  const auto input = children[0]->GetReturnType().id();
  if (input != duckdb::LogicalTypeId::VARCHAR &&
      input != duckdb::LogicalTypeId::BLOB) {
    return std::nullopt;
  }
  const std::string_view name = fn.Function().GetName().GetIdentifierName();
  if (name == "octet_length") {
    return StringLength::Bytes;
  }
  if (name == "length" || name == "len" || name == "char_length" ||
      name == "character_length") {
    return input == duckdb::LogicalTypeId::VARCHAR ? StringLength::Chars
                                                   : StringLength::Bytes;
  }
  return std::nullopt;
}

class ColumnExpression {
 public:
  static std::optional<ColumnExpression> Of(const duckdb::Expression& expr) {
    if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
      return std::nullopt;
    }
    const auto length =
      StringLengthOf(expr.Cast<duckdb::BoundFunctionExpression>());
    if (!length) {
      return std::nullopt;
    }
    return ColumnExpression{*length};
  }

  static duckdb::LogicalType Type() { return duckdb::LogicalType::BIGINT; }

  StringLength Length() const noexcept { return _length; }

  template<typename From, typename To>
  void Evaluate(const duckdb::Vector& values, duckdb::idx_t count, From from,
                To to, duckdb::Vector& out) const {
    duckdb::UnifiedVectorFormat format;
    values.ToUnifiedFormat(format);
    const auto* strings =
      duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
    auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(out);
    auto& validity = duckdb::FlatVector::ValidityMutable(out);
    DispatchLength(_length, [&]<StringLength L>() {
      for (duckdb::idx_t i = 0; i < count; ++i) {
        const auto at = format.sel->get_index(from(i));
        const auto row = to(i);
        if (format.validity.RowIsValid(at)) {
          data[row] = LengthOf(L, strings[at]);
          validity.SetValid(row);
        } else {
          validity.SetInvalid(row);
        }
      }
    });
  }

  bool operator==(const ColumnExpression&) const = default;

 private:
  explicit ColumnExpression(StringLength length) noexcept : _length{length} {}

  StringLength _length;
};

struct LengthComparison {
  StringLength length;
  duckdb::ExpressionType comparison;
  int64_t constant;

  std::optional<bool> Emptiness() const noexcept {
    switch (comparison) {
      case duckdb::ExpressionType::COMPARE_EQUAL:
      case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
        return constant == 0 ? std::optional<bool>{true} : std::nullopt;
      case duckdb::ExpressionType::COMPARE_LESSTHAN:
        return constant == 1 ? std::optional<bool>{true} : std::nullopt;
      case duckdb::ExpressionType::COMPARE_NOTEQUAL:
      case duckdb::ExpressionType::COMPARE_GREATERTHAN:
        return constant == 0 ? std::optional<bool>{false} : std::nullopt;
      case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return constant == 1 ? std::optional<bool>{false} : std::nullopt;
      default:
        return std::nullopt;
    }
  }

  template<typename Visit>
  IRS_FORCE_INLINE decltype(auto) Resolve(Visit&& visit) const {
    const auto c = constant;
    switch (comparison) {
      case duckdb::ExpressionType::COMPARE_EQUAL:
        return visit([c](int64_t v) { return v == c; });
      case duckdb::ExpressionType::COMPARE_NOTEQUAL:
        return visit([c](int64_t v) { return v != c; });
      case duckdb::ExpressionType::COMPARE_LESSTHAN:
        return visit([c](int64_t v) { return v < c; });
      case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
        return visit([c](int64_t v) { return v <= c; });
      case duckdb::ExpressionType::COMPARE_GREATERTHAN:
        return visit([c](int64_t v) { return v > c; });
      default:
        return visit([c](int64_t v) { return v >= c; });
    }
  }
};

inline std::optional<LengthComparison> LengthComparisonOf(
  const duckdb::Expression& expr) {
  const auto* filter = &expr;
  if (const auto child =
        duckdb::ExpressionFilter::GetOptionalFilterChild(expr)) {
    filter = child.get();
  }
  if (filter->GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return std::nullopt;
  }
  const auto& fn = filter->Cast<duckdb::BoundFunctionExpression>();
  auto comparison = fn.GetExpressionType();
  switch (comparison) {
    case duckdb::ExpressionType::COMPARE_EQUAL:
    case duckdb::ExpressionType::COMPARE_NOTEQUAL:
    case duckdb::ExpressionType::COMPARE_LESSTHAN:
    case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case duckdb::ExpressionType::COMPARE_GREATERTHAN:
    case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      break;
    default:
      return std::nullopt;
  }
  if (fn.GetChildren().size() != 2) {
    return std::nullopt;
  }
  const auto* length_side = fn.GetChildren()[0].get();
  const auto* constant_side = fn.GetChildren()[1].get();
  if (length_side->GetExpressionClass() ==
      duckdb::ExpressionClass::BOUND_CONSTANT) {
    std::swap(length_side, constant_side);
    comparison = duckdb::FlipComparisonExpression(comparison);
  }
  if (length_side->GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_FUNCTION ||
      constant_side->GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_CONSTANT) {
    return std::nullopt;
  }
  const auto& length_fn = length_side->Cast<duckdb::BoundFunctionExpression>();
  const auto length = StringLengthOf(length_fn);
  if (!length || !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(
                   *length_fn.GetChildren()[0])) {
    return std::nullopt;
  }
  const auto& value =
    constant_side->Cast<duckdb::BoundConstantExpression>().GetValue();
  if (value.IsNull() || value.type().id() != duckdb::LogicalTypeId::BIGINT) {
    return std::nullopt;
  }
  return LengthComparison{
    .length = *length,
    .comparison = comparison,
    .constant = value.GetValue<int64_t>(),
  };
}

}  // namespace irs
