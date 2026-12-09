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

#include <algorithm>
#include <array>
#include <core_functions/scalar/string_functions.hpp>
#include <cstddef>
#include <cstdint>
#include <duckdb/common/enums/expression_type.hpp>
#include <duckdb/common/operator/comparison_operators.hpp>
#include <duckdb/common/swar.hpp>
#include <duckdb/common/types.hpp>
#include <duckdb/common/types/string_type.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <duckdb/function/scalar/string_common.hpp>
#include <duckdb/planner/expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>

#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {

enum class ColumnOutput : uint8_t {
  Values,
  OctetLength,
  Utf8Length,
  Substring,
  RowsOnly,
  Invalid,
};

inline constexpr std::array kScanOutputs{
  ColumnOutput::Values, ColumnOutput::OctetLength, ColumnOutput::Utf8Length,
  ColumnOutput::Substring, ColumnOutput::RowsOnly};

template<>
struct AxisFor<ColumnOutput> {
  using Type = ArrayAxis<kScanOutputs>;
};

struct OutputArgs {
  uint32_t skip = 0;
  uint32_t take = 0;

  bool operator==(const OutputArgs&) const noexcept = default;
};

constexpr bool IsLength(ColumnOutput output) noexcept {
  return output == ColumnOutput::OctetLength ||
         output == ColumnOutput::Utf8Length;
}

constexpr bool IsDerived(ColumnOutput output) noexcept {
  return IsLength(output) || output == ColumnOutput::Substring;
}

inline constexpr size_t kLengthOutputCount = 2;

template<ColumnOutput O>
consteval size_t LengthSlot() {
  static_assert(IsLength(O));
  return O == ColumnOutput::OctetLength ? 0 : 1;
}

constexpr ColumnOutput ForSegment(ColumnOutput output, bool ascii) noexcept {
  return output == ColumnOutput::Utf8Length && ascii ? ColumnOutput::OctetLength
                                                     : output;
}

inline duckdb::LogicalType OutputType(ColumnOutput output,
                                      const duckdb::LogicalType& column) {
  return IsLength(output) ? duckdb::LogicalType::BIGINT : column;
}

inline std::string_view Slice(std::string_view value, OutputArgs args,
                              bool ascii) noexcept {
  return ascii
           ? value.substr(std::min<size_t>(args.skip, value.size()), args.take)
           : duckdb::SubstringCodePoints(value, args.skip, args.take);
}

template<ColumnOutput O>
struct Output;

template<>
struct Output<ColumnOutput::OctetLength> {
  IRS_FORCE_INLINE static int64_t Of(duckdb::string_t value) noexcept {
    return static_cast<int64_t>(value.GetSize());
  }
};

IRS_FORCE_INLINE inline uint8_t LeadByteFlags(uint64_t word) noexcept {
  return static_cast<uint8_t>(duckdb::SwarWord::PackFlags(
    ~duckdb::Utf8ContinuationBytes(word) & duckdb::SwarWord::MSB));
}

template<>
struct Output<ColumnOutput::Utf8Length> {
  IRS_FORCE_INLINE static int64_t Of(std::string_view value) noexcept {
    return static_cast<int64_t>(
      duckdb::Utf8CharacterCount(value.data(), value.size()));
  }

  IRS_FORCE_INLINE static int64_t Of(duckdb::string_t value) noexcept {
    return Of(value.AsView());
  }
};

template<typename T, typename From, typename To, typename Map>
void WriteMapped(const duckdb::Vector& values, duckdb::idx_t count, From from,
                 To to, duckdb::Vector& out, Map&& map) {
  auto* data = duckdb::FlatVector::GetDataMutable<T>(out);
  auto& validity = duckdb::FlatVector::ValidityMutable(out);
  if (values.GetVectorType() == duckdb::VectorType::FLAT_VECTOR &&
      duckdb::FlatVector::Validity(values).CannotHaveNull() &&
      validity.CannotHaveNull()) {
    const auto* strings = duckdb::FlatVector::GetData<duckdb::string_t>(values);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      data[to(i)] = map(strings[from(i)]);
    }
    return;
  }
  duckdb::UnifiedVectorFormat format;
  values.ToUnifiedFormat(format);
  const auto* strings =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
  for (duckdb::idx_t i = 0; i < count; ++i) {
    const auto at = format.sel->get_index(from(i));
    const auto row = to(i);
    if (format.validity.RowIsValid(at)) {
      data[row] = map(strings[at]);
      validity.SetValid(row);
    } else {
      validity.SetInvalid(row);
    }
  }
}

template<ColumnOutput O, typename From, typename To>
void WriteLengths(const duckdb::Vector& values, duckdb::idx_t count, From from,
                  To to, duckdb::Vector& out) {
  static_assert(IsLength(O));
  WriteMapped<int64_t>(values, count, from, to, out,
                       [](duckdb::string_t value) IRS_FORCE_INLINE {
                         return Output<O>::Of(value);
                       });
}

IRS_FORCE_INLINE inline duckdb::string_t SliceOf(duckdb::string_t value,
                                                 OutputArgs args,
                                                 bool ascii) noexcept {
  return duckdb::string_t{Slice(value.AsView(), args, ascii)};
}

template<typename From, typename To>
void WriteSlices(const duckdb::Vector& values, duckdb::idx_t count, From from,
                 To to, duckdb::Vector& out, OutputArgs args, bool ascii) {
  duckdb::StringVector::AddHeapReference(out, values);
  WriteMapped<duckdb::string_t>(
    values, count, from, to, out,
    [args, ascii](duckdb::string_t value)
      IRS_FORCE_INLINE { return SliceOf(value, args, ascii); });
}

template<ColumnOutput O, typename From, typename To>
void WriteOutput(const duckdb::Vector& values, duckdb::idx_t count, From from,
                 To to, duckdb::Vector& out, OutputArgs args, bool ascii) {
  static_assert(IsDerived(O));
  if constexpr (O == ColumnOutput::Substring) {
    WriteSlices(values, count, from, to, out, args, ascii);
  } else {
    Resolve(ForSegment(O, ascii) != O, [&]<bool kBytes>() IRS_FORCE_INLINE {
      WriteLengths<kBytes ? ColumnOutput::OctetLength : O>(values, count, from,
                                                           to, out);
    });
  }
}

struct OutputSpec {
  ColumnOutput output = ColumnOutput::Invalid;
  OutputArgs args;

  bool operator==(const OutputSpec&) const noexcept = default;
};

inline constexpr OutputSpec kValuesOutput{.output = ColumnOutput::Values};

inline bool ConstantArgument(const duckdb::Expression& expr, int64_t& value) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONSTANT) {
    return false;
  }
  const auto& constant =
    expr.Cast<duckdb::BoundConstantExpression>().GetValue();
  if (constant.IsNull() ||
      constant.type().id() != duckdb::LogicalTypeId::BIGINT) {
    return false;
  }
  value = constant.GetValue<int64_t>();
  return true;
}

inline OutputSpec OutputOf(const duckdb::Expression& expr) {
  if (duckdb::ExpressionFilter::GetByteLengthInput(expr)) {
    return {.output = ColumnOutput::OctetLength};
  }
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return {};
  }
  const auto& fn = expr.Cast<duckdb::BoundFunctionExpression>();
  const auto& children = fn.GetChildren();
  const auto& name = fn.Function().GetName();
  const auto result = fn.GetReturnType().id();
  if (children.size() == 1) {
    if (children[0]->GetReturnType().id() != duckdb::LogicalTypeId::VARCHAR ||
        result != duckdb::LogicalTypeId::BIGINT ||
        !duckdb::ExpressionFilter::IsCharacterLength(name)) {
      return {};
    }
    return {.output = ColumnOutput::Utf8Length};
  }
  if (result != duckdb::LogicalTypeId::VARCHAR ||
      !duckdb::ExpressionFilter::IsStringSlice(expr)) {
    return {};
  }
  const bool left = name == duckdb::LeftFun::Name;
  if (children.size() != (left ? 2 : 3)) {
    return {};
  }
  const auto argument = [&](size_t i) {
    return children[i]
      ->Cast<duckdb::BoundConstantExpression>()
      .GetValue()
      .GetValue<int64_t>();
  };
  const int64_t first = left ? 1 : argument(1);
  const int64_t count = argument(children.size() - 1);
  constexpr int64_t kMax = std::numeric_limits<uint32_t>::max();
  if (first < 1 || first > kMax || count < 0 || first - 1 > kMax - count) {
    return {};
  }
  return {.output = ColumnOutput::Substring,
          .args = {.skip = static_cast<uint32_t>(first - 1),
                   .take = static_cast<uint32_t>(count)}};
}

struct ComparisonAxis
  : Axis<duckdb::ExpressionType::COMPARE_EQUAL,
         duckdb::ExpressionType::COMPARE_NOTEQUAL,
         duckdb::ExpressionType::COMPARE_LESSTHAN,
         duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO,
         duckdb::ExpressionType::COMPARE_GREATERTHAN,
         duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO> {
  static constexpr duckdb::ExpressionType Of(
    duckdb::ExpressionType comparison) noexcept {
    return comparison;
  }

  template<duckdb::ExpressionType K, typename F>
  IRS_FORCE_INLINE static decltype(auto) Call(F&& f) {
    using enum duckdb::ExpressionType;
    if constexpr (K == COMPARE_EQUAL) {
      return std::forward<F>(f).template operator()<duckdb::Equals>();
    } else if constexpr (K == COMPARE_NOTEQUAL) {
      return std::forward<F>(f).template operator()<duckdb::NotEquals>();
    } else if constexpr (K == COMPARE_LESSTHAN) {
      return std::forward<F>(f).template operator()<duckdb::LessThan>();
    } else if constexpr (K == COMPARE_LESSTHANOREQUALTO) {
      return std::forward<F>(f).template operator()<duckdb::LessThanEquals>();
    } else if constexpr (K == COMPARE_GREATERTHAN) {
      return std::forward<F>(f).template operator()<duckdb::GreaterThan>();
    } else {
      return std::forward<F>(f)
        .template operator()<duckdb::GreaterThanEquals>();
    }
  }
};

struct LengthComparison {
  ColumnOutput output = ColumnOutput::Invalid;
  duckdb::ExpressionType comparison = duckdb::ExpressionType::INVALID;
  int64_t constant = 0;
  std::optional<bool> emptiness;

  template<typename Visit>
  IRS_FORCE_INLINE decltype(auto) Resolve(Visit&& visit) const {
    return irs::Resolve<ComparisonAxis>(
      comparison, [&]<typename Op>() IRS_FORCE_INLINE -> decltype(auto) {
        return visit([c = constant](int64_t v)
                       IRS_FORCE_INLINE { return Op::Operation(v, c); });
      });
  }
};

inline LengthComparison LengthComparisonOf(const duckdb::Expression& expr) {
  const auto* filter = &expr;
  if (const auto child =
        duckdb::ExpressionFilter::GetOptionalFilterChild(expr)) {
    filter = child.get();
  }
  bool empty = false;
  if (const auto input =
        duckdb::ExpressionFilter::GetEmptinessInput(*filter, empty)) {
    if (!duckdb::ExpressionFilter::IsSimpleFilterColumnRef(*input)) {
      return {};
    }
    return {
      .output = ColumnOutput::OctetLength,
      .comparison = empty ? duckdb::ExpressionType::COMPARE_EQUAL
                          : duckdb::ExpressionType::COMPARE_GREATERTHAN,
      .emptiness = empty,
    };
  }
  if (filter->GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return {};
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
      return {};
  }
  if (fn.GetChildren().size() != 2) {
    return {};
  }
  const auto* length_side = fn.GetChildren()[0].get();
  const auto* constant_side = fn.GetChildren()[1].get();
  if (length_side->GetExpressionClass() ==
      duckdb::ExpressionClass::BOUND_CONSTANT) {
    std::swap(length_side, constant_side);
    comparison = duckdb::FlipComparisonExpression(comparison);
  }
  const auto output = OutputOf(*length_side).output;
  int64_t constant = 0;
  if (!IsLength(output) ||
      !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(
        *length_side->Cast<duckdb::BoundFunctionExpression>()
           .GetChildren()[0]) ||
      !ConstantArgument(*constant_side, constant)) {
    return {};
  }
  return {
    .output = output,
    .comparison = comparison,
    .constant = constant,
  };
}

enum class ScanReads : uint8_t {
  Values,
  OctetLengths,
  Utf8Lengths,
  Emptiness,
};

inline ScanReads ReadsOf(ColumnOutput output,
                         const LengthComparison* filter) noexcept {
  const auto lengths = [](ColumnOutput length) noexcept {
    return length == ColumnOutput::OctetLength ? ScanReads::OctetLengths
                                               : ScanReads::Utf8Lengths;
  };
  if (!filter) {
    return IsLength(output) ? lengths(output) : ScanReads::Values;
  }
  if (filter->output == ColumnOutput::Invalid) {
    return ScanReads::Values;
  }
  if (output == ColumnOutput::RowsOnly) {
    return filter->emptiness ? ScanReads::Emptiness : lengths(filter->output);
  }
  return IsLength(output) && (filter->emptiness || output == filter->output)
           ? lengths(output)
           : ScanReads::Values;
}

}  // namespace irs
