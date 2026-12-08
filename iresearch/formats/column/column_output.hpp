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
#include <cstddef>
#include <cstdint>
#include <duckdb/common/enums/expression_type.hpp>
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

#include "iresearch/utils/assert.hpp"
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

struct OutputArgs {
  uint32_t skip = 0;
  uint32_t take = 0;

  bool operator==(const OutputArgs&) const noexcept = default;
};

constexpr bool IsLength(ColumnOutput output) noexcept {
  return output == ColumnOutput::OctetLength ||
         output == ColumnOutput::Utf8Length;
}

template<ColumnOutput O>
inline constexpr bool kLengthOutput = IsLength(O);

template<ColumnOutput O>
inline constexpr bool kDerivedOutput =
  kLengthOutput<O> || O == ColumnOutput::Substring;

inline std::string_view AsciiSlice(std::string_view value,
                                   OutputArgs args) noexcept {
  return value.substr(std::min<size_t>(args.skip, value.size()), args.take);
}

inline std::string_view Utf8Slice(std::string_view value,
                                  OutputArgs args) noexcept {
  if (args.take == 0) {
    return {};
  }
  const auto* p = value.data();
  const uint64_t end_char = uint64_t{args.skip} + args.take;
  const auto needed =
    static_cast<size_t>(std::min<uint64_t>(value.size(), end_char));
  size_t i = duckdb::Utf8Proc::AsciiPrefix(p, needed);
  if (i == needed) {
    return AsciiSlice(value, args);
  }
  size_t start = args.skip < i ? args.skip : value.size();
  size_t end = value.size();
  uint64_t chars = i;
  for (; i < value.size(); ++i) {
    if ((static_cast<uint8_t>(p[i]) & 0xC0) == 0x80) {
      continue;
    }
    if (chars == args.skip) {
      start = i;
    } else if (chars == end_char) {
      end = i;
      break;
    }
    ++chars;
  }
  return start < end ? std::string_view{p + start, end - start}
                     : std::string_view{};
}

inline constexpr size_t kLengthOutputCount = 2;

template<ColumnOutput O>
  requires kLengthOutput<O>
inline constexpr size_t kLengthSlot = O == ColumnOutput::OctetLength ? 0 : 1;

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
  return ascii ? AsciiSlice(value, args) : Utf8Slice(value, args);
}

constexpr uint64_t SlicedBytes(OutputArgs args, bool ascii) noexcept {
  return args.take == 0 ? 0
                        : (uint64_t{args.skip} + args.take) * (ascii ? 1 : 4);
}

template<typename F>
IRS_FORCE_INLINE decltype(auto) DispatchOutput(ColumnOutput output, F&& f) {
  SDB_ASSERT(output != ColumnOutput::Invalid);
  switch (output) {
    case ColumnOutput::OctetLength:
      return f.template operator()<ColumnOutput::OctetLength>();
    case ColumnOutput::Utf8Length:
      return f.template operator()<ColumnOutput::Utf8Length>();
    case ColumnOutput::Substring:
      return f.template operator()<ColumnOutput::Substring>();
    case ColumnOutput::RowsOnly:
      return f.template operator()<ColumnOutput::RowsOnly>();
    default:
      return f.template operator()<ColumnOutput::Values>();
  }
}

template<ColumnOutput O>
struct Output;

template<>
struct Output<ColumnOutput::OctetLength> {
  IRS_FORCE_INLINE static int64_t Of(std::string_view value) noexcept {
    return static_cast<int64_t>(value.size());
  }

  IRS_FORCE_INLINE static int64_t Of(duckdb::string_t value) noexcept {
    return static_cast<int64_t>(value.GetSize());
  }
};

template<>
struct Output<ColumnOutput::Utf8Length> {
  IRS_FORCE_INLINE static int64_t Of(std::string_view value) noexcept {
    return static_cast<int64_t>(
      duckdb::Utf8CharacterCount(value.data(), value.size()));
  }

  IRS_FORCE_INLINE static int64_t Of(duckdb::string_t value) noexcept {
    return Of(std::string_view{value.GetData(), value.GetSize()});
  }
};

template<ColumnOutput O, typename From, typename To>
  requires kLengthOutput<O>
void WriteLengths(const duckdb::Vector& values, duckdb::idx_t count, From from,
                  To to, duckdb::Vector& out) {
  auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(out);
  auto& validity = duckdb::FlatVector::ValidityMutable(out);
  if (values.GetVectorType() == duckdb::VectorType::FLAT_VECTOR &&
      duckdb::FlatVector::Validity(values).CannotHaveNull() &&
      validity.CannotHaveNull()) {
    const auto* strings = duckdb::FlatVector::GetData<duckdb::string_t>(values);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      data[to(i)] = Output<O>::Of(strings[from(i)]);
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
      data[row] = Output<O>::Of(strings[at]);
      validity.SetValid(row);
    } else {
      validity.SetInvalid(row);
    }
  }
}

IRS_FORCE_INLINE inline duckdb::string_t SliceOf(duckdb::string_t value,
                                                 OutputArgs args,
                                                 bool ascii) noexcept {
  const auto slice =
    Slice(std::string_view{value.GetData(), value.GetSize()}, args, ascii);
  return {slice.data(), static_cast<uint32_t>(slice.size())};
}

template<typename From, typename To>
void WriteSlices(const duckdb::Vector& values, duckdb::idx_t count, From from,
                 To to, duckdb::Vector& out, OutputArgs args, bool ascii) {
  duckdb::StringVector::AddHeapReference(out, values);
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(out);
  auto& validity = duckdb::FlatVector::ValidityMutable(out);
  duckdb::UnifiedVectorFormat format;
  values.ToUnifiedFormat(format);
  const auto* strings =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
  for (duckdb::idx_t i = 0; i < count; ++i) {
    const auto at = format.sel->get_index(from(i));
    const auto row = to(i);
    if (format.validity.RowIsValid(at)) {
      data[row] = SliceOf(strings[at], args, ascii);
      validity.SetValid(row);
    } else {
      validity.SetInvalid(row);
    }
  }
}

template<ColumnOutput O, typename From, typename To>
  requires kDerivedOutput<O>
void WriteOutput(const duckdb::Vector& values, duckdb::idx_t count, From from,
                 To to, duckdb::Vector& out, OutputArgs args) {
  if constexpr (O == ColumnOutput::Substring) {
    WriteSlices(values, count, from, to, out, args, false);
  } else {
    WriteLengths<O>(values, count, from, to, out);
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
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return {};
  }
  const auto& fn = expr.Cast<duckdb::BoundFunctionExpression>();
  const auto& children = fn.GetChildren();
  if (children.empty()) {
    return {};
  }
  const auto input = children[0]->GetReturnType().id();
  if (input != duckdb::LogicalTypeId::VARCHAR &&
      input != duckdb::LogicalTypeId::BLOB) {
    return {};
  }
  const std::string_view name = fn.Function().GetName().GetIdentifierName();
  const auto result = fn.GetReturnType().id();
  if (children.size() == 1) {
    if (result != duckdb::LogicalTypeId::BIGINT) {
      return {};
    }
    if (name == "octet_length") {
      return {.output = ColumnOutput::OctetLength};
    }
    if (name == "length" || name == "len" || name == "char_length" ||
        name == "character_length") {
      return {.output = input == duckdb::LogicalTypeId::VARCHAR
                          ? ColumnOutput::Utf8Length
                          : ColumnOutput::OctetLength};
    }
    return {};
  }
  if (input != duckdb::LogicalTypeId::VARCHAR ||
      result != duckdb::LogicalTypeId::VARCHAR) {
    return {};
  }
  int64_t first = 1;
  int64_t count = 0;
  if (name == "left" && children.size() == 2) {
    if (!ConstantArgument(*children[1], count)) {
      return {};
    }
  } else if ((name == "substring" || name == "substr") &&
             children.size() == 3) {
    if (!ConstantArgument(*children[1], first) ||
        !ConstantArgument(*children[2], count)) {
      return {};
    }
  } else {
    return {};
  }
  constexpr int64_t kMax = std::numeric_limits<uint32_t>::max();
  if (first < 1 || first > kMax || count < 0 || first - 1 > kMax - count) {
    return {};
  }
  return {.output = ColumnOutput::Substring,
          .args = {.skip = static_cast<uint32_t>(first - 1),
                   .take = static_cast<uint32_t>(count)}};
}

struct LengthComparison {
  ColumnOutput output = ColumnOutput::Invalid;
  duckdb::ExpressionType comparison = duckdb::ExpressionType::INVALID;
  int64_t constant = 0;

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

inline LengthComparison LengthComparisonOf(const duckdb::Expression& expr) {
  const auto* filter = &expr;
  if (const auto child =
        duckdb::ExpressionFilter::GetOptionalFilterChild(expr)) {
    filter = child.get();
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
  if (constant_side->GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_CONSTANT) {
    return {};
  }
  const auto output = OutputOf(*length_side).output;
  if (!IsLength(output) ||
      !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(
        *length_side->Cast<duckdb::BoundFunctionExpression>()
           .GetChildren()[0])) {
    return {};
  }
  const auto& value =
    constant_side->Cast<duckdb::BoundConstantExpression>().GetValue();
  if (value.IsNull() || value.type().id() != duckdb::LogicalTypeId::BIGINT) {
    return {};
  }
  return {
    .output = output,
    .comparison = comparison,
    .constant = value.GetValue<int64_t>(),
  };
}

}  // namespace irs
