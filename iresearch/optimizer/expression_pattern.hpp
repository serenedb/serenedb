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

#include <absl/algorithm/container.h>

#include <concepts>
#include <cstdint>
#include <functional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/planner/expression.hpp"

namespace duckdb {

using ExpressionBindings = std::vector<std::reference_wrapper<Expression>>;

constexpr uint64_t Classes(std::same_as<ExpressionClass> auto... classes) {
  return ((uint64_t{1} << std::to_underlying(classes)) | ...);
}

struct TypePattern {
  enum class Is : uint8_t {
    Any,
    Id,
    Plain,
    PlainInteger64,
    Numeric,
    Integral,
  };

  bool Fits(const LogicalType& type) const;

  Is is = Is::Any;
  LogicalTypeId id = LogicalTypeId::INVALID;
};

struct ExpressionPattern {
  enum class Is : uint8_t {
    Any,
    Foldable,
    Stable,
    Cast,
    NotNull,
  };
  enum class Children : uint8_t {
    Ignored,
    All,
    First,
    AllInAnyOrder,
    SomeInAnyOrder,
  };

  constexpr bool FitsClass(ExpressionClass expression_class) const noexcept {
    return classes == 0 || (classes & Classes(expression_class)) != 0;
  }
  constexpr bool FitsType(ExpressionType expression_type) const noexcept {
    return types.empty() || absl::c_contains(types, expression_type);
  }

  bool Match(Expression& expr, ExpressionBindings& bindings) const;

  uint64_t classes = 0;
  std::span<const ExpressionType> types;
  std::span<const std::string_view> functions;
  std::span<const ExpressionPattern> children;
  Children match = Children::Ignored;
  Is is = Is::Any;
  TypePattern type;
};

inline constexpr TypePattern kText{.is = TypePattern::Is::Id,
                                   .id = LogicalTypeId::VARCHAR};
inline constexpr ExpressionPattern kTextConstant{
  .classes = Classes(ExpressionClass::BOUND_CONSTANT),
  .is = ExpressionPattern::Is::NotNull,
  .type = kText,
};

inline constexpr ExpressionType kComparisons[] = {
  ExpressionType::COMPARE_EQUAL,
  ExpressionType::COMPARE_NOTEQUAL,
  ExpressionType::COMPARE_LESSTHAN,
  ExpressionType::COMPARE_GREATERTHAN,
  ExpressionType::COMPARE_LESSTHANOREQUALTO,
  ExpressionType::COMPARE_GREATERTHANOREQUALTO,
  ExpressionType::COMPARE_DISTINCT_FROM,
  ExpressionType::COMPARE_NOT_DISTINCT_FROM,
};
inline constexpr ExpressionType kEqual[] = {ExpressionType::COMPARE_EQUAL};

}  // namespace duckdb
