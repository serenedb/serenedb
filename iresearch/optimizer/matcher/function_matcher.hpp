////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/planner/expression.hpp"

namespace duckdb {

class BoundFunctionExpression;

//! The name of the function that an alias such as add stands for, or the
//! function's own name
std::string_view PrimaryName(const BoundFunctionExpression& function);

//! Matches the overloads of some functions, under any of their names, whose
//! first arguments have the given types, LogicalTypeId::ANY for any type
class FunctionMatcher {
 public:
  FunctionMatcher(std::span<const std::string_view> names,
                  std::span<const LogicalTypeId> arguments);

  FunctionMatcher&& Or(std::span<const std::string_view> names,
                       std::span<const LogicalTypeId> arguments) &&;

  std::vector<std::string_view> Names() const;

  bool Match(const Identifier& name,
             std::span<const std::unique_ptr<Expression>> arguments) const {
    return absl::c_any_of(_overloads, [&](const Overloads& overloads) {
      return overloads.Take(arguments) && overloads.Named(name);
    });
  }

 private:
  struct Overloads {
    std::vector<std::string_view> names;
    std::vector<LogicalTypeId> types;

    bool Named(const Identifier& name) const {
      return absl::c_any_of(
        names, [&](std::string_view known) { return name == known; });
    }

    bool Take(std::span<const std::unique_ptr<Expression>> arguments) const {
      return arguments.size() >= types.size() &&
             absl::c_equal(types, arguments.first(types.size()),
                           [](LogicalTypeId type,
                              const std::unique_ptr<Expression>& argument) {
                             return type == LogicalTypeId::ANY ||
                                    type == argument->GetReturnType().id();
                           });
    }
  };

  std::vector<Overloads> _overloads;
};

}  // namespace duckdb
