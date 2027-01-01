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

#include <absl/container/inlined_vector.h>

#include <cstdint>
#include <memory>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/routine_body.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

class Binder;
class ExpressionBinder;

struct WrittenArguments {
  explicit WrittenArguments(std::span<const FunctionArgument> arguments,
                            uint32_t more = 0);

  operator sdb::catalog::ArgumentNames() const {
    return {.count = count, .names = names};
  }

  uint32_t count;
  absl::InlinedVector<std::string_view, 4> names;
};

struct RoutineArguments {
  optional_ptr<std::vector<DummyBinding>> lambda_bindings;
  optional_ptr<ExpressionBinder> binder;
  std::vector<bool> bind_in_place;
};

struct RoutineCall {
  const sdb::catalog::Object* function = nullptr;
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  std::vector<std::unique_ptr<Expression>> bound;
  idx_t positional = 0;
};

inline auto InputsOf(const sdb::catalog::FunctionDefinition& function) {
  return function.parameters | std::views::filter([](const auto& parameter) {
           return parameter.IsInput();
         });
}

inline bool IsMacro(const sdb::catalog::FunctionDefinition& function) noexcept {
  using Type = sdb::catalog::FunctionDefinition::Type;
  return function.type == Type::ScalarMacro ||
         function.type == Type::TableMacro;
}

inline bool ReturnsSet(
  const sdb::catalog::FunctionDefinition& function) noexcept {
  return function.returns_set ||
         function.type == sdb::catalog::FunctionDefinition::Type::TableMacro;
}

std::vector<Identifier> InputNamesOf(
  const sdb::catalog::FunctionDefinition& function);
std::vector<LogicalType> InputTypesOf(
  const sdb::catalog::FunctionDefinition& function);
bool TakesTypes(std::span<const sdb::catalog::Object* const> overloads);
LogicalType ResultTypeOf(const sdb::catalog::FunctionDefinition& function);

LogicalType WithoutModifiers(const LogicalType& type);
LogicalType CurrentType(Binder& binder, const LogicalType& type);
bool IsVoid(const LogicalType& type) noexcept;
bool IsRowType(const LogicalType& type) noexcept;
bool ResultNeedsCast(const LogicalType& result, const LogicalType& declared);
bool IsExactType(const LogicalType& result);

optional_idx CostOf(std::span<const sdb::catalog::Object* const> overloads,
                    const sdb::catalog::ArgumentNames& written,
                    std::span<const LogicalType> arguments);
bool KeepsCall(optional_idx earlier, idx_t later) noexcept;
RoutineCall ChooseRoutine(
  Binder& binder, std::span<const sdb::catalog::Object* const> overloads,
  FunctionExpression& call, idx_t depth, const RoutineArguments& how = {});
std::unique_ptr<DummyBinding> BindParameters(
  const sdb::catalog::Object& function,
  std::vector<std::unique_ptr<ParsedExpression>>& arguments);

}  // namespace duckdb
