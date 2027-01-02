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

#include <absl/strings/str_cat.h>

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/are_equal.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/reference.hpp"
#include "server/parser/result_modifier.hpp"

namespace duckdb {

class FunctionArgument {
 public:
  FunctionArgument(std::unique_ptr<ParsedExpression> expression)
    : expression{std::move(expression)} {}
  FunctionArgument(Identifier name,
                   std::unique_ptr<ParsedExpression> expression)
    : name{std::move(name)}, expression{std::move(expression)} {}

  const Identifier& GetName() const noexcept { return name; }
  bool HasName() const noexcept { return !name.empty(); }

  std::unique_ptr<ParsedExpression>& GetExpressionMutable() noexcept {
    return expression;
  }
  const ParsedExpression& GetExpression() const noexcept { return *expression; }

  FunctionArgument Copy() const {
    return {name, expression ? expression->Copy() : nullptr};
  }

  bool operator==(const FunctionArgument& other) const {
    return name == other.name &&
           irs::utils::AreEqual(expression, other.expression);
  }
  template<typename H>
  friend H AbslHashValue(H state, const FunctionArgument& argument) {
    return H::combine(std::move(state), argument.name, argument.expression);
  }

  std::string ToString() const {
    return name.empty() ? expression->ToString()
                        : absl::StrCat(SQLLabel::ToString(name),
                                       " := ", expression->ToString());
  }

  void Serialize(Serializer& serializer) const;
  static FunctionArgument Deserialize(Deserializer& deserializer);

 private:
  Identifier name;
  std::unique_ptr<ParsedExpression> expression;
};

class FunctionExpression : public ParsedExpression {
 public:
  static constexpr auto TYPE = ExpressionClass::FUNCTION;

  FunctionExpression(QualifiedName function_name,
                     std::vector<std::unique_ptr<ParsedExpression>> children,
                     std::unique_ptr<ParsedExpression> filter = nullptr,
                     std::unique_ptr<OrderModifier> order_bys = nullptr,
                     bool distinct = false, bool is_operator = false,
                     bool export_state = false);
  FunctionExpression(QualifiedName function_name,
                     std::vector<FunctionArgument> children,
                     std::unique_ptr<ParsedExpression> filter = nullptr,
                     std::unique_ptr<OrderModifier> order_bys = nullptr,
                     bool distinct = false, bool is_operator = false,
                     bool export_state = false);

  static std::unique_ptr<FunctionExpression> Builtin(
    Identifier name, std::vector<std::unique_ptr<ParsedExpression>> children,
    sdb::catalog::Kind kind = sdb::catalog::Kind::ScalarFunction);
  static std::unique_ptr<FunctionExpression> Builtin(
    Identifier name, std::vector<FunctionArgument> arguments,
    sdb::catalog::Kind kind = sdb::catalog::Kind::ScalarFunction);
  static std::unique_ptr<FunctionExpression> OfKeyword(std::string_view word);
  static std::unique_ptr<FunctionExpression> OfOperator(
    std::string_view symbol,
    std::span<std::unique_ptr<ParsedExpression>> operands);
  static std::unique_ptr<FunctionExpression> SimilarPattern(
    std::vector<std::unique_ptr<ParsedExpression>> pattern);

  const QualifiedName& GetQualifiedName() const noexcept {
    return qualified_name;
  }
  QualifiedName& GetQualifiedNameMutable() noexcept { return qualified_name; }
  void SetQualifiedName(QualifiedName name) {
    qualified_name = std::move(name);
  }
  const Identifier& FunctionName() const noexcept {
    return qualified_name.name;
  }
  void SetFunctionName(Identifier name) {
    qualified_name.name = std::move(name);
  }

  bool IsOperator() const noexcept { return is_operator; }
  bool& IsOperatorMutable() noexcept { return is_operator; }
  bool IsFromKeyword() const noexcept { return from_keyword; }
  bool& FromKeywordMutable() noexcept { return from_keyword; }
  static bool NamesHypotheticalSet(std::string_view name);
  bool IsHypotheticalSet() const {
    return order_bys && !order_bys->orders.empty() &&
           NamesHypotheticalSet(qualified_name.name);
  }
  bool IsBuiltin() const noexcept {
    return reference.builtin != sdb::catalog::Kind::None;
  }
  bool DividesBySetting() const noexcept { return divides_by_setting; }
  bool& DividesBySettingMutable() noexcept { return divides_by_setting; }
  void DecideDivision(bool whole) {
    if (std::exchange(divides_by_setting, false) && whole) {
      SetFunctionName(Identifier{"//"});
    }
  }
  bool Distinct() const noexcept { return distinct; }
  bool& DistinctMutable() noexcept { return distinct; }
  bool ExportState() const noexcept { return export_state; }
  bool& ExportStateMutable() noexcept { return export_state; }

  const std::unique_ptr<ParsedExpression>& Filter() const noexcept {
    return filter;
  }
  std::unique_ptr<ParsedExpression>& FilterMutable() noexcept { return filter; }
  const std::unique_ptr<OrderModifier>& OrderBy() const noexcept {
    return order_bys;
  }
  std::unique_ptr<OrderModifier>& OrderByMutable() noexcept {
    return order_bys;
  }
  const std::vector<FunctionArgument>& GetArguments() const noexcept {
    return arguments;
  }
  std::vector<FunctionArgument>& GetArgumentsMutable() noexcept {
    return arguments;
  }

  idx_t PositionalArgumentCount() const;
  optional_ptr<ParsedExpression> IsLambdaFunction();

  std::string ToString() const final;
  std::unique_ptr<ParsedExpression> Copy() const final;
  bool Equals(const ParsedExpression& other) const final;
  absl::HashState HashTo(absl::HashState state) const final;

  void Serialize(Serializer& serializer) const final;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);
  void VerifyCall(const Deserializer& deserializer) const;

 private:
  FunctionExpression();

  bool is_operator = false;
  bool from_keyword = false;
  bool distinct = false;
  bool export_state = false;
  bool divides_by_setting = false;

 public:
  Reference reference;

 private:
  QualifiedName qualified_name;
  std::vector<FunctionArgument> arguments;
  std::unique_ptr<ParsedExpression> filter;
  std::unique_ptr<OrderModifier> order_bys;
};

struct OperatorFunction {
  std::string_view symbol;
  std::string_view function;
  size_t operands = 2;
  std::string_view flag;
};

const OperatorFunction* FindOperatorFunction(std::string_view symbol,
                                             size_t operands);

std::string OperatorToString(const QualifiedName& function,
                             std::span<const std::string> operands);

}  // namespace duckdb
