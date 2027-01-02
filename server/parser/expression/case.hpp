////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <vector>

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

struct CaseCheck {
  std::unique_ptr<ParsedExpression> when_expr;
  std::unique_ptr<ParsedExpression> then_expr;

  bool operator==(const CaseCheck& other) const {
    return when_expr->Equals(*other.when_expr) &&
           then_expr->Equals(*other.then_expr);
  }
  template<typename H>
  friend H AbslHashValue(H state, const CaseCheck& check) {
    return H::combine(std::move(state), check.when_expr, check.then_expr);
  }
  CaseCheck Copy() const { return {when_expr->Copy(), then_expr->Copy()}; }

  void Serialize(Serializer& serializer) const;
  static CaseCheck Deserialize(Deserializer& deserializer);
};

//! The CaseExpression represents a CASE expression in the query
class CaseExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::CASE;

 public:
  CaseExpression()
    : ParsedExpression(ExpressionType::CASE_EXPR, ExpressionClass::CASE) {}
  CaseExpression(std::unique_ptr<ParsedExpression> when_expr,
                 std::unique_ptr<ParsedExpression> then_expr,
                 std::unique_ptr<ParsedExpression> else_expr_p)
    : ParsedExpression(ExpressionType::CASE_EXPR, ExpressionClass::CASE),
      else_expr(std::move(else_expr_p)) {
    case_checks.emplace_back(std::move(when_expr), std::move(then_expr));
  }

 public:
  const std::vector<CaseCheck>& CaseChecks() const { return case_checks; }
  const ParsedExpression& Else() const { return *else_expr; }
  std::vector<CaseCheck>& CaseChecksMutable() { return case_checks; }
  std::unique_ptr<ParsedExpression>& ElseMutable() { return else_expr; }
  const std::unique_ptr<ParsedExpression>& Operand() const { return operand; }
  std::unique_ptr<ParsedExpression>& OperandMutable() { return operand; }

 public:
  std::string ToString() const override {
    return ToString<CaseExpression, ParsedExpression>(*this, operand.get());
  }

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 public:
  template<typename T, typename BASE>
  static std::string ToString(const T& entry,
                              optional_ptr<const BASE> operand = nullptr) {
    StackDepth::Check();
    return absl::StrCat(
      "CASE ", operand ? operand->ToString() : "",
      absl::StrJoin(entry.CaseChecks(), "",
                    [](std::string* out, const auto& check) {
                      absl::StrAppend(out, " WHEN (",
                                      check.when_expr->ToString(), ") THEN (",
                                      check.then_expr->ToString(), ")");
                    }),
      " ELSE ", entry.Else().ToString(), " END");
  }

 private:
  std::vector<CaseCheck> case_checks;
  std::unique_ptr<ParsedExpression> else_expr;
  std::unique_ptr<ParsedExpression> operand;
};

}  // namespace duckdb
