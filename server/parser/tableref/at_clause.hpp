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

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

//! The AT clause specifies which version of a table to read
class AtClause {
 public:
  AtClause(Identifier unit_p, std::unique_ptr<ParsedExpression> expr_p)
    : unit(std::move(unit_p)), expr(std::move(expr_p)) {}

 public:
  const Identifier& Unit() const { return unit; }
  auto& GetExpression(this auto& self) { return self.expr; }

  std::string ToString() const;
  bool Equals(const AtClause& other) const {
    return unit == other.unit && expr->Equals(*other.expr);
  }
  std::unique_ptr<AtClause> Copy() const {
    return std::make_unique<AtClause>(unit, expr->Copy());
  }
  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<AtClause> Deserialize(Deserializer& source);

  static bool Equals(optional_ptr<AtClause> lhs, optional_ptr<AtClause> rhs);

 private:
  //! The unit (e.g. TIMESTAMP or VERSION)
  Identifier unit;
  //! The expression that determines which value of the unit we want to read
  std::unique_ptr<ParsedExpression> expr;
};

}  // namespace duckdb
