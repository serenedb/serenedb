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

#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/reference.hpp"

namespace duckdb {

class TypeExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::TYPE;

  TypeExpression(QualifiedName qualified_name,
                 std::vector<std::unique_ptr<ParsedExpression>> children);

 public:
  //! The type expression that binds back to `type`. The inverse of binding a
  //! TypeExpression: every parameterised built-in is written out with its
  //! parameters, and a type that carries an alias (a user-defined type) is
  //! named by that alias. Throws for types that have no SQL spelling.
  static std::unique_ptr<TypeExpression> FromLogicalType(
    const LogicalType& type);
  //! Whether the type ID has a SQL spelling
  static bool IsSQLType(LogicalTypeId id);
  //! Whether the complete type can be written as a SQL type expression
  static bool CanRepresent(const LogicalType& type);

  Reference reference;

  const QualifiedName& GetQualifiedName() const { return qualified_name; }
  QualifiedName& GetQualifiedNameMutable() { return qualified_name; }
  void SetQualifiedName(QualifiedName name) {
    qualified_name = std::move(name);
  }
  const Identifier& GetTypeName() const { return qualified_name.name; }
  const std::vector<std::unique_ptr<ParsedExpression>>& GetChildren() const {
    return children;
  }
  std::vector<std::unique_ptr<ParsedExpression>>& GetChildren() {
    return children;
  }
  const LogicalType& GetBoundType() const { return bound_type; }
  auto& BoundType(this auto& self) { return self.bound_type; }

 public:
  std::string ToString() const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 private:
  TypeExpression()
    : ParsedExpression(ExpressionType::TYPE, ExpressionClass::TYPE) {}

  QualifiedName qualified_name;

  //! Children of the type expression (e.g. type parameters)
  std::vector<std::unique_ptr<ParsedExpression>> children;

  LogicalType bound_type = LogicalType::INVALID;
};

}  // namespace duckdb
