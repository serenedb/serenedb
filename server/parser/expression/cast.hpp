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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

//! CastExpression represents a type cast from one SQL type to another SQL type
class CastExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::CAST;

 public:
  CastExpression(std::unique_ptr<TypeExpression> target,
                 std::unique_ptr<ParsedExpression> child,
                 bool try_cast = false);

  //! Cast to an already-resolved type.
  //! The type is written back out as a TypeExpression, so the target is always
  //! an unbound type expression. See TypeExpression::FromLogicalType.
  CastExpression(const LogicalType& target,
                 std::unique_ptr<ParsedExpression> child,
                 bool try_cast = false);

 public:
  const TypeExpression& TargetType() const { return *cast_type; }
  auto& GetTargetType(this auto& self) { return self.cast_type; }

  const ParsedExpression& Child() const { return *child; }
  std::unique_ptr<ParsedExpression>& ChildMutable() { return child; }
  bool IsTryCast() const { return try_cast; }

  std::string ToString() const override {
    return ToString<CastExpression, ParsedExpression>(*this);
  }

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 public:
  template<typename T, typename BASE>
  static std::string ToString(const T& entry) {
    StackDepth::Check();
    return absl::StrCat(entry.IsTryCast() ? "TRY_CAST(" : "CAST(",
                        entry.Child().ToString(), " AS ",
                        entry.TargetType().ToString(), ")");
  }

 private:
  //! Whether or not this is a try_cast expression
  bool try_cast;
  //! The child of the cast expression
  std::unique_ptr<ParsedExpression> child;
  //! The type to cast to, as an unbound type expression
  std::unique_ptr<TypeExpression> cast_type;

 private:
  CastExpression()
    : ParsedExpression(ExpressionType::OPERATOR_CAST, ExpressionClass::CAST) {}
};

}  // namespace duckdb
