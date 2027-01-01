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

#include <memory>
#include <string>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/logical_type_info.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

struct UnboundTypeInfo final : public LogicalTypeInfo {
  explicit UnboundTypeInfo(std::unique_ptr<ParsedExpression> expr_p)
    : LogicalTypeInfo(LogicalTypeInfoType::UNBOUND_TYPE_INFO),
      expr(std::move(expr_p)) {}

  std::unique_ptr<ParsedExpression> expr;

  std::string ToString() const final;
  void Serialize(Serializer& serializer) const final;
  std::unique_ptr<LogicalTypeInfo> Copy() const final;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const final;
};

struct UnboundType {
  static LogicalType Of(std::unique_ptr<ParsedExpression> expr);
  // Try to bind the unbound type into a concrete type, using just the built in
  // types
  static LogicalType TryDefaultBind(const LogicalType& unbound_type);
  static LogicalType TryDefaultBind(const ParsedExpression& type_expr);
  static const std::unique_ptr<ParsedExpression>& GetTypeExpression(
    const LogicalType& type);
};

}  // namespace duckdb
