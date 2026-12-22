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

#include <memory>
#include <string>

#include "iresearch/types/logical_type.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

struct UnboundTypeInfo final : public LogicalTypeInfo {
  explicit UnboundTypeInfo(std::unique_ptr<ParsedExpression> expr_p);

  std::unique_ptr<ParsedExpression> expr;

  void Serialize(Serializer& serializer) const final;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const final;
  std::string ToString() const final;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const final;

 private:
  UnboundTypeInfo();
};

struct UnboundType {
  static LogicalType Create(std::unique_ptr<ParsedExpression> expr);
  // Try to bind the unbound type into a concrete type, using just the built in
  // types
  static LogicalType TryParseAndDefaultBind(const std::string& type_str);
  static LogicalType TryDefaultBind(const LogicalType& unbound_type);
  static LogicalType TryDefaultBind(const ParsedExpression& type_expr);
  static const std::unique_ptr<ParsedExpression>& GetTypeExpression(
    const LogicalType& type);
};

}  // namespace duckdb
