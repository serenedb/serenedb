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

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/utils/optional_idx.hpp"
#include "server/catalog/oid.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"

namespace duckdb {

class ColumnRefExpression : public ParsedExpression {
 public:
  static constexpr auto TYPE = ExpressionClass::COLUMN_REF;

  ColumnRefExpression(Identifier column_name, const QualifiedName& table);
  explicit ColumnRefExpression(Identifier column_name);
  explicit ColumnRefExpression(std::vector<Identifier> column_names);

  static std::unique_ptr<ColumnRefExpression> Resolved(
    Identifier column_name, const QualifiedName& table);
  static std::unique_ptr<ColumnRefExpression> MacroArgument(
    Identifier column_name);
  static std::unique_ptr<ColumnRefExpression> MacroArgument(
    Identifier column_name, Identifier table_name);

  const std::vector<Identifier>& ColumnNames() const noexcept {
    return column_names;
  }
  std::vector<Identifier>& ColumnNamesMutable() noexcept {
    return column_names;
  }

  optional_idx MacroParameter() const noexcept { return macro_parameter; }
  void SetMacroParameter(optional_idx parameter) noexcept {
    macro_parameter = parameter;
  }
  bool IsMacroArgument() const noexcept { return macro_argument; }

  size_t ColumnPart() const noexcept {
    return column_names.size() - 1 - fields;
  }

  void DropParts(size_t count);

  bool IsQualified() const { return column_names.size() > 1; }
  const Identifier& GetColumnName() const;
  bool IsScalar() const final { return false; }

  Identifier GetName() const final {
    return !alias.empty() ? alias : column_names.back();
  }
  std::string ToString() const final;

  bool Equals(const ParsedExpression& other) const final;
  absl::HashState HashTo(absl::HashState state) const final;
  std::unique_ptr<ParsedExpression> Copy() const final;

  void Serialize(Serializer& serializer) const final;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

  sdb::catalog::Oid column = 0;
  uint32_t fields = 0;
  bool resolved = false;
  bool asks_presence = false;

 private:
  ColumnRefExpression()
    : ParsedExpression{ExpressionType::COLUMN_REF,
                       ExpressionClass::COLUMN_REF} {}

  bool macro_argument = false;
  std::vector<Identifier> column_names;
  optional_idx macro_parameter;
};

}  // namespace duckdb
