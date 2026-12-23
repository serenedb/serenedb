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
#include <utility>
#include <vector>

#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/compression_type.hpp"
#include "iresearch/common/enums/table_column_type.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/index_vector.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

class ColumnDefinition {
 public:
  ColumnDefinition(Identifier name, LogicalType type)
    : _name{std::move(name)}, _type{std::move(type)} {}
  ColumnDefinition(Identifier name, LogicalType type,
                   std::unique_ptr<ParsedExpression> expression,
                   TableColumnType category)
    : _name{std::move(name)},
      _type{std::move(type)},
      _category{category},
      _expression{std::move(expression)} {}

  const Identifier& Name() const noexcept { return _name; }
  void SetName(Identifier name) { _name = std::move(name); }

  const LogicalType& Type() const noexcept { return _type; }
  LogicalType& TypeMutable() noexcept { return _type; }
  void SetType(LogicalType type) { _type = std::move(type); }

  TableColumnType Category() const noexcept { return _category; }
  bool Generated() const noexcept {
    return _category != TableColumnType::STANDARD;
  }

  bool HasDefaultValue() const noexcept { return !Generated() && _expression; }
  const ParsedExpression& DefaultValue() const;
  ParsedExpression& DefaultValueMutable();
  void SetDefaultValue(std::unique_ptr<ParsedExpression> default_value);

  const ParsedExpression& GeneratedExpression() const;
  ParsedExpression& GeneratedExpressionMutable();
  void ChangeGeneratedExpressionType(const LogicalType& type);
  void GetListOfDependencies(std::vector<std::string>& dependencies) const;

  duckdb::CompressionType CompressionType() const noexcept {
    return _compression_type;
  }
  void SetCompressionType(duckdb::CompressionType type) noexcept {
    _compression_type = type;
  }
  uint8_t CompressionLevel() const noexcept { return _compression_level; }
  void SetCompressionLevel(uint8_t level) noexcept {
    _compression_level = level;
  }

  LogicalIndex Logical() const noexcept { return LogicalIndex{_logical}; }
  PhysicalIndex Physical() const noexcept { return PhysicalIndex{_physical}; }
  void SetLogical(idx_t index) noexcept { _logical = index; }
  void SetPhysical(idx_t index) noexcept { _physical = index; }

  ColumnDefinition Copy() const;
  std::string ToSQLString() const;

 private:
  Identifier _name;
  LogicalType _type;
  TableColumnType _category = TableColumnType::STANDARD;
  uint8_t _compression_level = 0;
  duckdb::CompressionType _compression_type =
    duckdb::CompressionType::COMPRESSION_AUTO;
  idx_t _logical = DConstants::INVALID_INDEX;
  idx_t _physical = DConstants::INVALID_INDEX;
  std::unique_ptr<ParsedExpression> _expression;
};

}  // namespace duckdb
