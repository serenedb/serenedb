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
#include <string_view>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node/merge_action_type.hpp"

namespace duckdb {

class Deserializer;
class SelectStatement;
class Serializer;

enum class InsertColumnOrder : uint8_t {
  INSERT_BY_POSITION,
  INSERT_BY_NAME,
};

enum class InsertOverriding : uint8_t {
  NONE,
  SYSTEM_VALUE,
  USER_VALUE,
};

std::string_view ToString(InsertOverriding overriding);

enum class OnConflictAction : uint8_t {
  THROW,
  NOTHING,
  UPDATE,
  REPLACE,
};

class UpdateSetInfo {
 public:
  static std::unique_ptr<ParsedExpression> RowOf(
    const Identifier& first_column, std::unique_ptr<SelectStatement> source);
  size_t FieldsOfRow(size_t first) const;

  std::string ToString() const;
  std::unique_ptr<UpdateSetInfo> Copy() const;
  static bool Equals(const std::unique_ptr<UpdateSetInfo>& left,
                     const std::unique_ptr<UpdateSetInfo>& right);

  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<UpdateSetInfo> Deserialize(Deserializer& deserializer);

  std::unique_ptr<ParsedExpression> condition;
  std::vector<Identifier> columns;
  std::vector<std::unique_ptr<ParsedExpression>> expressions;
};

class OnConflictInfo {
 public:
  static std::string_view ActionToString(OnConflictAction action) noexcept;

  std::unique_ptr<OnConflictInfo> Copy() const;
  static bool Equals(const std::unique_ptr<OnConflictInfo>& left,
                     const std::unique_ptr<OnConflictInfo>& right);

  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<OnConflictInfo> Deserialize(
    Deserializer& deserializer);

  OnConflictAction action_type = OnConflictAction::THROW;
  std::vector<std::unique_ptr<ParsedExpression>> target;
  Identifier constraint;
  std::unique_ptr<ParsedExpression> condition;
  std::unique_ptr<UpdateSetInfo> set_info;
};

class MergeIntoAction {
 public:
  std::string ToString() const;
  std::unique_ptr<MergeIntoAction> Copy() const;
  static bool Equals(const MergeIntoAction& left, const MergeIntoAction& right);

  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<MergeIntoAction> Deserialize(
    Deserializer& deserializer);

  MergeActionType action_type = MergeActionType::MERGE_DO_NOTHING;
  InsertColumnOrder column_order = InsertColumnOrder::INSERT_BY_POSITION;
  InsertOverriding overriding = InsertOverriding::NONE;
  bool default_values = false;
  bool on_conflict_update = false;
  std::unique_ptr<ParsedExpression> condition;
  std::unique_ptr<UpdateSetInfo> update_info;
  std::vector<Identifier> insert_columns;
  std::vector<std::unique_ptr<ParsedExpression>> expressions;
  identifier_set_t exclude_columns;
};

}  // namespace duckdb
