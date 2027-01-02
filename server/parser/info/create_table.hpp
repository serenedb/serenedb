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

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/compression/type.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "server/catalog/definition.hpp"
#include "server/parser/constraint_check_mode.hpp"
#include "server/parser/info/create.hpp"
#include "server/parser/info/create_sequence.hpp"
#include "server/parser/on_commit.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/query_node.hpp"

namespace duckdb {

struct ParsedIdentity {
  using Kind = sdb::catalog::Column::Identity;

  static std::string_view ToString(Kind kind);
  std::string ToString() const;

  Kind kind = Kind::ByDefault;
  QualifiedName sequence;
  SequenceOptions options;
};

struct ParsedColumn {
  bool IsGenerated() const noexcept {
    using enum sdb::catalog::Column::Content;
    return content == Stored || content == Virtual;
  }

  std::string ToString() const;

  Identifier name;
  LogicalType type;
  std::shared_ptr<const ParsedExpression> value;
  std::optional<ParsedIdentity> identity;
  sdb::catalog::Column::Content content = sdb::catalog::Column::Content::Plain;
  bool serial = false;
  uint8_t compression_level = 0;
  CompressionType compression = CompressionType::COMPRESSION_AUTO;
};

struct ParsedConstraint {
  enum class Place : uint8_t {
    Column,
    Table,
    Alone,
  };

  std::string ToString(Place place) const;

  sdb::catalog::Constraint::Type type = sdb::catalog::Constraint::Type::NotNull;
  bool validated = true;
  ConstraintCheckMode check_mode = ConstraintCheckMode::DEFAULT;
  Identifier name;
  std::vector<Identifier> columns;
  std::shared_ptr<const ParsedExpression> check;
  QualifiedName referenced_table;
  std::vector<Identifier> referenced_columns;
};

struct ParsedSortKey {
  std::string ToString() const;

  std::shared_ptr<const ParsedExpression> expression;
  OrderType order = OrderType::ORDER_DEFAULT;
  OrderByNullType nulls = OrderByNullType::ORDER_DEFAULT;
};

struct LikeClause {
  std::string ToString() const;

  QualifiedName table;
  size_t position = 0;
  bool comments = false;
  bool compression = false;
  bool constraints = false;
  bool defaults = false;
  bool generated = false;
  bool identity = false;
  bool indexes = false;
};

using LikePart = bool LikeClause::*;

inline constexpr std::array<std::pair<std::string_view, LikePart>, 7>
  kLikeParts{{
    {"COMMENTS", &LikeClause::comments},
    {"COMPRESSION", &LikeClause::compression},
    {"CONSTRAINTS", &LikeClause::constraints},
    {"DEFAULTS", &LikeClause::defaults},
    {"GENERATED", &LikeClause::generated},
    {"IDENTITY", &LikeClause::identity},
    {"INDEXES", &LikeClause::indexes},
  }};

struct CreateTableInfo final
  : CreateInfoOf<CreateTableInfo, sdb::catalog::Kind::Table> {
  std::string ToString() const final;

  std::vector<ParsedColumn> columns;
  std::vector<ParsedConstraint> constraints;
  std::vector<LikeClause> likes;
  std::vector<ParsedSortKey> sort;
  std::vector<std::shared_ptr<const ParsedExpression>> partition;
  ParsedOptions options;
  Identifier tablespace;
  std::shared_ptr<const QueryNode> query;
  bool with_data = true;
  OnCommit on_commit = OnCommit::PreserveRows;
};

}  // namespace duckdb
