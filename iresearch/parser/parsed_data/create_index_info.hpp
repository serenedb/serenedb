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
#include <optional>
#include <string>
#include <vector>

#include "catalog/definition.hpp"
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {

struct ParsedIndexKey {
  std::string ToString() const;

  std::shared_ptr<const ParsedExpression> expression;
  std::optional<QualifiedName> opclass;
  std::optional<sdb::catalog::Options> options;
  OrderType order = OrderType::ORDER_DEFAULT;
  OrderByNullType nulls = OrderByNullType::ORDER_DEFAULT;
};

struct CreateIndexInfo final
  : CreateInfoOf<CreateIndexInfo, sdb::catalog::Kind::Index> {
  std::string ToString() const final;

  QualifiedName relation;
  std::string method;
  std::vector<ParsedIndexKey> keys;
  std::vector<ParsedIndexKey> included;
  std::shared_ptr<const ParsedExpression> predicate;
  sdb::catalog::Options options;
  Identifier tablespace;
  bool unique = false;
};

}  // namespace duckdb
