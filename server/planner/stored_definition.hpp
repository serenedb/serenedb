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
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/view.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/reference.hpp"

namespace duckdb {

class Binder;

enum class StoredPlace : uint8_t {
  ViewQuery,
  FunctionBody,
  ParameterDefault,
  TriggerBody,
  ColumnDefault,
  StoredColumn,
  VirtualColumn,
  TableCheck,
  IndexKey,
  IndexPredicate,
  DomainDefault,
  DomainCheck,
  PropertyExpression,
};

struct StoredIn {
  StoredPlace place;
  const sdb::catalog::Object& holder;
  LogicalType target = LogicalType::ANY;
  std::string_view name = {};
  const sdb::catalog::CatalogView* view = nullptr;
  const sdb::catalog::Object* rows = nullptr;
};

struct StoredResult {
  std::vector<Identifier> names;
  std::vector<LogicalType> types;
  std::vector<sdb::catalog::Oid> used;
  SeenRelation seen;
  sdb::catalog::ObjectPtr session_object;
};

struct StoredExpressionTree : StoredResult {
  sdb::catalog::StoredExpression tree;
};

struct StoredQueryTree : StoredResult {
  sdb::catalog::StoredQuery tree;
};

StoredExpressionTree Store(Binder& binder, const StoredIn& in,
                           const ParsedExpression& parsed);
StoredQueryTree Store(Binder& binder, const StoredIn& in,
                      const QueryNode& parsed);

void CheckBody(Binder& binder, const sdb::catalog::CatalogView& view,
               const sdb::catalog::Object& function);
std::vector<LogicalType> BindAgain(ClientContext& context,
                                   const sdb::catalog::Object& object);
std::vector<sdb::catalog::Oid> UsesOfText(ClientContext& context,
                                          const sdb::catalog::Object& function);

const sdb::catalog::Object* FindBuiltinCall(const FunctionExpression& call);
void ReferToTypes(Binder& binder, ParsedExpression& tree);
void EnterUnchecked(Binder& binder);

LogicalType WithoutRemoteName(const LogicalType& type);
[[noreturn]] void ThrowOfAnotherInstance();

}  // namespace duckdb
