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

#include <cstddef>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/statement/change.hpp"
#include "server/catalog/view.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/planner/binder.hpp"

namespace duckdb {

void CheckReferencedTypes(const sdb::catalog::CatalogView& view,
                          const sdb::catalog::Object& table,
                          const sdb::catalog::Constraint& reference,
                          const sdb::catalog::TableDefinition& parent);

class TableBuilder final {
 public:
  TableBuilder(Binder& binder, sdb::catalog::Change& change,
               sdb::catalog::Header header,
               const sdb::catalog::TableDefinition& definition);

  const sdb::catalog::Object& Table() const noexcept { return _table; }
  sdb::catalog::TableDefinition& Definition() noexcept { return *_definition; }
  sdb::catalog::Oid NewOid() const {
    return _change.NewOid(sdb::catalog::IsSession(_table.header.oid));
  }

  LogicalType BindType(const LogicalType& type, std::string_view column);
  void AddColumn(const ParsedColumn& column, sdb::catalog::Oid oid = 0);
  void AddIdentity(sdb::catalog::Column& column,
                   const ParsedIdentity& identity);
  void AddValues(std::span<const ParsedColumn> columns);
  void SetValue(sdb::catalog::Column& column, const ParsedExpression& value);
  void AddNotNull(sdb::catalog::Oid column, std::string name = {},
                  bool validated = true);
  void AddConstraint(const ParsedConstraint& constraint);
  void SetSort(std::span<const ParsedSortKey> sort);
  void NameConstraints();

  std::vector<sdb::catalog::Object> sequences;
  const sdb::catalog::Object* session_object = nullptr;

 private:
  void RequireNewName() const;
  void AddSequence(sdb::catalog::Column& column, const Identifier& name,
                   SequenceOptions options);
  void AddCheck(const ParsedConstraint& constraint);
  void AddKey(const ParsedConstraint& constraint);
  void AddReference(const ParsedConstraint& constraint);
  const sdb::catalog::Object& Referenced(const sdb::catalog::Relation& relation,
                                         const QualifiedName& written);

  Binder& _binder;
  sdb::catalog::Change& _change;
  std::shared_ptr<sdb::catalog::TableDefinition> _definition;
  sdb::catalog::Object _table;
  std::shared_ptr<Binder> _types;
  size_t _constraints_before;
};

}  // namespace duckdb
