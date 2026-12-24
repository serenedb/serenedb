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
#include <utility>
#include <vector>

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {

class DatabaseRenamer {
 public:
  explicit DatabaseRenamer(Identifier source) : _source{std::move(source)} {}
  DatabaseRenamer(ClientContext& context, Catalog& source,
                  Identifier target = {});

  bool Rename(SQLStatement& statement) const;
  bool Rename(CreateInfo& definition) const;
  bool Rename(AlterInfo& change) const;
  bool Rename(QueryNode& node) const;
  bool Rename(TableRef& ref) const;
  bool Rename(ParsedExpression& expression) const;
  bool Rename(QualifiedName& name) const;

 private:
  bool RenameColumn(std::vector<Identifier>& names) const;
  bool RenameText(std::unique_ptr<ParsedExpression>& constant) const;
  bool RenameType(LogicalType& type) const;
  bool RenameCheck(Constraint& constraint) const;
  bool RenameParts(CreateInfo& definition) const;
  bool IsSource(const Identifier& qualifier) const {
    return qualifier == _source;
  }
  bool IsSourceAlone(const Identifier& qualifier) const;

  Identifier _source;
  Identifier _target;
  Identifier _target_schema;
  ClientContext* _context = nullptr;
  Catalog* _catalog = nullptr;
};

}  // namespace duckdb
