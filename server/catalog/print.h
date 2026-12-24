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
#include <cstdint>
#include <iresearch/common/types.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/parsed_expression.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/parser/query_node.hpp>
#include <iresearch/parser/reference.hpp>
#include <iresearch/parser/result_modifier.hpp>
#include <span>
#include <string>
#include <vector>

#include "catalog/definition.h"
#include "catalog/lookup.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/view.h"

namespace sdb::catalog {

enum class Script : uint8_t {
  Whole,
  BeforeRows,
};

class Printer final {
 public:
  Printer(const CatalogView& view, Oid home,
          duckdb::ClientContext* context = nullptr,
          bool divides_integers = false) noexcept
    : _view{view},
      _context{context},
      _home{home},
      _divides_integers{divides_integers} {}
  explicit Printer(const Lookup& reader, bool pretty = false);

  const CatalogView& View() const noexcept { return _view; }
  Printer Whole() const noexcept {
    return {_view, _home, _context, _divides_integers};
  }

  std::span<const ViewColumn> ColumnsOf(const Object& view) const;
  duckdb::QualifiedName NameOf(const Object& object, Oid part = 0) const;
  duckdb::QualifiedName NameOf(Oid place,
                               const duckdb::SeenRelation& builtin) const;
  duckdb::QualifiedName SubjectOf(const Object& object) const;
  bool CallsOnlyBuiltin(const duckdb::Identifier& name,
                        const ArgumentNames& arguments) const;
  void Shorten(std::vector<duckdb::OrderByNode>& orders) const;
  void WriteDivision(duckdb::FunctionExpression& call) const;
  std::string Name(const Object& object) const;
  std::string Signature(const Object& function) const;
  std::string ArgumentTypes(const Object& function) const;
  std::string Type(const duckdb::LogicalType& type) const;
  std::string SqlType(const duckdb::LogicalType& type) const;
  std::string Expression(const duckdb::ParsedExpression& expression) const;
  std::string Expression(const DomainCheck& check) const;
  std::string Query(const duckdb::QueryNode& query) const;

  std::string Create(const Object& object, Script part = Script::Whole) const;
  std::string AfterRows(const Object& object) const;
  std::string Comments(const Object& object) const;

  std::string ViewQuery(const Object& view) const;
  std::string ConstraintOf(const Object& table,
                           const Constraint& constraint) const;
  std::string ConstraintDefinition(const Object& object, Oid constraint) const;
  std::string KeyIndex(const Object& table, const Constraint& key) const;
  std::string IndexElement(const Object& index, size_t position) const;
  std::string IndexAttribute(const Object& index, size_t position) const;
  std::string IndexAttributeName(const Object& index, size_t position) const;
  std::string Arguments(const Object& function, bool defaults) const;
  std::string Result(const Object& function) const;

 private:
  const CatalogView& _view;
  const Lookup* _reader = nullptr;
  duckdb::ClientContext* _context = nullptr;
  Oid _home;
  bool _pretty = false;
  bool _divides_integers = false;
};

std::string_view WithoutParentheses(std::string_view text);
std::string ScheduleText(const JobSchedule& schedule);
Options OptionsOf(const CatalogView& view, const ServerDefinition& server);

}  // namespace sdb::catalog
