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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/catalog/oid.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

class ColumnAliasBinder;
class HavingBinder;

std::unique_ptr<ParsedExpression> StructField(
  std::unique_ptr<ParsedExpression> base, const Identifier& field,
  sdb::catalog::Oid column = 0);
std::unique_ptr<ParsedExpression> StructField(
  std::unique_ptr<ParsedExpression> base, const ColumnRefExpression& written,
  size_t part);
void SpellField(Binder& binder, const LogicalType& type,
                ParsedExpression& field);
bool HasFields(const LogicalType& type);
void ReplaceColumns(
  std::unique_ptr<ParsedExpression>& expression,
  absl::FunctionRef<std::unique_ptr<ParsedExpression>(sdb::catalog::Oid)>
    replace);
std::unique_ptr<ParsedExpression> RowOf(const Binding& binding);
std::vector<Identifier> RowNames(const ParsedExpression& row);
std::span<const Identifier> TableOfRow(const ParsedExpression& row);
void QualifyParameters(Binder& binder, const DummyBinding& parameters,
                       std::unique_ptr<ParsedExpression>& body);

struct FoundCall {
  FoundFunctions functions;
  bool takes_qualifier = false;
};

FoundCall FindCall(Binder& binder, const FunctionExpression& call);
std::unique_ptr<ColumnRefExpression> QualifierOf(const FunctionExpression& call,
                                                 uint32_t node);
std::unique_ptr<ColumnRefExpression> QualifierOf(
  Binder& binder, const FunctionExpression& call);
void TakeQualifier(FunctionExpression& call,
                   std::unique_ptr<ParsedExpression> qualifier);
void SpellCall(FunctionExpression& call, const FoundFunctions& found);
ColumnError ColumnNotFound(const Identifier& name,
                           std::vector<Identifier> similar);

class ColumnQualifier final {
 public:
  explicit ColumnQualifier(
    Binder& binder,
    optional_ptr<std::vector<DummyBinding>> lambda_bindings = nullptr,
    optional_ptr<ColumnAliasBinder> alias_binder = nullptr,
    optional_ptr<HavingBinder> having_binder = nullptr)
    : _binder{binder},
      _lambda_bindings{lambda_bindings},
      _alias_binder{alias_binder},
      _having_binder{having_binder} {}

  std::unique_ptr<ParsedExpression> QualifyColumnName(
    ColumnRefExpression& column, ColumnError& error);
  std::unique_ptr<ParsedExpression> LambdaParameter(
    const ColumnRefExpression& column);
  void QualifyColumnNames(std::unique_ptr<ParsedExpression>& expression,
                          std::vector<identifier_set_t>& lambda_params,
                          bool within_function = false);
  FoundFunctions QualifyFunction(
    FunctionExpression& function,
    const std::vector<identifier_set_t>& lambda_params = {});
  std::unique_ptr<ParsedExpression> WholeRow(const StarExpression& star);

  optional_ptr<const DummyBinding> body_parameters;
  bool report_errors = true;

 private:
  struct Resolved {
    explicit operator bool() const { return !!expression; }

    std::unique_ptr<ParsedExpression> expression;
    Identifier name;
    uint32_t used_parts = 1;
  };

  std::unique_ptr<ParsedExpression> FieldsOf(
    std::unique_ptr<ParsedExpression> base, const ColumnRefExpression& column,
    uint32_t used_parts);
  Resolved Resolve(const ColumnRefExpression& column, ColumnError& error);
  bool SpellLambdaParameter(
    ColumnRefExpression& column,
    const std::vector<identifier_set_t>& lambda_params) const;
  Resolved ResolveLambdaParameter(const ColumnRefExpression& column,
                                  bool needs_field);
  Resolved ResolveUnqualified(const ColumnRefExpression& column);
  Resolved ResolveQualified(const ColumnRefExpression& column,
                            ColumnError& error);
  Resolved ResolveMerged(const ColumnRefExpression& column,
                         const Identifier& name);
  Resolved ResolveInTables(const ColumnRefExpression& column,
                           const SoughtColumn& sought);
  Resolved ResolveInBody(const ColumnRefExpression& column);
  Resolved ResolveParameter(const ColumnRefExpression& column,
                            const DummyBinding& parameters);
  Resolved ReferenceTo(const ColumnRefExpression& written, const Binding& table,
                       const SoughtColumn& sought, uint32_t part);
  void RecordTable(const ColumnRefExpression& column, size_t table_parts,
                   const Binding& table) const;
  bool IsColumnOfEnclosingTable(const ColumnRefExpression& column) const;
  std::unique_ptr<ParsedExpression> WholeRow(const ColumnRefExpression& column);
  void TakeColumnsOfRows(FunctionExpression& row);
  std::unique_ptr<ParsedExpression> ColumnOfRow(ParsedExpression& access);
  const LogicalType* TypeOf(const ParsedExpression& expression) const;
  void SpellField(ParsedExpression& access);

  Binder& _binder;
  optional_ptr<std::vector<DummyBinding>> _lambda_bindings;
  optional_ptr<ColumnAliasBinder> _alias_binder;
  optional_ptr<HavingBinder> _having_binder;
};

}  // namespace duckdb
