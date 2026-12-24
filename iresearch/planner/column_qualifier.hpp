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

#include "catalog/oid.h"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {

class ColumnAliasBinder;
class HavingBinder;

std::unique_ptr<ParsedExpression> StructField(
  std::unique_ptr<ParsedExpression> base, const Identifier& field);
void ReplaceColumns(
  std::unique_ptr<ParsedExpression>& expression,
  absl::FunctionRef<std::unique_ptr<ParsedExpression>(sdb::catalog::Oid)>
    replace);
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
    ColumnRefExpression& column, ErrorData& error);
  void QualifyColumnNames(std::unique_ptr<ParsedExpression>& expression,
                          std::vector<identifier_set_t>& lambda_params,
                          bool within_function = false);
  FoundFunctions QualifyFunction(FunctionExpression& function);
  std::vector<Identifier> RowNames(const ParsedExpression& expression);

  optional_ptr<const DummyBinding> body_parameters;
  bool report_errors = true;

 private:
  void QualifyColumnNamesInLambda(FunctionExpression& function,
                                  std::vector<identifier_set_t>& lambda_params);
  std::unique_ptr<ParsedExpression> Resolve(ColumnRefExpression& column,
                                            ErrorData& error);
  std::unique_ptr<ParsedExpression> ResolveUnqualified(
    const ColumnRefExpression& column, ErrorData& error);
  std::unique_ptr<ParsedExpression> ResolveQualified(
    const ColumnRefExpression& column, uint32_t& used_parts, ErrorData& error);
  std::unique_ptr<ParsedExpression> ResolveInBody(
    const ColumnRefExpression& column, uint32_t& used_parts);
  std::unique_ptr<ParsedExpression> ResolveParameter(
    const ColumnRefExpression& column, const DummyBinding& parameters);
  bool IsColumnOfEnclosingTable(std::span<const Identifier> parts) const;
  std::unique_ptr<ParsedExpression> WholeRow(const ColumnRefExpression& column);
  std::unique_ptr<ParsedExpression> ReferenceTo(
    const ColumnRefExpression& written, const Binding& table,
    const Identifier& column, uint32_t part);

  Binder& _binder;
  optional_ptr<std::vector<DummyBinding>> _lambda_bindings;
  optional_ptr<ColumnAliasBinder> _alias_binder;
  optional_ptr<HavingBinder> _having_binder;
};

}  // namespace duckdb
