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

#include "server/parser/keyword_reference.hpp"

#include "server/catalog/builtin.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/oid.hpp"
#include "server/parser/expression/function.hpp"

namespace duckdb {

void MarkKeyword(ColumnRefExpression& column) {
  if (column.IsQualified()) {
    return;
  }
  if (const auto call = FunctionExpression::OfKeyword(column.GetColumnName())) {
    column.column =
      sdb::catalog::Builtins::Get()
        .Find(sdb::catalog::Kind::ScalarFunction, call->FunctionName())
        ->header.oid;
  }
}

bool IsKeyword(const ColumnRefExpression& column) noexcept {
  return column.column != 0 && sdb::catalog::IsBuiltin(column.column);
}

std::unique_ptr<ParsedExpression> KeywordFunction(
  const ColumnRefExpression& column) {
  if (!IsKeyword(column)) {
    return nullptr;
  }
  auto function = FunctionExpression::OfKeyword(column.GetColumnName());
  function->SetQueryLocation(column.GetQueryLocation());
  function->SetAlias(column.GetName());
  return function;
}

}  // namespace duckdb
