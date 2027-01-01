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

#include "server/parser/text_form.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <magic_enum/magic_enum.hpp>
#include <string_view>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/builtin_text.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/search_path.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/keyword_reference.hpp"

namespace duckdb::text_form {
namespace {

namespace catalog = sdb::catalog;

using catalog::Builtins;
using catalog::Kind;

[[noreturn]] void ThrowNoName(std::string_view tag) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Expected but did not find a name in property '", tag, "'"));
}

}  // namespace

ExpressionType TypeOf(const ParsedExpression& expression) {
  if (expression.GetExpressionClass() != ExpressionClass::WINDOW) {
    return expression.GetExpressionType();
  }
  const auto* function =
    Builtins::Get().Find(Kind::WindowFunction,
                         downCast<WindowExpression>(expression).FunctionName());
  return function ? function->As<catalog::WindowFunctionDefinition>()
                      .functions.functions.front()
                      ->window_enum
                  : ExpressionType::WINDOW_AGGREGATE;
}

QualifiedName NameOf(const TypeExpression& type) {
  const auto* builtin = type.reference.builtin == Kind::Type
                          ? Builtins::Get().Find(Kind::Type, type.GetTypeName())
                          : nullptr;
  if (!builtin) {
    return type.GetQualifiedName();
  }
  const auto id = builtin->As<catalog::TypeDefinition>().type.id();
  return id == LogicalTypeId::LIST || id == LogicalTypeId::ARRAY
           ? type.GetQualifiedName()
           : QualifiedName{Identifier{magic_enum::enum_name(id)}};
}

Identifier SchemaOf(const QualifiedName& name) {
  return name.temporary && name.schema.empty()
           ? Identifier{catalog::kTemporarySchema}
           : name.schema;
}

void SetName(TypeExpression& type, QualifiedName name) {
  if (!name.IsQualified()) {
    Identifier lower{absl::AsciiStrToLower(name.name.GetIdentifierName())};
    if (lower != name.name && Builtins::Get().Find(Kind::Type, lower)) {
      name.name = std::move(lower);
      type.reference.builtin = Kind::Type;
    }
  }
  type.SetQualifiedName(std::move(name));
}

void SetBuiltin(FunctionExpression& call, bool builtin) {
  if (builtin) {
    call.reference.builtin = catalog::KindOfCall(call.FunctionName());
  }
}

void SetNames(ColumnRefExpression& column, std::vector<Identifier> names) {
  if (names.empty() || absl::c_any_of(names, [](const Identifier& name) {
        return name.empty();
      })) {
    ThrowNoName("column_names");
  }
  column.ColumnNamesMutable() = std::move(names);
  MarkKeyword(column);
}

void SetParts(QualifiedName& name, std::vector<Identifier> parts) {
  if (!parts.empty()) {
    name = QualifiedName::FromParts(std::move(parts));
  }
}

QualifiedName ReadName(Deserializer& deserializer, const char* place,
                       const char* schema, const char* name, bool optional) {
  auto result = deserializer.ReadPropertyWithExplicitDefault<QualifiedName>(
    0, "qualified_name", QualifiedName{});
  if (!result.empty()) {
    return result;
  }
  auto last = deserializer.ReadPropertyWithDefault<Identifier>(0, name);
  if (last.empty()) {
    if (!optional) {
      ThrowNoName(name);
    }
    return result;
  }
  std::vector<Identifier> parts;
  parts.reserve(3);
  for (const auto* tag : {place, schema}) {
    auto part = deserializer.ReadPropertyWithDefault<Identifier>(0, tag);
    if (!part.empty()) {
      parts.push_back(std::move(part));
    }
  }
  parts.push_back(std::move(last));
  SetParts(result, std::move(parts));
  return result;
}

}  // namespace duckdb::text_form
