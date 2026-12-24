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
#include <limits>
#include <vector>

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb::text_form {

inline constexpr auto kAnyCase = std::numeric_limits<uint16_t>::max();

ExpressionType TypeOf(const ParsedExpression& expression);
QualifiedName NameOf(const TypeExpression& type);
Identifier SchemaOf(const QualifiedName& name);

void SetName(TypeExpression& type, QualifiedName name);
void SetBuiltin(FunctionExpression& call, bool builtin);
void SetNames(ColumnRefExpression& column, std::vector<Identifier> names);
void SetParts(QualifiedName& name, std::vector<Identifier> parts);

QualifiedName ReadName(Deserializer& deserializer, const char* place,
                       const char* schema, const char* name, bool optional);

}  // namespace duckdb::text_form
