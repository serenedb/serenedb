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

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

std::unique_ptr<CreateInfo> TypeOf(LogicalType type) {
  auto info = std::make_unique<CreateTypeInfo>();
  info->type = std::move(type);
  return info;
}

}  // namespace

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateTypeStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_not_exists,
  const QualifiedName& name, std::unique_ptr<CreateInfo> info) {
  info->name = name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  return info;
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateTypeFromType(
  PEGTransformer& transformer, const LogicalType& type) {
  return TypeOf(type);
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateTypeComposite(
  PEGTransformer& transformer, const child_list_t<LogicalType>& fields) {
  identifier_set_t seen;
  std::vector<std::unique_ptr<ParsedExpression>> children;
  children.reserve(fields.size());
  for (const auto& [name, type] : fields) {
    if (!seen.insert(name).second) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
                      ERR_MSG("column \"", name.GetIdentifierName(),
                              "\" specified more than once"));
    }
    children.push_back(UnboundType::GetTypeExpression(type)->Copy());
    children.back()->SetAlias(name);
  }
  auto type = std::make_unique<TypeExpression>(Identifier{"struct"},
                                               std::move(children));
  type->reference.builtin = sdb::catalog::Kind::Type;
  return TypeOf(LogicalType::UNBOUND(std::move(type)));
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformEnumSelectType(
  PEGTransformer& transformer, std::unique_ptr<SelectStatement> values) {
  auto info = std::make_unique<CreateTypeInfo>();
  info->values = std::move(values->node);
  return info;
}

std::unique_ptr<CreateInfo>
PEGTransformerFactory::TransformEnumStringLiteralList(
  PEGTransformer& transformer,
  const std::optional<std::vector<std::string>>& literals) {
  const size_t count = literals ? literals->size() : 0;
  Vector values{LogicalType::VARCHAR, count};
  auto writer = FlatVector::Writer<string_t>(values, count);
  for (size_t i = 0; i != count; ++i) {
    writer.WriteValue(string_t{(*literals)[i]});
  }
  return TypeOf(LogicalType::ENUM(values, count));
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateDomainStmt(
  PEGTransformer& transformer, const QualifiedName& name, const bool& as,
  const LogicalType& type, std::optional<std::vector<ColumnClause>> clauses) {
  auto info = std::make_unique<CreateTypeInfo>();
  info->name = name;
  info->type = type;
  auto& domain = info->domain.emplace();
  bool explicit_null = false;
  bool has_collation = false;
  if (clauses) {
    for (auto& clause : *clauses) {
      std::visit(
        absl::Overload{
          [&](NullClause) { explicit_null = true; },
          [&](DefaultClause& value) {
            if (domain.default_value) {
              THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                              ERR_MSG("multiple default expressions"));
            }
            domain.default_value = std::move(value.value);
          },
          [&](const CollationClause& collation) {
            if (std::exchange(has_collation, true)) {
              THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                              ERR_MSG("multiple COLLATE clauses not allowed"));
            }
            info->type = WithCollation(info->type, collation.name);
          },
          [](const CompressionClause&) {},
          [&](ParsedConstraint& constraint) {
            domain.constraints.push_back(std::move(constraint));
          },
        },
        clause);
    }
  }
  if (explicit_null &&
      absl::c_any_of(domain.constraints, [](const auto& constraint) {
        return constraint.type == sdb::catalog::Constraint::Type::NotNull;
      })) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("conflicting NULL/NOT NULL constraints"));
  }
  return info;
}

ColumnClause PEGTransformerFactory::TransformNamedDomainConstraint(
  PEGTransformer& transformer, const Identifier& name, ColumnClause clause) {
  return TransformNamedColumnConstraint(transformer, name, std::move(clause));
}

}  // namespace duckdb
