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

#include <absl/strings/str_cat.h>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

template<typename ThrowRepeated>
ParsedOptions DistinctOptions(std::vector<OptionClause> options,
                              ThrowRepeated&& throw_repeated) {
  ParsedOptions result;
  for (auto& [name, value] : options) {
    if (!result.try_emplace(name, std::move(value)).second) {
      throw_repeated(name);
    }
  }
  return result;
}

}  // namespace

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateIndexStmt(
  PEGTransformer& transformer, const std::optional<bool>& unique,
  const bool& concurrently, const std::optional<bool>& if_not_exists,
  const std::optional<Identifier>& name, std::unique_ptr<BaseTableRef> relation,
  const std::optional<Identifier>& method, IndexColumnsClause columns,
  std::optional<ParsedOptions> options,
  const std::optional<Identifier>& tablespace,
  std::optional<std::unique_ptr<ParsedExpression>> predicate) {
  if (!name) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG(
        "Please provide an index name, e.g., CREATE INDEX my_name ..."));
  }
  auto info = std::make_unique<CreateIndexInfo>();
  info->name = *name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  info->unique = unique.value_or(false);
  info->relation = relation->GetQualifiedName();
  if (method) {
    info->method = method->GetIdentifierName();
  }
  info->keys = std::move(columns.keys);
  info->included = std::move(columns.included);
  if (options) {
    info->options = ValuesOf(*options);
  }
  if (tablespace) {
    info->tablespace = *tablespace;
  }
  if (predicate) {
    info->predicate = std::move(*predicate);
  }
  return info;
}

bool PEGTransformerFactory::TransformUniqueIndex(PEGTransformer& transformer) {
  return true;
}

Identifier PEGTransformerFactory::TransformIndexType(
  PEGTransformer& transformer, const Identifier& method) {
  return method;
}

IndexColumnsClause PEGTransformerFactory::TransformIndexKeyColumns(
  PEGTransformer& transformer, std::vector<ParsedIndexKey> keys,
  std::optional<IndexColumnsClause> included) {
  return {.keys = std::move(keys),
          .included = included ? std::move(included->included)
                               : std::vector<ParsedIndexKey>{}};
}

IndexColumnsClause PEGTransformerFactory::TransformIncludeClause(
  PEGTransformer& transformer, std::vector<ParsedIndexKey> columns) {
  return {.included = std::move(columns)};
}

ParsedIndexKey PEGTransformerFactory::TransformIncludedColumn(
  PEGTransformer& transformer, const Identifier& column,
  std::optional<OpclassClause> opclass) {
  ParsedIndexKey key{.expression =
                       std::make_shared<ColumnRefExpression>(column)};
  if (opclass) {
    key.opclass = std::move(opclass->name);
    key.options = std::move(opclass->options);
  }
  return key;
}

ParsedIndexKey PEGTransformerFactory::TransformIndexElement(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> expression,
  std::optional<OpclassClause> opclass, const std::optional<OrderType>& order,
  const std::optional<OrderByNullType>& nulls) {
  if (expression->GetExpressionType() == ExpressionType::COLLATE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Index with collation not supported yet!"));
  }
  ParsedIndexKey key{
    .expression = std::move(expression),
    .order = order.value_or(OrderType::ORDER_DEFAULT),
    .nulls = nulls.value_or(OrderByNullType::ORDER_DEFAULT),
  };
  if (opclass) {
    key.opclass = std::move(opclass->name);
    key.options = std::move(opclass->options);
  }
  return key;
}

OpclassClause PEGTransformerFactory::TransformIndexOpclass(
  PEGTransformer& transformer, const Identifier& name,
  const std::optional<std::vector<std::string>>& labels,
  std::optional<ParsedOptions> options) {
  std::vector<Identifier> parts{name};
  if (labels) {
    parts.append_range(StringsToIdentifiers(*labels));
  }
  OpclassClause opclass{.name = QualifiedName::FromParts(std::move(parts))};
  if (options) {
    opclass.options = ValuesOf(*options);
  }
  return opclass;
}

ParsedOptions PEGTransformerFactory::TransformIndexOpclassOptions(
  PEGTransformer& transformer,
  std::optional<std::vector<OptionClause>> options) {
  return options
           ? TransformRelOptionList(transformer, std::move(*options))
           : ParsedOptions{};
}

OptionClause PEGTransformerFactory::TransformIndexOpclassOption(
  PEGTransformer& transformer, std::string name,
  std::optional<std::unique_ptr<ParsedExpression>> value) {
  return {Identifier{std::move(name)},
          value ? SharedExpression{std::move(*value)} : SharedExpression{}};
}

ParsedOptions PEGTransformerFactory::TransformWithList(
  PEGTransformer& transformer, ParsedOptions options) {
  return options;
}

ParsedOptions PEGTransformerFactory::TransformRelOptionList(
  PEGTransformer& transformer, std::vector<OptionClause> options) {
  return DistinctOptions(std::move(options), [](const Identifier& name) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("parameter \"", name, "\" specified more than once"));
  });
}

ParsedOptions PEGTransformerFactory::TransformOptionList(
  PEGTransformer& transformer, std::vector<OptionClause> options) {
  return DistinctOptions(std::move(options),
                         [](const Identifier&) { ThrowRedundantOptions(); });
}

ParsedOptions PEGTransformerFactory::TransformOids(PEGTransformer& transformer,
                                                   const bool& with) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("tables declared WITH OIDS are not supported"));
}

bool PEGTransformerFactory::TransformWithOids(PEGTransformer& transformer) {
  return true;
}

bool PEGTransformerFactory::TransformWithoutOids(PEGTransformer& transformer) {
  return false;
}

OptionClause PEGTransformerFactory::TransformRelOption(
  PEGTransformer& transformer, const Identifier& name,
  std::optional<std::unique_ptr<ParsedExpression>> value) {
  return {name,
          value ? SharedExpression{std::move(*value)} : SharedExpression{}};
}

Identifier PEGTransformerFactory::TransformRelOptionName(
  PEGTransformer& transformer, std::string name) {
  return Identifier{std::move(name)};
}

std::string PEGTransformerFactory::TransformDottedColLabel(
  PEGTransformer& transformer, std::string name,
  const std::optional<std::vector<std::string>>& labels) {
  if (labels) {
    for (const auto& label : *labels) {
      absl::StrAppend(&name, ".", label);
    }
  }
  return name;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformRelOptionArgumentOpt(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> value) {
  return value;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformDefArgNull(
  PEGTransformer& transformer, const Value& null) {
  return ConstantExpression::Null();
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformDefArgKeyword(
  PEGTransformer& transformer, std::string keyword) {
  return ConstantExpression::String(std::move(keyword));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformDefArgStringLiteral(
  PEGTransformer& transformer, std::string literal) {
  return ConstantExpression::String(std::move(literal));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformNoneLiteral(
  PEGTransformer& transformer) {
  return ConstantExpression::Null();
}

}  // namespace duckdb
