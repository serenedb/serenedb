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

#include <absl/strings/ascii.h>

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/query_node/recursive_cte_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

std::unique_ptr<QueryNode> AsRecursiveQuery(
  std::unique_ptr<QueryNode> body, const Identifier& name,
  const std::vector<Identifier>& columns) {
  auto cte = std::make_unique<CommonTableExpressionInfo>();
  cte->aliases = columns;
  cte->query_node =
    PEGTransformerFactory::ToRecursiveCTE(std::move(body), name, columns, {});
  auto select = std::make_unique<SelectNode>();
  select->cte_map.map.insert(name, std::move(cte));
  for (const auto& column : columns) {
    select->select_list.push_back(
      std::make_unique<ColumnRefExpression>(column));
  }
  select->from_table = std::make_unique<BaseTableRef>(QualifiedName{name});
  return select;
}

}  // namespace

bool PEGTransformerFactory::BooleanOption(std::string_view name,
                                          const SharedExpression& value) {
  bool result = true;
  if (!value) {
    return result;
  }
  const auto text = ConstantText(*value);
  if (text.empty() || absl::StripAsciiWhitespace(text) != text ||
      !TryCastStringBool(text.data(), text.size(), result, false)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for boolean option \"", name, "\": ",
              text.empty() ? absl::AsciiStrToLower(value->ToString()) : text));
  }
  return result;
}

std::unique_ptr<QueryNode> PEGTransformerFactory::ToRecursiveCTE(
  std::unique_ptr<QueryNode> node, const Identifier& name,
  const std::vector<Identifier>& aliases,
  std::span<const std::unique_ptr<ParsedExpression>> key_targets) {
  if (node->type != QueryNodeType::SET_OPERATION_NODE ||
      node->Cast<SetOperationNode>().setop_type != SetOperationType::UNION) {
    return node;
  }
  auto set = irs::utils::downCast<SetOperationNode>(std::move(node));
  for (const auto& modifier : set->modifiers) {
    const auto refuse = [](std::string_view what) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(what, " in a recursive query is not allowed"));
    };
    if (modifier->type == ResultModifierType::LIMIT_MODIFIER) {
      refuse("LIMIT or OFFSET");
    }
    if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
      refuse("ORDER BY");
    }
  }
  auto recursive = std::make_unique<RecursiveCTENode>();
  recursive->cte_map = std::move(set->cte_map);
  recursive->ctename = name;
  recursive->aliases = aliases;
  recursive->union_all = set->setop_all;
  for (const auto& key : key_targets) {
    recursive->key_targets.push_back(key->Copy());
  }
  recursive->right = std::move(set->children.back());
  set->children.pop_back();
  if (set->children.size() == 1) {
    recursive->left = std::move(set->children.front());
  } else {
    recursive->left = std::move(set);
  }
  return recursive;
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateViewStmt(
  PEGTransformer& transformer, const std::optional<bool>& secure,
  const std::optional<bool>& recursive,
  const std::optional<bool>& if_not_exists, const QualifiedName& name,
  const std::optional<std::vector<std::string>>& columns,
  std::optional<ParsedOptions> options,
  std::unique_ptr<SelectStatement> query) {
  transformer.PivotEntryCheck("view");
  auto info = std::make_unique<CreateViewInfo>();
  info->name = name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  info->secure = secure.value_or(false);
  if (columns) {
    info->columns = StringsToIdentifiers(*columns);
  }
  if (options) {
    for (const auto& [option, value] : *options) {
      if (option != "security_invoker") {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("unrecognized parameter \"", option, "\""));
      }
      info->security_invoker = BooleanOption(option, value);
    }
  }
  info->query = recursive ? AsRecursiveQuery(std::move(query->node), name.name,
                                             info->columns)
                          : std::move(query->node);
  return info;
}

bool PEGTransformerFactory::TransformCreateRecursive(
  PEGTransformer& transformer) {
  return true;
}

bool PEGTransformerFactory::TransformCreateSecure(PEGTransformer& transformer) {
  return true;
}

}  // namespace duckdb
