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

#include "server/parser/tableref/show.hpp"

#include <absl/algorithm/container.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/search_path.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/pragma/show_queries.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression_nullability.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/column_data_get.hpp"
#include "server/planner/operator/cte.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/relation/plan.hpp"

namespace duckdb {
namespace {

struct BaseColumn {
  const LogicalGet* scan = nullptr;
  idx_t position = 0;
  bool nullable = false;
};

using Definitions = irs::containers::FlatHashMap<TableIndex, LogicalOperator*>;

struct Described {
  std::vector<sdb::connector::RelationColumn> columns;
  std::vector<sdb::connector::RelationKey> keys;
};

BaseColumn FindBaseColumn(LogicalOperator& op, ColumnBinding binding,
                          Definitions& ctes) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET: {
      const auto& get = downCast<LogicalGet>(op);
      if (get.table_index != binding.table_index || !get.relation) {
        return {};
      }
      const auto& column = get.GetColumnIndex(binding);
      return column.IsVirtualColumn()
               ? BaseColumn{}
               : BaseColumn{&get, column.GetPrimaryIndex()};
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      auto& projection = downCast<LogicalProjection>(op);
      if (projection.table_index != binding.table_index) {
        return {};
      }
      const auto& expression = projection.GetExpression(binding);
      return expression.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF
               ? FindBaseColumn(
                   *projection.children[0],
                   downCast<BoundColumnRefExpression>(expression).Binding(),
                   ctes)
               : BaseColumn{};
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      auto& aggregate = downCast<LogicalAggregate>(op);
      if (aggregate.grouping_sets.size() > 1 || aggregate.groups.empty()) {
        return {};
      }
      optional_ptr<const Expression> source;
      if (binding.table_index == aggregate.group_index) {
        if (aggregate.grouping_sets.empty() ||
            aggregate.grouping_sets[0].contains(binding.column_index)) {
          source = aggregate.GetExpression(binding);
        }
      } else if (binding.table_index == aggregate.aggregate_index) {
        const auto& expression =
          downCast<BoundAggregateExpression>(aggregate.GetExpression(binding));
        if (expression.Function().GetName() == FirstFun::Name &&
            !expression.GetFilter() && expression.GetChildren().size() == 1) {
          source = *expression.GetChildren()[0];
        }
      }
      return source &&
                 source->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF
               ? FindBaseColumn(
                   *aggregate.children[0],
                   downCast<BoundColumnRefExpression>(*source).Binding(), ctes)
               : BaseColumn{};
    }
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      ctes.emplace(downCast<LogicalCTE>(op).table_index, op.children[0].get());
      return FindBaseColumn(*op.children[1], binding, ctes);
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      const auto& reference = downCast<LogicalCTERef>(op);
      const auto definition = ctes.find(reference.cte_index);
      if (reference.table_index != binding.table_index ||
          definition == ctes.end()) {
        return {};
      }
      auto& query = *definition->second;
      return FindBaseColumn(
        query, query.GetColumnBindings()[binding.column_index.GetIndex()],
        ctes);
    }
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
      for (idx_t i = 0; i < op.children.size(); ++i) {
        auto found = FindBaseColumn(*op.children[i], binding, ctes);
        if (found.scan) {
          found.nullable |= !JoinOutputPreservesChildNonNullability(
            downCast<LogicalJoin>(op).join_type, i);
          return found;
        }
      }
      return {};
    case LogicalOperatorType::LOGICAL_LIMIT:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_TOP_N:
    case LogicalOperatorType::LOGICAL_SAMPLE:
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_WINDOW:
    case LogicalOperatorType::LOGICAL_UNNEST:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      for (const auto& child : op.children) {
        if (const auto found = FindBaseColumn(*child, binding, ctes);
            found.scan) {
          return found;
        }
      }
      return {};
    default:
      return {};
  }
}

Value KeyOf(const Described& relation, uint32_t position) {
  bool is_unique = false;
  for (const auto& key : relation.keys) {
    if (absl::c_linear_search(key.columns, position)) {
      if (key.primary) {
        return Value{"PRI"};
      }
      is_unique = true;
    }
  }
  return is_unique ? Value{"UNI"} : Value{};
}

Value DefaultText(const LogicalGet& scan, idx_t position,
                  const sdb::catalog::Printer& printer) {
  if (const auto* remote =
        std::get_if<sdb::catalog::RemoteRelation>(&*scan.relation)) {
    const auto& text = remote->object->columns[position].default_text;
    return text.empty() ? Value{} : Value{text};
  }
  const auto* table = scan.GetTable();
  const auto* value = table ? table->columns[position].value.get() : nullptr;
  return value ? Value{printer.Expression(*value)} : Value{};
}

std::unique_ptr<QueryNode> ShowSetting(const Identifier& name) {
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(ConstantExpression::String(name.GetIdentifierName()));
  auto call =
    FunctionExpression::Builtin("current_setting", std::move(arguments));
  const auto option = RuntimeConfig::GetOptionByName(name);
  call->SetAlias(option ? Identifier{option->name} : name);
  auto select = std::make_unique<SelectNode>();
  select->select_list.push_back(std::move(call));
  select->from_table = std::make_unique<EmptyTableRef>();
  return select;
}

std::string ShowTablesFrom(const sdb::catalog::Lookup& lookup,
                           const ShowRef& ref) {
  using enum sdb::catalog::NameSet;
  const auto name_of = [&](sdb::catalog::NameSet set,
                           const QualifiedName& name) -> std::string_view {
    const auto& object = lookup.Get(
      set, {.name = name, .location = ref.query_location, .any_case = true});
    return object.header.name;
  };
  if (ref.name.place.empty()) {
    return ShowTablesQuery(name_of(Places, ref.name));
  }
  const auto schema = name_of(Schemas, ref.name);
  return ShowTablesQuery(name_of(Places, ref.name.place), schema);
}

std::string ListingOf(const sdb::catalog::Lookup& lookup, const ShowRef& ref) {
  switch (ref.show_type) {
    case ShowType::SHOW_DATABASES:
      return std::string{kShowDatabases};
    case ShowType::SHOW_SCHEMAS:
      return std::string{kShowSchemas};
    case ShowType::SHOW_TABLES:
      return ShowTablesQuery();
    case ShowType::SHOW_VARIABLES:
      return std::string{kShowVariables};
    case ShowType::SHOW_ALL_TABLES:
      return std::string{kShowAllTables};
    default:
      SDB_ASSERT(ref.show_type == ShowType::SHOW_FROM);
      return ShowTablesFrom(lookup, ref);
  }
}

}  // namespace

BoundStatement Binder::BindDescribe(ShowRef& ref) {
  const auto binder = CreateBinder(context, this);
  const auto query = binder->Bind(*ref.query);
  const auto bindings = query.plan->GetColumnBindings();
  const sdb::catalog::Printer printer{View(), scope->lookup.Scope().place};

  BoundStatement result{
    .types = std::vector<LogicalType>(6, LogicalType::VARCHAR),
    .names = {"column_name", "column_type", "null", "key", "default", "extra"},
  };
  DataChunk rows;
  rows.Initialize(Allocator::Get(context), result.types);
  auto collection =
    std::make_unique<ColumnDataCollection>(context, result.types);
  ColumnDataAppendState append;
  collection->InitializeAppend(append);

  irs::containers::FlatHashMap<const LogicalGet*, Described> scans;
  Definitions ctes;
  for (idx_t i = 0; i < query.types.size(); ++i) {
    const auto [scan, position, nullable] =
      FindBaseColumn(*query.plan, bindings[i], ctes);
    bool not_null = false;
    Value key;
    Value default_value;
    if (scan) {
      const auto [entry, is_new] = scans.try_emplace(scan);
      auto& relation = entry->second;
      if (is_new) {
        relation.columns = sdb::connector::ColumnsOf(context, *scan->relation);
        relation.keys = sdb::connector::KeysOf(*scan->relation);
      }
      not_null = relation.columns[position].not_null && !nullable;
      key = KeyOf(relation, position);
      default_value = DefaultText(*scan, position, printer);
    }
    rows.data[0].Append(Value{query.names[i].GetIdentifierName()});
    rows.data[1].Append(Value{query.types[i].ToString()});
    rows.data[2].Append(Value{not_null ? "NO" : "YES"});
    rows.data[3].Append(key);
    rows.data[4].Append(default_value);
    rows.data[5].Append(Value{});
    if (rows.size() == STANDARD_VECTOR_SIZE) {
      collection->Append(append, rows);
      rows.Reset();
    }
  }
  collection->Append(append, rows);

  const auto index = GenerateTableIndex();
  bind_context.AddGenericBinding(index, "__show_select", result.names,
                                 result.types);
  result.plan = std::make_unique<LogicalColumnDataGet>(index, result.types,
                                                       std::move(collection));
  return result;
}

BoundStatement Binder::Bind(ShowRef& ref) {
  if (ref.query) {
    return ref.show_type == ShowType::SUMMARY ? BindSummarize(ref)
                                              : BindDescribe(ref);
  }
  if (GetRecorder() && ref.node != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("SHOW is not allowed in a stored definition"));
  }
  auto statement = std::make_unique<SelectStatement>(
    ref.show_type == ShowType::SHOW
      ? ShowSetting(ref.name.name)
      : Parser::GetBuiltinParser().ParseSelectNode(
          ListingOf(scope->lookup, ref)));
  auto names = scope->lookup.Scope();
  names.path = std::make_shared<const sdb::catalog::SearchPath>();
  names.session_objects = false;
  auto& own =
    NewBodyScope({context, View(), std::move(names), scope->lookup.ActsAs()});
  own.unchecked = true;
  own.trusted = true;
  const auto inside = Inside(own);
  SubqueryRef subquery{std::move(statement)};
  return Bind(subquery);
}

}  // namespace duckdb
