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

#include "server/planner/column_origin.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <iterator>
#include <span>
#include <variant>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/merge_into.hpp"
#include "server/planner/operator/write.hpp"

namespace sdb::pg {
namespace {

using duckdb::LogicalOperatorType;

int16_t NumberOf(duckdb::column_t column) {
  if (column < duckdb::VIRTUAL_COLUMN_START) {
    return static_cast<int16_t>(column + 1);
  }
  const std::array system{
    duckdb::COLUMN_IDENTIFIER_CTID, duckdb::COLUMN_IDENTIFIER_XMIN,
    duckdb::COLUMN_IDENTIFIER_CMIN, duckdb::COLUMN_IDENTIFIER_XMAX,
    duckdb::COLUMN_IDENTIFIER_CMAX, connector::kColumnIdentifierTableOid,
  };
  const auto it = absl::c_find(system, column);
  return it == system.end() ? 0 : static_cast<int16_t>(system.begin() - it - 1);
}

const catalog::Object* Listed(const catalog::Relation& relation) {
  if (const auto* system = std::get_if<catalog::SystemRelation>(&relation)) {
    return system->object;
  }
  const auto* local = std::get_if<catalog::LocalRelation>(&relation);
  return local && !local->directory ? local->object : nullptr;
}

ColumnOrigin ReadFrom(const catalog::Relation& relation,
                      duckdb::column_t column) {
  const auto* object = Listed(relation);
  const auto number = object ? NumberOf(column) : int16_t{0};
  if (number == 0) {
    return {};
  }
  const auto& header = object->header;
  return {
    .relation =
      header.kind == catalog::Kind::Index ? header.parent : header.oid,
    .column = number,
  };
}

std::vector<ColumnOrigin> RowOf(const catalog::Relation& relation) {
  std::vector<ColumnOrigin> row;
  const auto* object = Listed(relation);
  const auto* table = object ? object->If<catalog::TableDefinition>() : nullptr;
  if (table) {
    row.reserve(table->columns.size());
    for (const auto& column : connector::RowColumns(*table)) {
      row.push_back(ReadFrom(relation, &column - table->columns.data()));
    }
  }
  return row;
}

class Origins final {
 public:
  explicit Origins(const duckdb::Binder& binder) : _binder{binder} {}

  void Add(duckdb::LogicalOperator& op) {
    for (const auto index : op.GetTableIndex()) {
      _makers.try_emplace(index, &op);
    }
    for (const auto& child : op.children) {
      Add(*child);
    }
  }

  std::vector<ColumnOrigin> Of(duckdb::LogicalOperator& op) {
    std::vector<ColumnOrigin> origins;
    const auto bindings = op.GetColumnBindings();
    origins.reserve(bindings.size());
    absl::c_transform(bindings, std::back_inserter(origins),
                      [&](const auto& binding) { return Of(binding); });
    return origins;
  }

 private:
  ColumnOrigin Of(duckdb::ColumnBinding binding) {
    while (true) {
      const auto column = binding.column_index.GetIndex();
      if (const auto* view = _binder.ViewAt(binding.table_index)) {
        return {.relation = view->header.oid, .column = NumberOf(column)};
      }
      const auto maker = _makers.find(binding.table_index);
      if (maker == _makers.end()) {
        return {};
      }
      auto& op = *maker->second;
      const duckdb::Expression* shown = nullptr;
      switch (op.type) {
        case LogicalOperatorType::LOGICAL_GET: {
          const auto& get = irs::utils::downCast<duckdb::LogicalGet>(op);
          return get.relation
                   ? ReadFrom(*get.relation,
                              get.GetColumnIndex(binding).GetPrimaryIndex())
                   : ColumnOrigin{};
        }
        case LogicalOperatorType::LOGICAL_INSERT:
        case LogicalOperatorType::LOGICAL_UPDATE:
        case LogicalOperatorType::LOGICAL_DELETE:
        case LogicalOperatorType::LOGICAL_MERGE_INTO:
          return At(op, column);
        case LogicalOperatorType::LOGICAL_CTE_REF: {
          const auto query = _makers.find(
            irs::utils::downCast<duckdb::LogicalCTERef>(op).cte_index);
          return query == _makers.end() ? ColumnOrigin{}
                                        : At(*query->second, column);
        }
        case LogicalOperatorType::LOGICAL_PROJECTION:
          shown = op.expressions[column].get();
          break;
        case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
          const auto& aggregate =
            irs::utils::downCast<duckdb::LogicalAggregate>(op);
          if (binding.table_index == aggregate.group_index) {
            shown = aggregate.groups[column].get();
            break;
          }
          if (binding.table_index != aggregate.aggregate_index ||
              !aggregate.removes_duplicates) {
            return {};
          }
          const auto& first =
            irs::utils::downCast<duckdb::BoundAggregateExpression>(
              *aggregate.expressions[column]);
          if (first.Function().GetName() != duckdb::FirstFun::Name ||
              first.GetChildren().size() != 1) {
            return {};
          }
          shown = first.GetChildren()[0].get();
          break;
        }
        default:
          return {};
      }
      if (irs::pg::IsTid(shown->GetReturnType()) &&
          duckdb::BoundCastExpression::IsCast(*shown)) {
        return OfRow(duckdb::BoundCastExpression::Child(
          irs::utils::downCast<duckdb::BoundFunctionExpression>(*shown)));
      }
      if (shown->GetExpressionClass() !=
          duckdb::ExpressionClass::BOUND_COLUMN_REF) {
        return {};
      }
      binding = irs::utils::downCast<duckdb::BoundColumnRefExpression>(*shown)
                  .Binding();
    }
  }

  ColumnOrigin OfRow(const duckdb::Expression& address) const {
    if (address.GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_COLUMN_REF) {
      return {};
    }
    const auto binding =
      irs::utils::downCast<duckdb::BoundColumnRefExpression>(address).Binding();
    const auto maker = _makers.find(binding.table_index);
    if (maker == _makers.end() ||
        maker->second->type != LogicalOperatorType::LOGICAL_GET) {
      return {};
    }
    const auto& get = irs::utils::downCast<duckdb::LogicalGet>(*maker->second);
    return get.relation && get.GetColumnIndex(binding).GetPrimaryIndex() ==
                             connector::kColumnIdentifierRowId
             ? ReadFrom(*get.relation, duckdb::COLUMN_IDENTIFIER_CTID)
             : ColumnOrigin{};
  }

  ColumnOrigin At(duckdb::LogicalOperator& op, uint64_t column) {
    const auto [it, inserted] = _whole.try_emplace(&op);
    auto& origins = it->second;
    if (inserted) {
      switch (op.type) {
        case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
          origins = Of(*op.children.front());
          break;
        case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
          break;
        default: {
          auto& write = static_cast<duckdb::LogicalWrite&>(op);
          if (write.return_chunk) {
            origins = RowOf(write.relation);
            AddPassed(write, origins);
          }
        }
      }
    }
    return column < origins.size() ? origins[column] : ColumnOrigin{};
  }

  void AddPassed(duckdb::LogicalWrite& write,
                 std::vector<ColumnOrigin>& origins) {
    if (write.passed.empty() || origins.empty()) {
      return;
    }
    const auto count = write.passed.size();
    const auto inputs =
      write.type == LogicalOperatorType::LOGICAL_MERGE_INTO
        ? std::span{write.children.front()->expressions}.subspan(
            irs::utils::downCast<duckdb::LogicalMergeInto>(write).passed_start,
            count)
        : write.PassedInputs();
    origins.resize(write.GetColumnBindings().size() - count);
    for (const auto& input : inputs) {
      origins.push_back(
        Of(irs::utils::downCast<duckdb::BoundColumnRefExpression>(*input)
             .Binding()));
    }
  }

  const duckdb::Binder& _binder;
  irs::containers::FlatHashMap<duckdb::TableIndex, duckdb::LogicalOperator*>
    _makers;
  irs::containers::NodeHashMap<const duckdb::LogicalOperator*,
                               std::vector<ColumnOrigin>>
    _whole;
};

}  // namespace

std::vector<ColumnOrigin> OriginsOf(const duckdb::Binder& binder,
                                    duckdb::LogicalOperator& plan) {
  Origins origins{binder};
  origins.Add(plan);
  return origins.Of(plan);
}

}  // namespace sdb::pg
