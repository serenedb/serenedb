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

#include "connector/index_rows.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/strip.h>

#include <iresearch/common/multi_file/multi_file_reader.hpp>
#include <iresearch/common/multi_file/multi_file_states.hpp>
#include <iresearch/function/function_binder.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/logical_operator_visitor.hpp>
#include <iresearch/planner/operator/logical_build_index.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <ranges>
#include <utility>
#include <vector>

#include "catalog/definition.hpp"
#include "connector/index_form.hpp"
#include "connector/view_fast_path.hpp"

namespace sdb::connector {
namespace {

using catalog::IndexDefinition;
using catalog::ViewDefinition;

constexpr auto kFileIndex =
  duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX;

bool IsImmutable(const duckdb::LogicalOperator& plan) {
  bool immutable = true;
  duckdb::LogicalOperatorVisitor::EnumerateExpressions(
    plan, [&](const std::unique_ptr<duckdb::Expression>* expression) {
      immutable = immutable && (*expression)->IsConsistent();
    });
  return immutable && absl::c_all_of(plan.children, [](const auto& child) {
           return IsImmutable(*child);
         });
}

duckdb::ColumnBinding CarryUp(duckdb::LogicalOperator& plan,
                              duckdb::ColumnBinding column,
                              const duckdb::LogicalType& type) {
  if (plan.type == duckdb::LogicalOperatorType::LOGICAL_GET) {
    return column;
  }
  const auto below = CarryUp(*plan.children.front(), column, type);
  if (plan.type != duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    return below;
  }
  auto& projection = irs::utils::downCast<duckdb::LogicalProjection>(plan);
  projection.expressions.push_back(
    std::make_unique<duckdb::BoundColumnRefExpression>(type, below));
  return {projection.table_index,
          duckdb::ProjectionIndex{projection.expressions.size() - 1}};
}

struct KeyPart {
  duckdb::ProjectionIndex slot;
  std::unique_ptr<duckdb::Expression> value;
};

KeyPart ReadKeyPart(duckdb::LogicalOperator& plan, duckdb::LogicalGet& scan,
                    duckdb::column_t column) {
  auto slot = scan.TryGetProjectionIndex(column);
  if (!slot.IsValid()) {
    slot = scan.AddColumnId(column);
  }
  if (column == kFileIndex) {
    scan.virtual_columns.try_emplace(
      column, duckdb::TableColumn{"file_index", duckdb::LogicalType::UBIGINT});
  }
  const auto& type = scan.GetColumnType(scan.GetColumnIndex(slot));
  return {
    .slot = slot,
    .value = std::make_unique<duckdb::BoundColumnRefExpression>(
      type, CarryUp(plan, {scan.table_index, slot}, type)),
  };
}

bool ScanOnly(duckdb::LogicalGet& scan, duckdb::ProjectionIndex file_index,
              const ChangedFiles& changed) {
  auto& bind = irs::utils::downCast<duckdb::MultiFileBindData>(*scan.bind_data);
  if (SnapshotOf(*bind.file_list) != changed.version) {
    return false;
  }
  const auto files = ListSourceFiles(*bind.file_list);
  auto wanted = std::make_unique<duckdb::BoundOperatorExpression>(
    duckdb::ExpressionType::COMPARE_IN, duckdb::LogicalType::BOOLEAN);
  auto& values = wanted->GetChildrenMutable();
  values.reserve(changed.files.size() + 1);
  values.push_back(std::make_unique<duckdb::BoundReferenceExpression>(
    duckdb::LogicalType::UBIGINT, 0));
  for (const auto& file : changed.files) {
    const auto position = file.file_id - changed.first_id;
    if (position >= files.size() || files[position].path != file.path) {
      return false;
    }
    values.push_back(std::make_unique<duckdb::BoundConstantExpression>(
      duckdb::Value::UBIGINT(position)));
  }
  bind.initial_reader.reset();
  scan.table_filters.PushFilter(
    file_index, std::make_unique<duckdb::ExpressionFilter>(std::move(wanted)));
  return true;
}

class ViewRow final {
 public:
  ViewRow(duckdb::ClientContext& context, const catalog::Object& view,
          duckdb::BoundStatement& rows)
    : _context{context},
      _view{view},
      _types{rows.types},
      _bindings{rows.plan->GetColumnBindings()} {}

  std::unique_ptr<duckdb::Expression> Column(size_t position) const {
    return std::make_unique<duckdb::BoundColumnRefExpression>(
      _types[position], _bindings[position]);
  }

  std::unique_ptr<duckdb::Expression> Compute(
    const duckdb::ParsedExpression& expression,
    const duckdb::LogicalType& type) const {
    auto bound = BindOverColumns(_context, _view, expression, type);
    duckdb::ExpressionIterator::VisitExpressionMutable<
      duckdb::BoundColumnRefExpression>(
      bound, [&](const duckdb::BoundColumnRefExpression& column,
                 std::unique_ptr<duckdb::Expression>& reference) {
        reference = Column(column.Binding().column_index.GetIndex());
      });
    return bound;
  }

 private:
  duckdb::ClientContext& _context;
  const catalog::Object& _view;
  std::span<const duckdb::LogicalType> _types;
  std::vector<duckdb::ColumnBinding> _bindings;
};

const duckdb::ParsedExpression& ExpressionOf(const IndexDefinition& index,
                                             size_t key) {
  return key < index.keys.size()
           ? *index.keys[key].expression
           : *index.included[key - index.keys.size()].expression;
}

}  // namespace

duckdb::BoundStatement BindRowsOf(duckdb::Binder& binder,
                                  const catalog::Object& view) {
  duckdb::BaseTableRef relation;
  relation.reference.oid = view.header.oid;
  auto rows = binder.BindTarget(relation, duckdb::TableRefUse::UTILITY_TARGET);
  while (rows.plan->type == duckdb::LogicalOperatorType::LOGICAL_SECURE_VIEW) {
    rows.plan = std::move(rows.plan->children.front());
  }
  return rows;
}

duckdb::LogicalGet& ScanOf(duckdb::LogicalOperator& plan) {
  auto* scan = &plan;
  while (scan->type != duckdb::LogicalOperatorType::LOGICAL_GET) {
    SDB_ASSERT(!scan->children.empty());
    scan = scan->children.front().get();
  }
  return irs::utils::downCast<duckdb::LogicalGet>(*scan);
}

SourceUse UseOfSource(const duckdb::LogicalOperator& plan) noexcept {
  SourceUse use;
  for (const auto* part = &plan; !part->children.empty();
       part = part->children.front().get()) {
    use.alone = use.alone && part->children.size() == 1;
    switch (part->type) {
      case duckdb::LogicalOperatorType::LOGICAL_PROJECTION:
      case duckdb::LogicalOperatorType::LOGICAL_FILTER:
      case duckdb::LogicalOperatorType::LOGICAL_ORDER_BY:
      case duckdb::LogicalOperatorType::LOGICAL_UNNEST:
        break;
      default:
        use.row_by_row = false;
        break;
    }
  }
  return use;
}

std::optional<IndexRows> BindIndexRows(duckdb::Binder& binder,
                                       const catalog::Object& view,
                                       const catalog::Object& index,
                                       const ChangedFiles* changed) {
  auto& context = binder.context;
  const auto& definition = index.As<IndexDefinition>();
  const auto& form = *definition.form;
  auto rows = BindRowsOf(binder, view);
  if (!IsImmutable(*rows.plan)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
      ERR_MSG("functions in the definition of an indexed view must be marked "
              "IMMUTABLE"),
      ERR_DETAIL("View \"", view.header.name,
                 "\" calls a function whose result depends on the session or "
                 "the query, so its index would hold one reader's rows."));
  }

  IndexRows result;
  duckdb::IndexInput input;
  std::vector<std::unique_ptr<duckdb::Expression>> key;
  if (const auto source =
        ResolveViewFastPath(context, view.As<ViewDefinition>(),
                            definition.options, form.remote_key)) {
    RequireStoredKey(*source, index.header.name);
    auto& scan = ScanOf(*rows.plan);
    if (IsFilePkSpec(source->pk_spec) && !changed) {
      result.manifest = CaptureManifest(
        context, *source,
        irs::utils::downCast<duckdb::MultiFileBindData>(*scan.bind_data));
      if (!IsGlobPK(source->pk_spec) && result.manifest->entries.size() > 1) {
        const auto path = source->args.front().GetValue<std::string>();
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("view \"", view.header.name,
                  "\" reads several files through \"", path,
                  "\", which is not a glob"),
          ERR_HINT("Name the files in the view with a glob, such as \"",
                   absl::StripSuffix(path, "/"), "/*\"."));
      }
    }
    if (form.pk == search::PkColumnKind::Has) {
      for (const auto column : BackfillPkVirtualColumns(*source)) {
        auto part = ReadKeyPart(*rows.plan, scan, column);
        if (changed && column == kFileIndex) {
          if (!ScanOnly(scan, part.slot, *changed)) {
            return std::nullopt;
          }
          std::vector<std::unique_ptr<duckdb::Expression>> sum;
          sum.push_back(std::move(part.value));
          sum.push_back(std::make_unique<duckdb::BoundConstantExpression>(
            duckdb::Value::UBIGINT(changed->first_id)));
          part.value = duckdb::FunctionBinder{binder}.BindScalarFunction(
            "+", std::move(sum), true);
        }
        key.push_back(std::move(part.value));
      }
      if (auto type = source->GeneratedPkType();
          key.size() > 1 || source->pk_spec == PkSpec::ExternalColumnKey) {
        input.key_struct = std::move(type);
      }
    }
  }
  input.key_parts = static_cast<uint32_t>(key.size());

  const ViewRow row{context, view, rows};
  if (definition.predicate) {
    auto kept = std::make_unique<duckdb::LogicalFilter>(
      row.Compute(*definition.predicate, duckdb::LogicalType::BOOLEAN));
    kept->children.push_back(std::move(rows.plan));
    rows.plan = std::move(kept);
  }
  std::vector<std::unique_ptr<duckdb::Expression>> values;
  std::vector<std::unique_ptr<duckdb::Expression>> computed;
  for (size_t i = 0; i != form.keys.size(); ++i) {
    const auto& part = form.keys[i];
    if (part.expression.Empty()) {
      if (!absl::c_linear_search(input.columns, part.column)) {
        input.columns.push_back(part.column);
        values.push_back(row.Column(part.column));
      }
    } else if (!absl::c_linear_search(input.expressions, part.field)) {
      input.expressions.push_back(part.field);
      computed.push_back(row.Compute(ExpressionOf(definition, i), part.type));
    }
  }
  values.append_range(key | std::views::as_rvalue);
  values.append_range(computed | std::views::as_rvalue);
  auto projection = std::make_unique<duckdb::LogicalProjection>(
    binder.GenerateTableIndex(), std::move(values));
  projection->children.push_back(std::move(rows.plan));
  result.fill = {
    .plan = std::make_unique<duckdb::LogicalBuildIndex>(
      index.header.oid, std::move(input), std::move(projection)),
    .types = {duckdb::LogicalType::BOOLEAN},
    .names = {duckdb::Identifier{"Success"}},
  };
  return result;
}

}  // namespace sdb::connector
