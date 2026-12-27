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

#include "connector/functions/es_copy.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <simdjson.h>

#include <iresearch/common/allocator.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/execution/expression_executor_state.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <utility>

#include "catalog/definition.hpp"
#include "connector/functions/es_alias.hpp"
#include "connector/functions/es_common.hpp"
#include "connector/functions/es_mapping.hpp"
#include "network/http/es/source_filter.hpp"
#include "pg/connection_context.hpp"
#include "search/store.hpp"
#include "utils/json_builder.hpp"
#include "utils/simdjson_sink.hpp"

namespace sdb::connector {
namespace {

struct CopyBindData final : duckdb::FunctionData {
  EsCopy* copy = nullptr;
  std::shared_ptr<const EsWriteBindData> target;

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<CopyBindData>(*this);
  }
  bool Equals(const duckdb::FunctionData& other) const final {
    const auto& data = irs::utils::downCast<CopyBindData>(other);
    return copy == data.copy && target == data.target;
  }
  bool SupportStatementCache() const final { return false; }
};

std::unique_ptr<CopyBindData> BindCopy(duckdb::BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto* copy = ConnectionContext::Get(context).GetSideChannel<EsCopy>();
  if (!copy) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(input.GetBoundFunction().GetName().GetIdentifierName(),
              " can only be called by the Elasticsearch API"));
  }
  auto data = std::make_unique<CopyBindData>();
  data->copy = copy;
  data->target =
    copy->Target(context, input.HasBinder() ? &input.GetBinder() : nullptr);
  return data;
}

const CopyBindData& BindDataOf(const duckdb::BoundFunctionExpression& expr) {
  return irs::utils::downCast<CopyBindData>(*expr.BindInfo());
}

const CopyBindData& BindDataOf(duckdb::ExpressionState& state) {
  return BindDataOf(
    irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr));
}

std::unique_ptr<duckdb::FunctionData> BindDocument(
  duckdb::BindScalarFunctionInput& input) {
  auto data = BindCopy(input);
  if (!data->target) {
    ThrowNoSuchIndex(data->copy->Index());
  }
  input.GetBoundFunction().SetReturnType(data->copy->Row());
  return data;
}

std::unique_ptr<duckdb::FunctionData> BindFilterSource(
  duckdb::BindScalarFunctionInput& input) {
  return BindCopy(input);
}

struct FilterState final : duckdb::FunctionLocalState {
  explicit FilterState(const network::http::es::SourceFilter& filter)
    : writer{filter} {}

  network::http::es::SourceWriter writer;
  utils::JsonBuilder text;
};

std::unique_ptr<duckdb::FunctionLocalState> InitFilterSource(
  duckdb::ExpressionState&, const duckdb::BoundFunctionExpression& expr,
  duckdb::FunctionData*) {
  return std::make_unique<FilterState>(BindDataOf(expr).copy->Filter());
}

void FilterSourceFunction(duckdb::DataChunk& args,
                          duckdb::ExpressionState& state,
                          duckdb::Vector& result) {
  auto& local = irs::utils::downCast<FilterState>(
    *duckdb::ExecuteFunctionState::GetFunctionState(state));
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    args.data[0], result, args.size(), [&](duckdb::string_t source) {
      local.text.Clear();
      local.writer.Append(source.AsView(), local.text);
      return duckdb::StringVector::AddString(result, local.text.View());
    });
}

struct DocumentState final : duckdb::FunctionLocalState {
  DocumentState(duckdb::ClientContext& context, const EsCopy& copy) {
    std::vector<duckdb::LogicalType> types;
    for (const auto& [name, type] :
         duckdb::StructType::GetChildTypes(copy.Row())) {
      types.push_back(type);
    }
    rows.Initialize(duckdb::BufferAllocator::Get(context), types);
  }

  utils::JsonParser json;
  EsFieldOrder fields{};
  duckdb::DataChunk rows;
};

std::unique_ptr<duckdb::FunctionLocalState> InitDocument(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression& expr,
  duckdb::FunctionData*) {
  return std::make_unique<DocumentState>(state.GetContext(),
                                         *BindDataOf(expr).copy);
}

[[noreturn]] IRS_NO_INLINE void ThrowNoSource(std::string_view index,
                                              std::string_view id) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("[", index, "][", id, "] didn't store _source"));
}

void DocumentFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                      duckdb::Vector& result) {
  // Has the stored text share the memory of the argument.
  static const auto kShared = std::make_shared<const std::string>();
  const auto& data = BindDataOf(state);
  const auto& target = *data.target;
  auto& local = irs::utils::downCast<DocumentState>(
    *duckdb::ExecuteFunctionState::GetFunctionState(state));
  auto& rows = local.rows;
  rows.Reset();
  args.Flatten();
  const auto count = args.size();
  const auto* ids = duckdb::FlatVector::GetData<duckdb::string_t>(args.data[0]);
  const auto* sources =
    duckdb::FlatVector::GetData<duckdb::string_t>(args.data[1]);
  const auto& stored = duckdb::FlatVector::Validity(args.data[1]);
  duckdb::StringVector::AddHeapReference(rows.data[target.source_column],
                                         args.data[1]);
  duckdb::idx_t row = 0;
  try {
    for (; row < count; ++row) {
      const auto id = ids[row].AsView();
      if (!stored.RowIsValid(row)) {
        ThrowNoSource(target.index, id);
      }
      const auto source = sources[row].AsView();
      if (local.json.Parse(source) != simdjson::SUCCESS) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
          ERR_MSG("failed to parse document for index [", target.index, "]"));
      }
      WriteEsDocRow(target, local.fields, local.json.Document(), id, source,
                    rows, row, kShared);
    }
  } catch (const irs::SqlException& error) {
    if (error.error().errcode != ERRCODE_UNDEFINED_COLUMN) {
      data.copy->Fail(ids[row].AsView(), error);
    }
    throw;
  }
  data.copy->Count(static_cast<int64_t>(count));
  rows.SetChildCardinality(count);
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto& columns = duckdb::StructVector::GetEntries(result);
  for (size_t i = 0; i != columns.size(); ++i) {
    columns[i].Reference(rows.data[i]);
  }
}

// Leaves a document that can't be read to the write.
void AppendNewFields(const EsWriteBindData* target, std::string_view source,
                     utils::JsonParser& json, std::vector<std::string>& out) {
  simdjson::ondemand::object object;
  if (json.Parse(source) != simdjson::SUCCESS ||
      json.Document().get_object().get(object) != simdjson::SUCCESS) {
    return;
  }
  for (auto field : object) {
    std::string_view name;
    simdjson::ondemand::value value;
    if (field.unescaped_key().get(name) != simdjson::SUCCESS ||
        field.value().get(value) != simdjson::SUCCESS) {
      return;
    }
    const auto top = EsTopName(name);
    if (!target) {
      if (HasEsValue(value)) {
        out.emplace_back(top);
      }
      continue;
    }
    const auto known = target->field_columns.find(name);
    if (known == target->field_columns.end()) {
      if (target->dynamic == EsDynamic::True &&
          !target->aliases.contains(top) &&
          !target->disabled_fields.contains(top) && HasEsValue(value)) {
        out.emplace_back(top);
      }
      continue;
    }
    const auto* options = known->second.options;
    if (!options) {
      continue;
    }
    const bool constant = options->Is(EsFieldRule::Kind::Constant) &&
                          options->rule->constant.empty();
    if ((constant || !options->unmapped_targets.empty()) && HasEsValue(value)) {
      if (constant) {
        out.emplace_back(name);
      }
      out.append_range(options->unmapped_targets);
    }
  }
}

void NewFieldsFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                       duckdb::Vector& result) {
  const auto* target = BindDataOf(state).target.get();
  duckdb::UnifiedVectorFormat sources;
  args.data[0].ToUnifiedFormat(sources);
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  utils::JsonParser json;
  std::vector<std::string> names;
  std::vector<duckdb::Value> values;
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto at = sources.sel->get_index(row);
    names.clear();
    if (!target) {
      names.emplace_back();
    }
    if (sources.validity.RowIsValid(at)) {
      AppendNewFields(target, sources.GetData<duckdb::string_t>()[at].AsView(),
                      json, names);
    }
    values.clear();
    for (auto& name : names) {
      values.emplace_back(std::move(name));
    }
    result.SetValue(row, duckdb::Value::LIST(duckdb::LogicalType::VARCHAR,
                                             std::move(values)));
  }
}

}  // namespace

std::shared_ptr<const EsWriteBindData> EsCopy::Target(
  duckdb::ClientContext& context, duckdb::Binder* binder) {
  if (!_target) {
    const auto lookup =
      binder ? binder->GetLookup() : catalog::SessionLookup(context);
    if (!FindEsTable(lookup, _index, catalog::AclMode::NoRights)) {
      return nullptr;
    }
    std::vector<duckdb::LogicalType> types;
    std::vector<duckdb::Identifier> names;
    _target =
      BindEsWriteTarget(context, binder, std::string{_index}, types, names);
    duckdb::child_list_t<duckdb::LogicalType> columns;
    columns.reserve(names.size());
    for (size_t i = 0; i != names.size(); ++i) {
      columns.emplace_back(std::move(names[i]), std::move(types[i]));
    }
    _row = duckdb::LogicalType::STRUCT(std::move(columns));
  }
  return _target;
}

void EsCopy::Fail(std::string_view id, const std::exception& error) {
  absl::MutexLock lock{&_mutex};
  if (!_failure) {
    _failure.emplace(std::string{id}, duckdb::ErrorData{error});
  }
}

std::optional<EsDocumentFailure> EsCopy::TakeFailure() {
  absl::MutexLock lock{&_mutex};
  return std::exchange(_failure, std::nullopt);
}

std::vector<std::string> EsDerivedColumns(const catalog::Lookup& lookup,
                                          std::string_view index) {
  const auto table = GetEsTable(lookup, index, catalog::AclMode::NoRights);
  std::vector<std::string> columns;
  bool vectors = false;
  for (const auto& column :
       table.object->As<catalog::TableDefinition>().columns) {
    if (column.name != kEsIdColumn && column.name != kEsSourceColumn) {
      columns.push_back(column.name);
      vectors |= EsColumnType(column) == kEsVectorType;
    }
  }
  // It has no vectors, which are in their columns.
  if (vectors || columns.empty()) {
    columns.emplace_back(kEsSourceColumn);
  }
  return columns;
}

EsDestination FindEsDestination(const catalog::Lookup& lookup,
                                std::string_view name, bool require_alias) {
  const auto documents = [](const catalog::LocalRelation& table) {
    return table.object->RunningAs<search::Store>().LiveDocs();
  };
  if (!require_alias && !FindEsAlias(lookup, name)) {
    const auto table = FindEsTable(lookup, name, catalog::AclMode::NoRights);
    return {.index = std::string{name},
            .exists = table.has_value(),
            .empty = !table || documents(*table) == 0};
  }
  auto index = ResolveEsWriteIndex(lookup, name, require_alias);
  const auto table = GetEsTable(lookup, index, catalog::AclMode::NoRights);
  return {.index = std::move(index), .empty = documents(table) == 0};
}

void RegisterEsCopy(duckdb::BuiltinFunctions& loader) {
  const auto kVarchar = duckdb::LogicalType::VARCHAR;
  duckdb::ScalarFunction document{duckdb::Identifier{kEsDocumentFunction},
                                  {kVarchar, kVarchar},
                                  duckdb::LogicalType::ANY,
                                  DocumentFunction,
                                  BindDocument};
  document.SetInitStateCallback(InitDocument);
  document.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  document.SetFallible();
  loader.AddFunction(std::move(document));
  duckdb::ScalarFunction fields{
    duckdb::Identifier{kEsNewFieldsFunction},
    {kVarchar},
    duckdb::LogicalType::LIST(kVarchar),
    NewFieldsFunction,
    [](duckdb::BindScalarFunctionInput& input)
      -> std::unique_ptr<duckdb::FunctionData> { return BindCopy(input); }};
  fields.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  loader.AddFunction(std::move(fields));
  duckdb::ScalarFunction filter{duckdb::Identifier{kEsFilterSourceFunction},
                                {kVarchar},
                                kVarchar,
                                FilterSourceFunction,
                                BindFilterSource};
  filter.SetInitStateCallback(InitFilterSource);
  loader.AddFunction(std::move(filter));
}

}  // namespace sdb::connector
