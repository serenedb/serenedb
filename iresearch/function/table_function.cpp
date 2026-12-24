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

#include "iresearch/function/table_function.hpp"

#include "iresearch/planner/binder.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

std::unique_ptr<FunctionData> BindSuccess(ClientContext&,
                                          TableFunctionBindInput&,
                                          std::vector<LogicalType>& types,
                                          std::vector<Identifier>& names) {
  types.emplace_back(LogicalType::BOOLEAN);
  names.emplace_back("success");
  return nullptr;
}

sdb::catalog::Oid TableFunctionBindInput::BoundRole() const {
  return binder ? binder->BoundRole() : 0;
}

TableFunctionInitInput::TableFunctionInitInput(
  optional_ptr<const FunctionData> bind_data, std::vector<column_t> column_ids,
  const std::vector<idx_t>& projection_ids,
  optional_ptr<TableFilterSet> filters,
  optional_ptr<SampleOptions> sample_options,
  optional_ptr<const PhysicalOperator> op)
  : bind_data{bind_data},
    column_ids{std::move(column_ids)},
    projection_ids{projection_ids},
    filters{filters},
    sample_options{sample_options},
    op{op} {
  column_indexes.reserve(this->column_ids.size());
  for (const auto column : this->column_ids) {
    column_indexes.emplace_back(column);
  }
}

TableFunctionInitInput::TableFunctionInitInput(
  optional_ptr<const FunctionData> bind_data,
  std::vector<ColumnIndex> column_indexes,
  const std::vector<idx_t>& projection_ids,
  optional_ptr<TableFilterSet> filters,
  optional_ptr<SampleOptions> sample_options,
  optional_ptr<const PhysicalOperator> op)
  : bind_data{bind_data},
    column_indexes{std::move(column_indexes)},
    projection_ids{projection_ids},
    filters{filters},
    sample_options{sample_options},
    op{op} {
  column_ids.reserve(this->column_indexes.size());
  for (const auto& column : this->column_indexes) {
    column_ids.push_back(column.GetPrimaryIndex());
  }
}

bool TableFunctionInitInput::CanRemoveFilterColumns() const {
  if (projection_ids.empty()) {
    return false;
  }
  if (projection_ids.size() != column_ids.size()) {
    return true;
  }
  for (idx_t i = 0; i < projection_ids.size(); ++i) {
    if (projection_ids[i] != i) {
      return true;
    }
  }
  return false;
}

bool TableFunctionInput::HandleBlocked(AsyncResult& blocked) {
  SDB_ASSERT(blocked.GetResultType() == AsyncResultType::BLOCKED);
  if (results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR) {
    async_result = std::move(blocked);
    return true;
  }
  blocked.ExecuteTasksSynchronously();
  SDB_ENSURE(blocked.GetResultType() == AsyncResultType::HAVE_MORE_OUTPUT);
  return false;
}

TableFunction::TableFunction(Identifier name, FunctionSignature signature,
                             table_function_t function,
                             table_function_bind_t bind,
                             table_function_init_global_t init_global,
                             table_function_init_local_t init_local)
  : BaseTableFunction{function, bind, init_global, init_local},
    SimpleFunction{std::move(name), std::move(signature)} {}

TableFunction::TableFunction(FunctionSignature signature,
                             table_function_t function,
                             table_function_bind_t bind,
                             table_function_init_global_t init_global,
                             table_function_init_local_t init_local)
  : TableFunction{Identifier{}, std::move(signature), function, bind,
                  init_global,  init_local} {}

TableFunction::TableFunction(Identifier name,
                             std::vector<LogicalType> arguments,
                             table_function_t function,
                             table_function_bind_t bind,
                             table_function_init_global_t init_global,
                             table_function_init_local_t init_local)
  : TableFunction{std::move(name),
                  FunctionSignature{std::move(arguments), LogicalType::INVALID},
                  function,
                  bind,
                  init_global,
                  init_local} {}

TableFunction::TableFunction(std::vector<LogicalType> arguments,
                             table_function_t function,
                             table_function_bind_t bind,
                             table_function_init_global_t init_global,
                             table_function_init_local_t init_local)
  : TableFunction{Identifier{}, std::move(arguments), function, bind,
                  init_global,  init_local} {}

TableFunction::TableFunction(Identifier name,
                             std::initializer_list<LogicalType> arguments,
                             table_function_t function,
                             table_function_bind_t bind,
                             table_function_init_global_t init_global,
                             table_function_init_local_t init_local)
  : TableFunction{std::move(name),
                  std::vector<LogicalType>(arguments),
                  function,
                  bind,
                  init_global,
                  init_local} {}

TableFunction::TableFunction(std::initializer_list<LogicalType> arguments,
                             table_function_t function,
                             table_function_bind_t bind,
                             table_function_init_global_t init_global,
                             table_function_init_local_t init_local)
  : TableFunction{Identifier{}, std::vector<LogicalType>(arguments),
                  function,     bind,
                  init_global,  init_local} {}

BoundTableFunction::BoundTableFunction(const TableFunction& function)
  : BoundTableFunction{std::make_shared<const TableFunction>(function)} {}

BoundTableFunction::BoundTableFunction(
  std::shared_ptr<const TableFunction> function)
  : BaseTableFunction{*function}, _definition{std::move(function)} {
  name = _definition->GetName();
  TakePositionalTypes();
  positional_arguments = arguments.size();
}

void BoundTableFunction::TakePositionalTypes() {
  const auto& signature = GetSignature();
  const auto count = signature.GetPositionalParameterCount();
  arguments.clear();
  arguments.reserve(count);
  for (idx_t i = 0; i < count; ++i) {
    arguments.push_back(signature.GetParameter(i).GetType());
  }
}

void BoundTableFunction::SetCallArguments(
  const std::vector<Value>& parameters,
  const named_argument_map_t& named_parameters) {
  const auto& signature = GetSignature();
  TakePositionalTypes();
  const auto* args = signature.GetArgs();
  const bool typed = args && args->GetType().id() != LogicalTypeId::ANY;
  for (idx_t i = arguments.size(); i < parameters.size(); ++i) {
    arguments.push_back(typed ? args->GetType() : parameters[i].type());
  }
  const auto positional = arguments.size();
  std::vector<Identifier> names;
  for (const auto& [name, value] : named_parameters) {
    const auto index = signature.GetParameterIndexByName(name);
    if (!index.IsValid()) {
      if (signature.GetKwargs()) {
        names.push_back(name);
        arguments.push_back(value.type());
      }
      continue;
    }
    const auto& parameter = signature.GetParameter(index.GetIndex());
    if (!parameter.AcceptsPosition()) {
      names.push_back(name);
      arguments.push_back(parameter.GetType());
    }
  }
  SetNamedArguments(positional, std::move(names));
}

bool BoundTableFunction::operator==(const BoundTableFunction& other) const {
  return name == other.name && arguments == other.arguments &&
         BaseTableFunction::operator==(other);
}

}  // namespace duckdb
