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

#include "server/parser/tableref/table_function.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <functional>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/window/functions.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/query_node/set_operation.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/bind_helpers.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/bound_parameter_map.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/expression_binder/table_function.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/window.hpp"
#include "server/planner/planning_reads.hpp"
#include "server/planner/relation/column.hpp"
#include "server/planner/routine.hpp"
#include "server/planner/table_binding.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

struct CallArguments {
  std::vector<std::unique_ptr<Expression>> positional;
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> named;
  BoundStatement input;
  std::vector<LogicalType> input_types;
  bool in_out = false;
};

namespace {

using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::TableFunctionDefinition;

enum class CallShape : uint8_t {
  Table,
  InOut,
  TableParameter,
};

bool IsText(const ParsedExpression& expression) {
  return expression.GetExpressionClass() == ExpressionClass::CONSTANT &&
         downCast<ConstantExpression>(expression).GetLiteral().kind ==
           LiteralKind::STRING;
}

bool ReadsNoColumns(std::span<const FunctionArgument> arguments) {
  return absl::c_all_of(arguments, [](const FunctionArgument& argument) {
    return argument.GetExpression().IsScalar();
  });
}

bool WaitsForValues(optional_ptr<BoundParameterMap> parameters,
                    std::span<const FunctionArgument> arguments) {
  return parameters && parameters->GetParameterData().empty() &&
         absl::c_any_of(arguments,
                        [](const FunctionArgument& argument) {
                          return argument.GetExpression().HasParameter();
                        }) &&
         absl::c_none_of(arguments, [](const FunctionArgument& argument) {
           return argument.HasName();
         });
}

CallShape ShapeOf(const TableFunctionSet& functions, bool is_table) {
  if (is_table) {
    return CallShape::Table;
  }
  const bool takes_table =
    absl::c_any_of(functions.functions, [](const auto& function) {
      return absl::c_any_of(
        function->GetSignature().GetParameters(), [](const auto& parameter) {
          return parameter.GetType().id() == LogicalTypeId::TABLE;
        });
    });
  if (takes_table) {
    SDB_ASSERT(functions.functions.size() == 1);
    return CallShape::TableParameter;
  }
  return absl::c_any_of(
           functions.functions,
           [](const auto& function) { return !!function->in_out_function; })
           ? CallShape::InOut
           : CallShape::Table;
}

bool SupportsCache(const LogicalOperator& plan) {
  StackDepth::Check();
  if (plan.type == LogicalOperatorType::LOGICAL_GET) {
    const auto& get = downCast<LogicalGet>(plan);
    if (get.bind_data && !get.bind_data->SupportStatementCache()) {
      return false;
    }
  }
  return absl::c_all_of(
    plan.children, [](const auto& child) { return SupportsCache(*child); });
}

bool IsSame(const Value& a, const Value& b) {
  return a.type() == b.type() && a.HasSameData(b);
}

bool IsSameCall(const LogicalGet& get, TableFunctionBindInput& input,
                const sdb::ConnectionContext::AccessScope& access) {
  if (get.function.GetDefinition() != input.table_function.GetDefinition() ||
      get.file_scan->role != access.role ||
      get.file_scan->secrets != access.secrets) {
    return false;
  }
  BindTypeNames(input);
  return absl::c_equal(get.parameters, input.inputs, IsSame) &&
         absl::c_equal(get.named_parameters, input.named_parameters,
                       [](const auto& a, const auto& b) {
                         return a.first == b.first &&
                                IsSame(a.second, b.second);
                       });
}

std::unique_ptr<FunctionData> BindScan(
  TableFunctionBindInput& input,
  const sdb::ConnectionContext::AccessScope& access,
  std::vector<LogicalType>& types, std::vector<Identifier>& names,
  std::unique_ptr<FileScan>& file_scan) {
  auto& binder = *input.binder;
  auto& function = input.table_function;
  if (binder.GetBindingMode() != BindingMode::PREPARE) {
    return function.bind(binder.context, input, types, names);
  }
  auto& properties = binder.GetStatementProperties();
  auto& scans = binder.Reads().scans;
  const auto known = absl::c_find_if(scans, [&](const auto& scan) {
    return IsSameCall(downCast<LogicalGet>(*scan), input, access);
  });
  if (known != scans.end()) {
    const auto scan = std::move(*known);
    scans.erase(known);
    auto& get = downCast<LogicalGet>(*scan);
    function = std::move(get.function);
    file_scan = std::move(get.file_scan);
    names = file_scan->names;
    types.assign(get.returned_types.begin(),
                 get.returned_types.begin() + names.size());
    properties.AddFiles(file_scan->files);
    if (auto* reads = binder.context.ReadsOfPlan()) {
      reads->elsewhere = true;
    }
    return std::move(get.bind_data);
  }
  StatementProperties files;
  const sdb::ConnectionContext::AccessScope own{
    .role = access.role,
    .secrets = access.secrets,
    .properties = &files,
  };
  auto bind_data = [&] {
    const sdb::ConnectionContext::AccessScopeGuard guard{binder.context, own};
    return function.bind(binder.context, input, types, names);
  }();
  properties.AddFiles(files);
  if (bind_data && !bind_data->SupportStatementCache()) {
    files.storage_locations = std::move(own.storage_locations);
    file_scan = std::make_unique<FileScan>(access.role, access.secrets, names,
                                           std::move(files));
  }
  return bind_data;
}

bool ReturnsValues(const BaseTableFunction& function) {
  return function.return_type ==
         TableFunctionReturnType::SET_RETURNING_FUNCTION;
}

Identifier NameByAlias(const BoundTableFunction& function,
                       const TableFunctionRef& ref, ColumnNames& names) {
  if (!ReturnsValues(function) || ref.alias.empty() ||
      !ref.column_name_alias.empty() || names.bound.size() != 1 ||
      names.bound.front() != function.GetName()) {
    return {};
  }
  return names.RenameFirst(ref.alias);
}

size_t CountShown(const ColumnNames& names) {
  return absl::c_count_if(names.bound, [](const Identifier& name) {
    return !name.StartsWith(kHiddenColumn);
  });
}

std::vector<Identifier> NamesInPlan(const ColumnNames& names,
                                    std::span<const GivenColumn> given) {
  const auto& shown = names.Shown();
  if (given.empty()) {
    return shown;
  }
  std::vector<Identifier> in_plan(shown.size());
  for (size_t i = 0; i != given.size(); ++i) {
    in_plan[given[i].place] = shown[i];
  }
  return in_plan;
}

bool RowIsValue(const BaseTableFunction& function, const TableFunctionRef& ref,
                const BoundStatement& rows) {
  return rows.types.size() == 1 &&
         ref.with_ordinality == OrdinalityType::WITHOUT_ORDINALITY &&
         (ref.in_select_list || ReturnsValues(function));
}

}  // namespace

void Binder::FindTablesInTexts(const Value& names, SubqueryRef& tables) {
  using enum sdb::catalog::AclMode;
  auto texts = KnownTexts();
  const auto find = [&](const Value& name, QueryNode& rows) {
    const auto& text = StringValue::Get(name);
    const auto known =
      std::ranges::find_last(texts, text, &NamedText::text).begin();
    const auto* constant = known == texts.end() ? nullptr : &*known;
    texts = {texts.begin(), known};
    auto& from = *downCast<SelectNode>(rows).from_table;
    if (from.type != TableReferenceType::BASE_TABLE) {
      return;
    }
    auto& table = downCast<BaseTableRef>(from);
    const auto call = constant ? constant->call : 0;
    if (call == NamedText::kFarCall) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_STATEMENT_TOO_COMPLEX),
        ERR_MSG("query_table() cannot find \"", text,
                "\": the statement uses too many functions and views"));
    }
    const auto site =
      call == 0 ? GetCallSite() : global_binder_state->calls[call - 1];
    RelationInText found;
    found.cte = site.binder->GetCTEBinding(table.GetQualifiedName());
    if (found.cte && call == 0) {
      return;
    }
    if (!found.cte) {
      const auto inside = Inside(*site.scope);
      found.relation = GetNamedRelation(text, NoRights, constant);
    }
    auto& in_texts = global_binder_state->relations_in_texts;
    in_texts.push_back(std::move(found));
    table.in_text = static_cast<uint32_t>(in_texts.size());
  };
  auto& query = *tables.subquery->node;
  if (names.type().id() == LogicalTypeId::VARCHAR) {
    find(names, query);
    return;
  }
  const auto& each = ListValue::GetChildren(names);
  if (each.size() == 1) {
    find(each.front(), query);
    return;
  }
  auto& children = downCast<SetOperationNode>(query).children;
  for (auto i = each.size(); i-- > 0;) {
    find(each[i], *children[i]);
  }
}

Identifier OrdinalityName(std::span<const Identifier> names,
                          std::span<const Identifier> aliases) {
  constexpr std::string_view kOrdinality = "ordinality";
  Identifier name{kOrdinality};
  for (idx_t suffix = 0; absl::c_linear_search(names, name) ||
                         absl::c_linear_search(aliases, name);
       ++suffix) {
    name = Identifier{absl::StrCat(kOrdinality, suffix)};
  }
  return name;
}

ShownColumns Binder::ColumnsOfCall(
  const TableFunctionRef& ref, uint32_t node, std::vector<Identifier>& names,
  std::span<const LogicalType> types, std::span<const Oid> oids,
  const virtual_column_map_t& virtual_columns) {
  for (idx_t i = 0; i < names.size(); ++i) {
    if (names[i].empty()) {
      names[i] = Identifier{absl::StrCat("C", i)};
    }
  }
  auto recorder = GetRecorder();
  const bool is_recorded = recorder && node != 0;
  const bool is_listed = !ref.seen.name.empty();
  if (!is_recorded && !is_listed) {
    return {
      .names = {.bound = std::move(names)},
      .types = {types.begin(), types.end()},
    };
  }
  std::vector<sdb::connector::RelationColumn> columns;
  columns.reserve(names.size());
  for (idx_t i = 0; i < names.size(); ++i) {
    columns.push_back({
      .name = names[i],
      .type = &types[i],
      .oid = i < oids.size() ? oids[i] : 0,
    });
  }
  if (is_recorded) {
    SeenRelation seen{
      .name = downCast<FunctionExpression>(*ref.function)
                .FunctionName()
                .GetIdentifierName(),
    };
    ListColumns(seen, columns);
    recorder->Found(node, {}, std::move(seen));
  }
  return is_listed
           ? ListedColumns(ref.seen, std::move(columns), virtual_columns, false)
           : ColumnsOfNow(std::move(columns));
}

BoundStatement Binder::BindCall(BoundTableFunction function,
                                const TableFunctionRef& ref,
                                std::vector<Value> parameters,
                                named_argument_map_t named_parameters,
                                std::vector<LogicalType> input_types,
                                std::vector<Identifier> input_names,
                                std::unique_ptr<LogicalOperator>& input_plan) {
  const auto index = GenerateTableIndex();
  const auto& alias =
    ref.alias.empty()
      ? downCast<FunctionExpression>(*ref.function).FunctionName()
      : ref.alias;
  const std::span<const Identifier> aliases{ref.column_name_alias};
  const bool with_ordinality =
    ref.with_ordinality == OrdinalityType::WITH_ORDINALITY;
  function.GetSignature().FillNamedDefaults(context, named_parameters);
  function.SetCallArguments(parameters, named_parameters);

  const sdb::ConnectionContext::AccessScope access_scope{
    .role = &ActsAs(),
    .secrets = scope->secrets,
    .properties = &GetStatementProperties(),
  };
  const sdb::ConnectionContext::AccessScopeGuard access_guard{context,
                                                              access_scope};
  TableFunctionBindInput input{parameters,
                               named_parameters,
                               input_types,
                               input_names,
                               function.function_info.get(),
                               this,
                               function,
                               ref,
                               &input_plan};
  input.table_index = index;

  BoundStatement result;
  std::vector<Identifier> own_names;
  const auto node = ReturnsValues(function) ? 0 : ref.node;
  const auto add_binding = [&](std::unique_ptr<Binding> binding,
                               std::vector<GivenColumn> given,
                               const Identifier& original, bool is_value) {
    result.names = binding->GetColumnDisplayNames();
    binding->given = std::move(given);
    binding->node = node;
    binding->row_is_value = is_value;
    auto& added = bind_context.AddBinding(std::move(binding));
    if (!original.empty()) {
      added.AddColumnAlias(original, 0);
    }
    NotePositions(added, std::min(aliases.size(), result.names.size()));
  };
  if (function.bind_operator) {
    if (auto plan = function.bind_operator(context, input, index, own_names)) {
      if (!SupportsCache(*plan)) {
        SetAlwaysRequireRebind();
      }
      plan->ResolveOperatorTypes();
      SDB_ASSERT(plan->types.size() == own_names.size());
      SDB_ASSERT(absl::c_all_of(plan->GetColumnBindings(),
                                [&](const ColumnBinding& binding) {
                                  return binding.table_index == index;
                                }));
      result.types = plan->types;
      auto shown = ColumnsOfCall(ref, node, own_names, result.types);
      const auto original = NameByAlias(function, ref, shown.names);
      auto names = AliasColumnNames(alias, std::move(shown.names), aliases);
      add_binding(std::make_unique<Binding>(BindingType::BASE, alias,
                                            std::move(shown.types),
                                            std::move(names), index),
                  std::move(shown.given), original,
                  RowIsValue(function, ref, result));
      result.plan = std::move(plan);
      return result;
    }
  }
  if (function.bind_replace) {
    if (auto relation = function.bind_replace(context, input)) {
      if (!ref.alias.empty()) {
        relation->alias = ref.alias;
      }
      if (!ref.column_name_alias.empty()) {
        relation->column_name_alias = ref.column_name_alias;
      }
      if (auto recorder = GetRecorder();
          recorder && ref.node != 0 && !function.bind) {
        recorder->Number(*downCast<SubqueryRef>(*relation).subquery->node);
        auto stored = relation->Copy();
        if (ref.sample) {
          stored->sample = ref.sample->Copy();
        }
        recorder->Replace(ref.node, std::move(stored));
      }
      if (function.GetName() == "query_table") {
        FindTablesInTexts(parameters.front(), downCast<SubqueryRef>(*relation));
      }
      return Bind(*relation);
    }
  }
  if (!function.bind) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("function ", function.GetName(), "() is for internal use only"),
      CURSOR_POS(ref.query_location.CursorPosition()));
  }
  if (const auto* created = global_binder_state->created;
      GetRecorder() && ref.node != 0 &&
      !(created && sdb::catalog::IsSession(created->header.oid))) {
    for (const std::string_view option :
         {"store_rejects", "rejects_table", "rejects_scan"}) {
      const auto given = named_parameters.find(option);
      if (given == named_parameters.end() || given->second.IsNull() ||
          (given->second.type().id() == LogicalTypeId::BOOLEAN &&
           !given->second.GetValue<bool>())) {
        continue;
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(option, " is not allowed in a stored definition"),
                      ERR_DETAIL("It creates tables in pg_temp."),
                      CURSOR_POS(ref.query_location.CursorPosition()));
    }
  }
  std::unique_ptr<FileScan> file_scan;
  auto bind_data =
    BindScan(input, access_scope, result.types, own_names, file_scan);
  SDB_ASSERT(!result.types.empty());
  SDB_ASSERT(result.types.size() == own_names.size());
  if (bind_data && !bind_data->SupportStatementCache()) {
    SetAlwaysRequireRebind();
  }

  auto virtual_columns =
    function.get_virtual_columns
      ? function.get_virtual_columns(context, bind_data.get())
      : virtual_column_map_t{};
  auto row_id_columns =
    function.get_row_id_columns
      ? function.get_row_id_columns(context, bind_data.get())
      : std::vector<column_t>{};
  GetStatementProperties().parallel_unsafe |=
    absl::c_any_of(result.types, [&](const LogicalType& type) {
      return BoundCastExpression::IsParallelUnsafe(context, this, type);
    });
  const bool is_value = RowIsValue(function, ref, result);
  auto shown =
    ColumnsOfCall(ref, node, own_names, result.types, {}, virtual_columns);
  const auto original = NameByAlias(function, ref, shown.names);
  const auto count = CountShown(shown.names);
  const bool counts_itself = with_ordinality && !correlated_columns.empty();
  const bool projects_ordinality =
    with_ordinality && !counts_itself && virtual_columns.empty();
  Identifier ordinality;
  optional_idx ordinality_column;
  auto own_types = result.types;
  if (with_ordinality) {
    ordinality = OrdinalityName(shown.names.bound, aliases);
    if (counts_itself || projects_ordinality) {
      ordinality_column = result.types.size();
      result.types.push_back(LogicalType::BIGINT);
      shown.Append(ordinality, LogicalType::BIGINT);
    }
  }
  auto names =
    AliasColumnNames(alias, std::move(shown.names), aliases,
                     with_ordinality && !ordinality_column.IsValid());

  const bool is_in_out = !!function.in_out_function;
  auto names_in_plan = NamesInPlan(names, shown.given);
  if (projects_ordinality) {
    names_in_plan.resize(own_types.size());
  }
  const auto own_index = projects_ordinality ? GenerateTableIndex() : index;
  auto get = std::make_unique<LogicalGet>(
    own_index, std::move(function), std::move(bind_data),
    counts_itself ? result.types : own_types, std::move(names_in_plan),
    virtual_columns);
  get->file_scan = std::move(file_scan);
  get->bind_info = ref.bind_info;
  get->scope = GetRunScope();
  get->parameters = std::move(parameters);
  get->named_parameters = std::move(named_parameters);
  get->source_ordinality = ref.with_ordinality;
  get->input_table_types = std::move(input_types);
  get->input_table_names = std::move(input_names);
  get->ordinality_idx = counts_itself ? ordinality_column : optional_idx{};
  if (is_in_out || projects_ordinality) {
    for (idx_t i = 0; i < get->returned_types.size(); ++i) {
      get->AddColumnId(i);
    }
  }
  std::unique_ptr<Binding> binding;
  if (projects_ordinality) {
    binding = std::make_unique<Binding>(BindingType::BASE, alias,
                                        std::move(shown.types),
                                        std::move(names), index);
  } else {
    binding = std::make_unique<TableBinding>(
      alias, std::move(shown.types), std::move(names), index,
      get->GetMutableColumnIds(), std::nullopt,
      std::vector<sdb::connector::RelationColumn>{}, std::move(virtual_columns),
      std::move(row_id_columns));
  }
  add_binding(std::move(binding), std::move(shown.given), original, is_value);
  if (!with_ordinality || counts_itself) {
    result.plan = std::move(get);
    return result;
  }

  const auto window_index = GenerateTableIndex();
  auto window = std::make_unique<LogicalWindow>(window_index);
  auto row_number =
    GetBuiltinWindowFunction(context, RowNumberFun::Name, {})->Bind(context);
  row_number->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
  row_number->WindowEndMutable() = WindowBoundary::CURRENT_ROW_ROWS;
  const auto& name = count < aliases.size() ? aliases[count] : ordinality;
  row_number->SetAlias(name);
  window->expressions.push_back(std::move(row_number));
  window->types.push_back(LogicalType::BIGINT);
  window->children.push_back(std::move(get));
  if (projects_ordinality) {
    std::vector<std::unique_ptr<Expression>> columns;
    columns.reserve(result.types.size());
    for (idx_t i = 0; i < own_types.size(); ++i) {
      columns.push_back(std::make_unique<BoundColumnRefExpression>(
        own_types[i], ColumnBinding{own_index, ProjectionIndex{i}}));
    }
    columns.push_back(std::make_unique<BoundColumnRefExpression>(
      LogicalType::BIGINT, ColumnBinding{window_index, ProjectionIndex{0}}));
    auto projection =
      std::make_unique<LogicalProjection>(index, std::move(columns));
    projection->children.push_back(std::move(window));
    result.plan = std::move(projection);
    return result;
  }
  bind_context.AddGenericBinding(window_index, alias, {name},
                                 {LogicalType::BIGINT});
  result.names.push_back(name);
  result.types.push_back(LogicalType::BIGINT);
  result.plan = std::move(window);
  return result;
}

CallArguments Binder::BindArguments(const Object& function,
                                    std::vector<FunctionArgument>& arguments) {
  const auto bind_input = [&](QueryNode& node) {
    const auto child = CreateBinder(context, this);
    auto input = child->BindNode(node);
    MoveCorrelatedExpressions(*child);
    return input;
  };
  CallArguments result;
  auto parameters = global_binder_state->parameters;
  const bool waits_for_values = WaitsForValues(parameters, arguments);
  const bool reads_no_columns = ReadsNoColumns(arguments);
  const auto shape = ShapeOf(function.As<TableFunctionDefinition>().functions,
                             reads_no_columns && !waits_for_values);
  if (shape == CallShape::InOut) {
    SelectNode input;
    input.from_table = std::make_unique<EmptyTableRef>();
    input.select_list.reserve(arguments.size());
    absl::InlinedVector<size_t, 4> texts;
    for (auto& argument : arguments) {
      auto& expression = argument.GetExpressionMutable();
      if (IsText(*expression)) {
        texts.push_back(input.select_list.size());
      }
      input.select_list.push_back(std::move(expression));
    }
    result.input = bind_input(input);
    result.input_types = result.input.types;
    if (waits_for_values) {
      if (absl::c_linear_search(result.input_types, LogicalType::UNKNOWN)) {
        throw ParameterNotResolvedException{};
      }
      parameters->rebind |= reads_no_columns;
    }
    if (result.input_types.size() == arguments.size()) {
      for (const auto text : texts) {
        result.input_types[text] = LogicalTypeId::STRING_LITERAL;
      }
    }
    result.in_out = true;
    return result;
  }
  for (auto& argument : arguments) {
    auto& expression = argument.GetExpressionMutable();
    const auto location = expression->GetQueryLocation().CursorPosition();
    auto name = argument.GetName();
    if (expression->GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
      auto& comparison = downCast<ComparisonExpression>(*expression);
      const auto& left = comparison.Left();
      if (left.GetExpressionType() == ExpressionType::COLUMN_REF &&
          !downCast<ColumnRefExpression>(left).IsQualified()) {
        name = downCast<ColumnRefExpression>(left).GetColumnName();
        expression = std::move(comparison.RightMutable());
      }
    }
    if (shape == CallShape::TableParameter &&
        expression->GetExpressionType() == ExpressionType::SUBQUERY) {
      if (result.input.plan) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Table function can have at most one subquery parameter"),
          CURSOR_POS(location));
      }
      result.input =
        bind_input(*downCast<SubqueryExpression>(*expression).Subquery()->node);
      result.positional.push_back(
        std::make_unique<BoundConstantExpression>(Value{LogicalType::TABLE}));
      continue;
    }
    TableFunctionBinder binder{*this, context, function.header.name};
    auto bound = binder.Bind(expression);
    if (bound->HasParameter()) {
      throw ParameterNotResolvedException{};
    }
    if (!bound->IsScalar()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Table function \"", function.header.name,
                "\" does not support lateral join column parameters - cannot "
                "use column \"",
                bound->GetName(),
                "\" in this context.\nThe function only supports literals as "
                "parameters."),
        CURSOR_POS(location));
    }
    if (!name.empty()) {
      result.named.emplace_back(std::move(name), std::move(bound));
      continue;
    }
    if (!result.named.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Unnamed parameters cannot come after named parameters"),
        CURSOR_POS(location));
    }
    result.positional.push_back(std::move(bound));
  }
  return result;
}

BoundStatement Binder::BindTableFunction(TableFunctionRef& ref,
                                         const Object& function) {
  auto& call = downCast<FunctionExpression>(*ref.function);
  Execute(function);
  if (auto recorder = GetRecorder()) {
    recorder->Found(call.node, function);
  }
  auto arguments = BindArguments(function, call.GetArgumentsMutable());
  auto& input = arguments.input;

  const Identifier name{function.header.name};
  const auto& functions = function.As<TableFunctionDefinition>().functions;
  FunctionBinder binder{*this};
  std::vector<Value> parameters;
  named_argument_map_t named_parameters;
  ErrorData error;
  const auto chosen =
    arguments.in_out
      ? binder.BindFunction(name, functions, arguments.input_types, error)
      : binder.BindFunction(name, functions, arguments.positional,
                            arguments.named, parameters, named_parameters,
                            error);
  if (!chosen.IsValid()) {
    error.AddQueryLocation(ref);
    error.Throw();
  }
  const auto& overload = functions.GetFunctionByOffset(chosen.GetIndex());

  std::vector<LogicalType> input_types;
  std::vector<Identifier> input_names;
  if (input.plan) {
    input_types = input.types;
    input_names = input.names;
  } else if (overload->in_out_function) {
    input_types.reserve(parameters.size());
    for (const auto& parameter : parameters) {
      input_types.push_back(parameter.type());
    }
    input_names.resize(parameters.size());
  }
  if (parameters.empty() && input.plan) {
    const auto& signature = overload->GetSignature();
    const auto rest = signature.GetArgs();
    const auto count = signature.GetPositionalParameterCount();
    for (idx_t i = 0; i < input_types.size() && (i < count || rest); ++i) {
      const auto& type =
        i < count ? signature.GetParameter(i).GetType() : rest->GetType();
      if (type != LogicalType::ANY && type != LogicalType::POINTER &&
          type.id() != LogicalTypeId::LIST) {
        input_types[i] = type;
      }
    }
  }

  auto result = WithLocation(ref.query_location, [&] {
    return BindCall(BoundTableFunction{overload}, ref, std::move(parameters),
                    std::move(named_parameters), std::move(input_types),
                    std::move(input_names), input.plan);
  });
  if (input.plan) {
    std::reference_wrapper<LogicalOperator> node = *result.plan;
    while (!node.get().children.empty()) {
      SDB_ASSERT(node.get().children.size() == 1);
      node = *node.get().children.front();
    }
    SDB_ASSERT(node.get().type == LogicalOperatorType::LOGICAL_GET);
    node.get().children.push_back(std::move(input.plan));
  }
  return result;
}

BoundStatement Binder::BindScalarInFrom(TableFunctionRef& ref,
                                        const Object& function) {
  auto& call = downCast<FunctionExpression>(*ref.function);
  const auto& alias = ref.alias.empty() ? call.FunctionName() : ref.alias;
  const auto* scalar = function.If<sdb::catalog::ScalarFunctionDefinition>();
  const bool is_record =
    scalar &&
    absl::c_any_of(scalar->functions.functions, [](const auto& overload) {
      return overload->GetSignature().IsRecordResult();
    });
  if (!ref.alias.empty() && ref.column_name_alias.empty()) {
    call.SetAlias(ref.alias);
  }
  auto value = std::move(ref.function);
  if (is_record) {
    auto fields = std::make_unique<StarExpression>();
    fields->ExpressionMutable() = std::move(value);
    value = std::move(fields);
  }
  auto select = std::make_unique<SelectNode>();
  select->select_list.push_back(std::move(value));
  select->from_table = std::make_unique<EmptyTableRef>();
  SubqueryRef row{std::make_unique<SelectStatement>(std::move(select)), alias};
  row.column_name_alias = ref.column_name_alias;
  row.query_location = ref.query_location;
  auto result = Bind(row);
  bind_context.GetBindingsList().back()->row_is_value = !is_record;
  return result;
}

BoundStatement Binder::Bind(TableFunctionRef& ref) {
  const auto texts = TextsOfCall();
  auto& call = downCast<FunctionExpression>(*ref.function);
  const auto found = FindFunctions(call);
  if (!found) {
    GetLookup().GetFunctions(
      {.name = call.GetQualifiedName(), .location = call.GetQueryLocation()},
      WrittenArguments{call.GetArguments()});
  }
  SpellCall(call, found);
  const auto* builtin =
    found.table_function ? found.table_function : found.function;
  ExpressionBinder binder{*this, context};
  const auto routines = binder.RoutinesToCall(call, found, builtin, 0);
  if (!routines.empty()) {
    return BindRoutine(ref, routines);
  }
  return found.table_function ? BindTableFunction(ref, *builtin)
                              : BindScalarInFrom(ref, *builtin);
}

}  // namespace duckdb
