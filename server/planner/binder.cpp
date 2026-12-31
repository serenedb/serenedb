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

#include "server/planner/binder.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <magic_enum/magic_enum.hpp>
#include <ranges>
#include <string>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/statement/alter.hpp"
#include "server/parser/statement/attach.hpp"
#include "server/parser/statement/call.hpp"
#include "server/parser/statement/checkpoint.hpp"
#include "server/parser/statement/copy.hpp"
#include "server/parser/statement/copy_database.hpp"
#include "server/parser/statement/create.hpp"
#include "server/parser/statement/deallocate.hpp"
#include "server/parser/statement/delete.hpp"
#include "server/parser/statement/discard.hpp"
#include "server/parser/statement/drop.hpp"
#include "server/parser/statement/execute.hpp"
#include "server/parser/statement/execute_job.hpp"
#include "server/parser/statement/explain.hpp"
#include "server/parser/statement/export.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/statement/lock.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/parser/statement/merge_into.hpp"
#include "server/parser/statement/pragma.hpp"
#include "server/parser/statement/prepare.hpp"
#include "server/parser/statement/reindex.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/set.hpp"
#include "server/parser/statement/set_constraints.hpp"
#include "server/parser/statement/truncate.hpp"
#include "server/parser/statement/update.hpp"
#include "server/parser/statement/use.hpp"
#include "server/parser/statement/vacuum.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/bound_ref_wrapper.hpp"
#include "server/parser/tableref/column_data.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/parser/tableref/expression_list.hpp"
#include "server/parser/tableref/file_ref.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/match_recognize.hpp"
#include "server/parser/tableref/pivot.hpp"
#include "server/parser/tableref/show.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/bound_parameter_map.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/sample.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/sort_order.hpp"
#include "server/planner/table_binding.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;

constexpr std::string_view kBuiltinSchema = "pg_catalog";

[[noreturn]] void ThrowGone(const QualifiedName& name, NameSet set,
                            QueryLocation location) {
  THROW_SQL_ERROR(
    ERR_CODE(set == NameSet::Functions ? ERRCODE_UNDEFINED_FUNCTION
                                       : ERRCODE_UNDEFINED_OBJECT),
    ERR_MSG(set == NameSet::Functions ? "function " : "", name.ToString(),
            " does not exist"),
    CURSOR_POS(location));
}

sdb::catalog::Oid BuiltinSchemaOf(const sdb::catalog::CatalogVersion& builtins,
                                  const QualifiedName& name) {
  const auto written =
    builtins.Find(sdb::catalog::NameView{0, NameSet::Schemas, name.schema});
  return written != 0 ? written
                      : builtins.Find(sdb::catalog::NameView{
                          0, NameSet::Schemas, kBuiltinSchema});
}

const NamedText* UnlessCast(const NamedText* text) noexcept {
  return text && !text->cast ? text : nullptr;
}

}  // namespace

std::shared_ptr<Binder> Binder::CreateBinder(ClientContext& context,
                                             optional_ptr<Binder> parent,
                                             BinderType binder_type) {
  return std::shared_ptr<Binder>{new Binder{
    context, parent ? parent->shared_from_this() : nullptr, binder_type}};
}

std::shared_ptr<Binder> Binder::CreateBinder(
  ClientContext& context, const sdb::catalog::CatalogView& view) {
  auto binder = CreateBinder(context);
  const auto& session = binder->GetLookup();
  binder->Enter(binder->global_binder_state->AddScope(
    {context, view, session.Scope(), session.ActsAs()}));
  return binder;
}

Binder::Binder(ClientContext& context, std::shared_ptr<Binder> parent_binder,
               BinderType binder_type)
  : context(context),
    bind_context(*this),
    parent(std::move(parent_binder)),
    global_binder_state(parent ? parent->global_binder_state
                               : std::make_shared<GlobalBinderState>()),
    binder_type(binder_type) {
  if (!parent) {
    scope =
      &global_binder_state->AddScope(sdb::catalog::SessionLookup(context));
    return;
  }
  scope = parent->scope;
  at_clause = parent->at_clause;
  inside_subquery = parent->inside_subquery;
  if (binder_type != BinderType::VIEW_BINDER) {
    macro_binding = parent->macro_binding;
    active_binders = parent->active_binders;
    outside_body = parent->outside_body;
    from_level = parent->from_level;
  }
}

BoundStatement Binder::Bind(SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::SELECT_STATEMENT:
      return Bind(downCast<SelectStatement>(statement));
    case StatementType::COPY_STATEMENT:
      return Bind(downCast<CopyStatement>(statement), CopyToType::COPY_TO_FILE);
    case StatementType::INSERT_STATEMENT:
      return Bind(downCast<InsertStatement>(statement));
    case StatementType::DELETE_STATEMENT:
      return Bind(downCast<DeleteStatement>(statement));
    case StatementType::UPDATE_STATEMENT:
      return Bind(downCast<UpdateStatement>(statement));
    case StatementType::MERGE_INTO_STATEMENT:
      return Bind(downCast<MergeIntoStatement>(statement));
    case StatementType::CREATE_STATEMENT:
      return Bind(downCast<CreateStatement>(statement));
    case StatementType::DROP_STATEMENT:
      return Bind(downCast<DropStatement>(statement));
    case StatementType::ALTER_STATEMENT:
      return Bind(downCast<AlterStatement>(statement));
    case StatementType::TRUNCATE_STATEMENT:
      return Bind(downCast<TruncateStatement>(statement));
    case StatementType::USE_STATEMENT:
      return Bind(downCast<UseStatement>(statement));
    case StatementType::PRAGMA_STATEMENT:
      return Bind(downCast<PragmaStatement>(statement));
    case StatementType::EXPLAIN_STATEMENT:
      return Bind(downCast<ExplainStatement>(statement));
    case StatementType::VACUUM_STATEMENT:
      return Bind(downCast<VacuumStatement>(statement));
    case StatementType::REINDEX_STATEMENT:
      return Bind(downCast<ReindexStatement>(statement));
    case StatementType::LOCK_STATEMENT:
      return Bind(downCast<LockStatement>(statement));
    case StatementType::SET_CONSTRAINTS_STATEMENT:
      return Bind(downCast<SetConstraintsStatement>(statement));
    case StatementType::DECLARE_CURSOR_STATEMENT:
    case StatementType::FETCH_STATEMENT:
    case StatementType::CLOSE_CURSOR_STATEMENT:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("cursors need a connection to the server"));
    case StatementType::DISCARD_STATEMENT:
      return Bind(downCast<DiscardStatement>(statement));
    case StatementType::DEALLOCATE_STATEMENT:
      return Bind(downCast<DeallocateStatement>(statement));
    case StatementType::CHECKPOINT_STATEMENT:
      return Bind(downCast<CheckpointStatement>(statement));
    case StatementType::EXECUTE_JOB_STATEMENT:
      return Bind(downCast<ExecuteJobStatement>(statement));
    case StatementType::CALL_STATEMENT:
      return Bind(downCast<CallStatement>(statement));
    case StatementType::EXPORT_STATEMENT:
      return Bind(downCast<ExportStatement>(statement));
    case StatementType::IMPORT_STATEMENT:
      return Bind(downCast<ImportStatement>(statement));
    case StatementType::SET_STATEMENT:
      return Bind(downCast<SetStatement>(statement));
    case StatementType::PREPARE_STATEMENT:
      return Bind(downCast<PrepareStatement>(statement));
    case StatementType::EXECUTE_STATEMENT:
      return Bind(downCast<ExecuteStatement>(statement));
    case StatementType::LOGICAL_PLAN_STATEMENT:
      return Bind(downCast<LogicalPlanStatement>(statement));
    case StatementType::ATTACH_STATEMENT:
      return Bind(downCast<AttachStatement>(statement));
    case StatementType::DETACH_STATEMENT:
      return Bind(downCast<DetachStatement>(statement));
    case StatementType::COPY_DATABASE_STATEMENT:
      return Bind(downCast<CopyDatabaseStatement>(statement));
    case StatementType::TRANSACTION_STATEMENT:
      return BindTransaction(*this);
    default:
      SDB_UNREACHABLE();
  }
}

BoundStatement Binder::Bind(TableRef& ref) {
  StackDepth::Check();
  auto result = [&] {
    switch (ref.type) {
      case TableReferenceType::BASE_TABLE:
        return Bind(downCast<BaseTableRef>(ref));
      case TableReferenceType::FILE:
        return Bind(downCast<FileRef>(ref));
      case TableReferenceType::JOIN:
        return Bind(downCast<JoinRef>(ref));
      case TableReferenceType::SUBQUERY:
        return Bind(downCast<SubqueryRef>(ref));
      case TableReferenceType::EMPTY_FROM:
        return Bind(downCast<EmptyTableRef>(ref));
      case TableReferenceType::TABLE_FUNCTION:
        return Bind(downCast<TableFunctionRef>(ref));
      case TableReferenceType::EXPRESSION_LIST:
        return Bind(downCast<ExpressionListRef>(ref));
      case TableReferenceType::COLUMN_DATA:
        return Bind(downCast<ColumnDataRef>(ref));
      case TableReferenceType::PIVOT:
        return Bind(downCast<PivotRef>(ref));
      case TableReferenceType::SHOW_REF:
        return Bind(downCast<ShowRef>(ref));
      case TableReferenceType::MATCH_RECOGNIZE:
        return Bind(downCast<MatchRecognizeRef>(ref));
      case TableReferenceType::BOUND_TABLE_REF:
        return Bind(downCast<BoundRefWrapper>(ref));
      default:
        SDB_UNREACHABLE();
    }
  }();
  if (ref.sample) {
    result.plan = std::make_unique<LogicalSample>(std::move(ref.sample),
                                                  std::move(result.plan));
  }
  bind_context.SetPlan(*result.plan);
  return result;
}

BoundStatement Binder::BindTarget(TableRef& ref, TableRefUse use,
                                  sdb::catalog::AclMode target) {
  return ref.type == TableReferenceType::BASE_TABLE
           ? Bind(downCast<BaseTableRef>(ref), use, target)
           : Bind(ref);
}

optional_ptr<CTEBinding> Binder::GetCTEBinding(const QualifiedName& name,
                                               bool any_case) {
  std::reference_wrapper<Binder> current = *this;
  optional_ptr<CTEBinding> circular;
  bool generated_only = false;
  while (true) {
    auto& binder = current.get();
    if (binder.caller) {
      current = *binder.caller;
      continue;
    }
    if (binder.cte_chain) {
      auto& chain = *binder.cte_chain;
      auto entry = chain.bindings.find(name.name);
      if (any_case) {
        const auto match = FindName(
          chain.bindings, name.name,
          [](const auto& known) -> std::string_view { return known.first; });
        entry = match ? chain.bindings.find(match.name) : chain.bindings.end();
      }
      if (entry != chain.bindings.end()) {
        for (const auto& [position, candidate] :
             std::views::reverse(entry->second)) {
          auto& binding = candidate.get();
          if (position > binder.cte_chain_position ||
              !(any_case ? EndsWithIgnoringCase(binding.GetBindingAlias(), name)
                         : binding.GetBindingAlias().EndsWith(name)) ||
              (generated_only && !binding.trigger_generated)) {
            continue;
          }
          if (binding.CanBeReferenced()) {
            return binding;
          }
          circular = binding;
        }
      }
      current = chain.root;
    } else if (auto binding = binder.bind_context.GetCTEBinding(name, any_case);
               binding && (!generated_only || binding->trigger_generated)) {
      if (binding->CanBeReferenced()) {
        return binding;
      }
      circular = binding;
    }
    const auto& last = current.get();
    if (!last.parent || last.binder_type != BinderType::REGULAR_BINDER ||
        (last.cte_barrier && !last.scope->trigger_body)) {
      return circular;
    }
    generated_only |= last.cte_barrier;
    current = *last.parent;
  }
}

void Binder::AddBoundView(const sdb::catalog::Object& view) {
  for (const auto* binder = this; binder; binder = binder->parent.get()) {
    if (binder->bound_view &&
        binder->bound_view->header.oid == view.header.oid) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
        ERR_MSG("infinite recursion detected in rules for relation \"",
                view.header.name, "\""));
    }
  }
  bound_view = &view;
}

optional_ptr<LogicalGet> Binder::GetPassthroughTableFunctionGet(
  LogicalOperator& op) {
  auto* current = &op;
  while (current->type == LogicalOperatorType::LOGICAL_PROJECTION &&
         current->children.size() == 1) {
    current = current->children[0].get();
  }
  return current->type == LogicalOperatorType::LOGICAL_GET
           ? optional_ptr<LogicalGet>{downCast<LogicalGet>(*current)}
           : nullptr;
}

void Binder::BeginSubqueryBind(Binder& parent, ExpressionBinder& binder) {
  active_binders = parent.active_binders;
  active_binders.emplace_back(binder);
  outside_body = cte_barrier ? active_binders.size() : parent.outside_body;
}

bool Binder::KnowsFurtherOut(const Identifier& name) const {
  return (macro_binding && macro_binding->HasMatchingBinding(name)) ||
         absl::c_any_of(ScopesOfBody(), [&](const ExpressionBinder& scope) {
           return scope.GetBinder().bind_context.Knows(name);
         });
}

bool Binder::KnowsFurtherOut(const ColumnRefExpression& column) const {
  const auto& parts = column.ColumnNames();
  if (const auto index = column.MacroParameter(); index.IsValid()) {
    const auto& parameter =
      global_binder_state->macro_parameters[index.GetIndex()];
    if (parts[parameter.names - 1] == parameter.name) {
      return true;
    }
  }
  return (macro_binding && macro_binding->HasMatchingBinding(parts.front())) ||
         absl::c_any_of(ScopesOfBody(), [&](const ExpressionBinder& scope) {
           return scope.GetBinder().bind_context.Knows(column);
         });
}

bool Binder::KnowsTableFurtherOut(const QualifiedNameView& table) const {
  return absl::c_any_of(ScopesOfBody(), [&](const ExpressionBinder& scope) {
    return scope.GetBinder().bind_context.KnowsTable(table);
  });
}

std::vector<std::reference_wrapper<ExpressionBinder>> Binder::SaveScopesAfter(
  idx_t count) {
  std::vector<std::reference_wrapper<ExpressionBinder>> saved{
    active_binders.begin() + count, active_binders.end()};
  active_binders.erase(active_binders.begin() + count, active_binders.end());
  return saved;
}

SortOrder Binder::ResolveOrder(const OrderByNode& order) const {
  const auto type = duckdb::ResolveOrder(context, order.type);
  const SortOrder result{
    .type = type,
    .nulls = duckdb::ResolveNullOrder(context, type, order.null_order),
  };
  if (auto recorder = GetRecorder(); recorder && order.expression) {
    recorder->Order(order.expression->node, result);
  }
  return result;
}

void Binder::TakeOver(Binder& planned) {
  auto& state = *planned.global_binder_state;
  global_binder_state->bound_tables = state.bound_tables;
  global_binder_state->bound_views = std::move(state.bound_views);
  global_binder_state->reads = std::move(state.reads);
}

void Binder::TakeReads(Binder& planned,
                       std::unique_ptr<LogicalOperator> replaced) {
  auto& reads = global_binder_state->reads;
  reads = std::move(planned.global_binder_state->reads);
  reads.next = 0;
  reads.Keep(std::move(replaced));
}

bool Binder::TryAssumeResultType() const {
  auto parameters = GetParameters();
  if (!parameters || GetBindingMode() != BindingMode::PREPARE) {
    return false;
  }
  parameters->assumes_result_types = true;
  return true;
}

void Binder::MoveCorrelatedExpressions(Binder& other) {
  MergeCorrelatedColumns(other.correlated_columns);
  other.correlated_columns.clear();
}

void Binder::MergeCorrelatedColumns(CorrelatedColumns& other) {
  for (const auto& column : other) {
    AddCorrelatedColumn(column);
  }
}

void Binder::AddCorrelatedColumn(const CorrelatedColumnInfo& info) {
  if (!absl::c_linear_search(correlated_columns, info)) {
    correlated_columns.AddColumn(info);
  }
}

sdb::catalog::Relation Binder::InScope(sdb::catalog::Relation relation) const {
  if (scope->directory) {
    if (auto* local = std::get_if<sdb::catalog::LocalRelation>(&relation)) {
      local->directory = scope->directory;
    }
  }
  if (scope->server) {
    const auto* remote = std::get_if<sdb::catalog::RemoteRelation>(&relation);
    if (!remote || remote->server->header.oid != scope->server->header.oid) {
      RefuseInRemoteView(absl::StrCat("read relation \"",
                                      sdb::connector::NameOf(relation), "\""));
    }
  }
  return relation;
}

std::optional<sdb::catalog::Relation> Binder::FindRelation(
  const sdb::catalog::Asked& asked) const {
  auto relation = scope->lookup.FindRelation(asked);
  return relation ? std::optional{InScope(std::move(*relation))} : std::nullopt;
}

sdb::catalog::Relation Binder::GetRelation(const QualifiedName& name,
                                           const Reference& reference,
                                           const SeenRelation& seen,
                                           QueryLocation location,
                                           const BoundAtClause* at) const {
  return InScope(reference
                   ? scope->lookup.GetRelation(reference, seen, location, at)
                   : scope->lookup.GetRelation({
                       .name = name,
                       .location = location,
                       .at = at,
                       .any_case = true,
                     }));
}

FoundFunctions Binder::FindFunctions(
  const QualifiedName& name, const Reference& reference,
  const sdb::catalog::ArgumentNames& arguments, QueryLocation location,
  bool any_case) {
  FoundFunctions result;
  const auto add = [&](const auto& function) {
    const auto beside = [&](Kind kind) {
      return result.function && result.function->header.kind == kind &&
             result.function->header.parent == function->header.parent;
    };
    switch (function->header.kind) {
      case Kind::ScalarFunction:
        SDB_ASSERT(!beside(Kind::Aggregate));
        if (!result.function) {
          result.function = &*function;
        }
        break;
      case Kind::Aggregate:
        if (beside(Kind::ScalarFunction)) {
          result.aggregate_beside = &*function;
        } else if (!result.function) {
          result.function = &*function;
        }
        break;
      case Kind::WindowFunction:
        if (!result.function) {
          result.function = &*function;
        }
        break;
      case Kind::TableFunction:
        result.table_function = &*function;
        break;
      case Kind::Function:
        result.routines.push_back(&*function);
        if (!result.function && !result.table_function) {
          ++result.before_builtin;
        }
        break;
      default:
        break;
    }
  };
  if (reference.builtin != Kind::None) {
    const auto& builtins = sdb::catalog::Builtins::Get().Version();
    builtins.ForEachFunction(BuiltinSchemaOf(builtins, name), name.name,
                             [&](const auto& function) {
                               if (function->header.kind == reference.builtin) {
                                 add(function);
                               }
                             });
  } else if (reference.oid != 0) {
    const auto& function = View().Find(reference.oid);
    if (!function) {
      ThrowGone(name, NameSet::Functions, location);
    }
    if (auto* uses = sdb::ConnectionContext::Get(context).Uses()) {
      uses->NoteObject(*function);
    }
    add(function);
  } else {
    absl::c_for_each(
      scope->lookup.FindFunctions(
        {.name = name, .location = location, .any_case = any_case}, arguments),
      add);
  }
  if (result.aggregate_beside) {
    const bool takes = sdb::catalog::Takes(*result.function, arguments);
    if (!sdb::catalog::Takes(*result.aggregate_beside, arguments)) {
      result.aggregate_beside = nullptr;
    } else if (!takes) {
      result.function = std::exchange(result.aggregate_beside, nullptr);
    }
  }
  return result;
}

FoundFunctions Binder::FindFunctions(const FunctionExpression& call,
                                     bool any_case) {
  return FindFunctions(call.GetQualifiedName(), call.reference,
                       WrittenArguments{call.GetArguments()},
                       call.GetQueryLocation(), any_case);
}

const Object& Binder::GetObject(NameSet set, const QualifiedName& name,
                                const Reference& reference,
                                QueryLocation location, bool any_case) {
  if (!reference) {
    return scope->lookup.Get(
      set, {.name = name, .location = location, .any_case = any_case});
  }
  if (reference.builtin != Kind::None) {
    const auto& builtins = sdb::catalog::Builtins::Get();
    const auto* object =
      builtins.Find(set, name.name, BuiltinSchemaOf(builtins.Version(), name));
    if (!object) {
      ThrowGone(name, set, location);
    }
    return *object;
  }
  const auto& object = View().Holding(reference.oid);
  if (!object) {
    ThrowGone(name, set, location);
  }
  if (!reference.remote.empty()) {
    CheckRight(CheckAs(), *object, sdb::catalog::AclMode::Usage).Require();
    const auto* remote =
      sdb::catalog::FindRemoteObject(context, *object, reference.remote, set);
    if (!remote) {
      ThrowGone(name, set, location);
    }
    return *remote;
  }
  if (auto* uses = sdb::ConnectionContext::Get(context).Uses()) {
    uses->NoteObject(*object);
  }
  return *object;
}

sdb::catalog::NamedType Binder::GetType(const QualifiedName& name,
                                        const Reference& reference,
                                        QueryLocation location, bool any_case) {
  if (!reference) {
    return scope->lookup.GetType(
      {.name = name, .location = location, .any_case = any_case});
  }
  if (reference.builtin != Kind::None && name.name.StartsWith("_")) {
    auto element = name;
    element.name = name.name.GetIdentifierName().substr(1);
    return {
      .object = &GetObject(NameSet::Types, element, reference, location),
      .array = true,
    };
  }
  const auto& object = GetObject(NameSet::Types, name, reference, location);
  return {
    .object = &object,
    .array = reference.remote.empty() && reference.oid != 0 &&
             reference.oid == sdb::catalog::OwnTypesOf(object).array,
  };
}

const Object* Binder::ViewAt(TableIndex index) const {
  const auto& views = global_binder_state->bound_views;
  return irs::FindIn(views, index);
}

void Binder::NoteText(const ConstantExpression& constant) {
  auto& texts = global_binder_state->named_texts;
  const auto& literal = constant.GetLiteral();
  const auto reference = constant.Reference();
  if (literal.kind == LiteralKind::STRING &&
      (reference || constant.scope != 0 || GetRecorder() || !texts.empty())) {
    texts.push_back({literal.text, reference, constant.node, constant.scope});
  }
}

void Binder::NoteCaller(ParsedExpression& argument) {
  auto& calls = global_binder_state->calls;
  const auto site = GetCallSite();
  auto known = std::ranges::find_last(calls, site).begin();
  if (known == calls.end() && calls.size() < NamedText::kFarCall - 1) {
    known = calls.insert(calls.end(), site);
  }
  const auto number = known == calls.end()
                        ? NamedText::kFarCall
                        : static_cast<uint16_t>(known - calls.begin() + 1);
  const auto mark = [&](this const auto& self, ParsedExpression& part) -> void {
    if (part.scope == 0) {
      part.scope = number;
    }
    ParsedExpressionIterator::EnumerateChildren(part, self);
  };
  mark(argument);
}

std::unique_ptr<ParsedExpression> Binder::KeepBound(
  std::unique_ptr<Expression> value, optional_ptr<const ExpressionBinder> owner,
  idx_t depth) {
  auto& kept = global_binder_state->bound_macro_arguments;
  Identifier name{absl::StrCat("0_macro_bound_", kept.size())};
  kept.emplace(name, BoundMacroArgument{std::move(value), owner, depth});
  return ColumnRefExpression::MacroArgument(std::move(name));
}

const NamedText* Binder::KnownText(std::string_view text,
                                   bool inside_of_constant) const {
  const NamedText* around = nullptr;
  for (const auto& known : std::views::reverse(KnownTexts())) {
    if (known.text == text) {
      return &known;
    }
    if (inside_of_constant && !around && absl::StrContains(known.text, text)) {
      around = &known;
    }
  }
  return around;
}

const Object* Binder::FindNamed(NameSet set, std::string_view text,
                                sdb::catalog::AclMode use) {
  const auto* constant = UnlessCast(KnownText(text));
  if (constant && constant->reference) {
    const auto& object = GetObject(
      set, QualifiedName::TryParse(text).value_or(QualifiedName{text}),
      {.oid = constant->reference.oid, .builtin = constant->reference.builtin},
      {});
    if (use != sdb::catalog::AclMode::NoRights) {
      CheckRight(CheckAs(), object, use).Require();
    }
    return &object;
  }
  const auto* object =
    set == NameSet::Secrets
      ? sdb::catalog::FindSecretByName(context, scope->secrets, text).get()
      : scope->lookup.Find(set,
                           {.name = QualifiedName::Parse(text), .use = use});
  if (auto recorder = GetRecorder(); object && recorder && constant) {
    recorder->Mark(constant->node, *object, object->header.oid);
  }
  return object;
}

const Object& Binder::GetNamed(NameSet set, std::string_view text,
                               sdb::catalog::AclMode use) {
  if (const auto* object = FindNamed(set, text, use)) {
    return *object;
  }
  return set == NameSet::Secrets
           ? *sdb::catalog::GetSecretByName(context, scope->secrets, text)
           : scope->lookup.Get(
               set, {.name = QualifiedName::Parse(text), .use = use});
}

std::optional<sdb::catalog::Relation> Binder::FindNamedRelation(
  std::string_view text, sdb::catalog::AclMode use, const NamedText* constant) {
  if (!constant) {
    constant = UnlessCast(KnownText(text));
  }
  if (constant && constant->reference) {
    const auto& [oid, builtin] = constant->reference;
    SeenRelation seen;
    if (builtin != Kind::None) {
      const auto name = QualifiedName::Parse(text);
      seen.schema = name.schema.empty() ? std::string{kBuiltinSchema}
                                        : name.schema.GetIdentifierName();
      seen.name = name.name.GetIdentifierName();
    }
    auto relation = scope->lookup.GetRelation(
      Reference{.oid = oid, .builtin = builtin}, seen, {}, nullptr);
    if (const auto* local = std::get_if<sdb::catalog::LocalRelation>(&relation);
        local && use != sdb::catalog::AclMode::NoRights) {
      CheckRight(CheckAs(), *local->object, use).Require();
    }
    return relation;
  }
  auto relation =
    FindRelation({.name = QualifiedName::Parse(text), .use = use});
  if (auto recorder = GetRecorder(); relation && recorder && constant) {
    const auto mark = [&](const Object& object) {
      recorder->Mark(constant->node, object, object.header.oid);
    };
    if (const auto* local =
          std::get_if<sdb::catalog::LocalRelation>(&*relation)) {
      mark(*local->object);
    } else if (const auto* system =
                 std::get_if<sdb::catalog::SystemRelation>(&*relation)) {
      mark(*system->object);
    }
  }
  return relation;
}

sdb::catalog::Relation Binder::GetNamedRelation(std::string_view text,
                                                sdb::catalog::AclMode use,
                                                const NamedText* constant) {
  auto relation = FindNamedRelation(text, use, constant);
  return relation ? std::move(*relation)
                  : scope->lookup.GetRelation(
                      {.name = QualifiedName::Parse(text), .use = use});
}

void Binder::AllowLocation(std::string_view location) {
  auto allowed =
    irs::Runtime::Get().Config().SanitizeAllowedPath(std::string{location});
  if (sdb::ConnectionContext::Get(context).access_scope) {
    sdb::ConnectionContext::Get(context)
      .access_scope->storage_locations.push_back(allowed);
  }
  auto& locations = GetStatementProperties().storage_locations;
  if (!absl::c_linear_search(locations, allowed)) {
    locations.push_back(std::move(allowed));
  }
}

void Binder::AllowFilesOfView(const sdb::catalog::LocalRelation& index,
                              const std::string& files) {
  constexpr auto kReads = RoleCapability::ReadServerFiles;
  const auto reads = [](const sdb::catalog::RoleAccess& role) {
    return role.superuser || role.Uses(kReads);
  };
  auto& connection = sdb::ConnectionContext::Get(context);
  const auto& view = *index.version->Find(index.object->header.parent);
  if (reads(connection.Role()) ||
      view.As<sdb::catalog::ViewDefinition>().security_invoker) {
    return;
  }
  const auto& owner =
    index.directory ? sdb::catalog::RoleAccess::System() : OwnerOf(view);
  if (!reads(owner)) {
    return;
  }
  SetAlwaysRequireRebind();
  const sdb::ConnectionContext::AccessScope as_owner{
    .role = &owner,
    .secrets = sdb::catalog::SecretsOf::InstanceOnly,
    .properties = &GetStatementProperties(),
  };
  const sdb::ConnectionContext::AccessScopeGuard guard{context, as_owner};
  connection.CheckFileAccess(files, kReads);
}

std::unique_ptr<Expression> Binder::BindName(std::string_view text,
                                             std::unique_ptr<Expression> cast) {
  const auto* constant = UnlessCast(KnownText(text));
  if (!constant) {
    return cast;
  }
  if (const auto oid = constant->reference.oid; oid != 0) {
    const auto& object = View().Holding(oid);
    if (!object) {
      ThrowGone(QualifiedName{text}, NameSet::Relations, {});
    }
    if (auto* uses = sdb::ConnectionContext::Get(context).Uses()) {
      uses->NoteObject(*object);
    }
    return std::make_unique<BoundConstantExpression>(
      Value::BIGINT(oid).WithType(cast->GetReturnType()));
  }
  if (constant->reference.builtin != Kind::None) {
    const auto& running = GetRunScope();
    auto run = running ? *running : sdb::catalog::RunScope{};
    run.names = {.path = std::make_shared<const sdb::catalog::SearchPath>(),
                 .session_objects = false};
    downCast<BoundFunctionExpression>(*cast).SetScope(
      std::make_shared<const sdb::catalog::RunScope>(std::move(run)));
    return cast;
  }
  if (auto recorder = GetRecorder()) {
    const auto found = ExpressionExecutor::EvaluateScalar(context, *cast);
    if (!found.IsNull()) {
      const auto oid = static_cast<sdb::catalog::Oid>(BigIntValue::Get(found));
      if (const auto& object = View().Holding(oid)) {
        recorder->Mark(constant->node, *object, oid);
      }
    }
  }
  return cast;
}

}  // namespace duckdb
