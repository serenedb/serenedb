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

#pragma once

#include <absl/cleanup/cleanup.h>
#include <absl/container/flat_hash_map.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>

#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/definition.h"
#include "catalog/kind.h"
#include "catalog/lookup.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/privileges.h"
#include "catalog/relation.h"
#include "catalog/rights.h"
#include "catalog/role_graph.h"
#include "catalog/secrets_of.h"
#include "catalog/view.h"
#include "connector/relation_column.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/enums/copy_option_mode.hpp"
#include "iresearch/common/enums/join_type.hpp"
#include "iresearch/common/enums/merge_action_type.hpp"
#include "iresearch/common/enums/statement_type.hpp"
#include "iresearch/common/enums/trigger_type.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/index_vector.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/common/table_column.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/qualified_name_set.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/reference.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/tableref/match_recognize_ref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/parser/tokens.hpp"
#include "iresearch/planner/bind_context.hpp"
#include "iresearch/planner/bound_statement.hpp"
#include "iresearch/planner/bound_tokens.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/joinside.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb_re2 {

class RE2;

}  // namespace duckdb_re2
namespace duckdb {

class AtClause;
class BoundAtClause;
class BoundResultModifier;
class BoundSelectNode;
class BoundTableFunction;
class ClientContext;
class CopyFunction;
class CopyQueryNode;
class DefinitionRecorder;
class ExpressionBinder;
class LimitModifier;
class LogicalGet;
class LogicalInsert;
class LogicalMergeInto;
class LogicalProjection;
class LogicalUpdate;
class OrderBinder;
class UpdateSetInfo;
struct BoundCTEData;
struct BoundLimitNode;
struct BoundParameterMap;
struct BoundPragmaInfo;
struct CommonTableExpressionInfo;
struct CopyInfo;
struct CopyOption;
struct PivotColumnEntry;
struct PragmaInfo;
struct UnpivotEntry;
enum class CopyToType : uint8_t;

enum class BindingMode : uint8_t {
  STANDARD_BINDING,
  PREPARE,
};

enum class BinderType : uint8_t {
  REGULAR_BINDER,
  VIEW_BINDER,
};

enum class TableRefUse : uint8_t {
  READ,
  DML_TARGET,
  UTILITY_TARGET,
};

struct CorrelatedColumnInfo {
  CorrelatedColumnInfo(ColumnBinding binding, LogicalType type, Identifier name,
                       idx_t depth)
    : binding(binding),
      type(std::move(type)),
      name(std::move(name)),
      depth(depth) {}
  explicit CorrelatedColumnInfo(BoundColumnRefExpression& expr)
    : CorrelatedColumnInfo(expr.Binding(), expr.GetReturnType(), expr.GetName(),
                           expr.Depth()) {}

  bool operator==(const CorrelatedColumnInfo& rhs) const {
    return binding == rhs.binding;
  }

  ColumnBinding binding;
  LogicalType type;
  Identifier name;
  idx_t depth;
};

struct CorrelatedColumns {
 private:
  using container_type = std::vector<CorrelatedColumnInfo>;

 public:
  void AddColumn(CorrelatedColumnInfo info) {
    correlated_columns.insert(correlated_columns.begin(), std::move(info));
    delim_index++;
  }
  void AddColumnToBack(CorrelatedColumnInfo info) {
    correlated_columns.push_back(std::move(info));
  }
  void SetDelimIndexToZero() { delim_index = 0; }
  idx_t GetDelimIndex() const { return delim_index; }

  const CorrelatedColumnInfo& operator[](idx_t index) const {
    return correlated_columns.at(index);
  }
  idx_t size() const { return correlated_columns.size(); }
  bool empty() const { return correlated_columns.empty(); }
  void clear() { correlated_columns.clear(); }
  container_type::iterator begin() { return correlated_columns.begin(); }
  container_type::iterator end() { return correlated_columns.end(); }
  container_type::const_iterator begin() const {
    return correlated_columns.begin();
  }
  container_type::const_iterator end() const {
    return correlated_columns.end();
  }

 private:
  container_type correlated_columns;
  idx_t delim_index = 1ULL << 63;
};

struct MacroParameterUse {
  idx_t references = 0;
  bool shareable = true;
  bool aggregated = false;
  bool caller_aggregated = false;
  bool caller_plain = false;
  identifier_set_t lambda_names;
};

struct MacroArgumentScan {
  bool blocked = false;
  bool constant = true;
  bool has_parameter = false;
  bool lambda_body = true;
  bool subquery = false;
  bool set_returning = false;
  identifier_set_t names;
};

struct MacroBodyUse {
  std::vector<Identifier> names;
  identifier_map_t<MacroParameterUse> parameters;
  bool is_volatile = false;
  bool lambda_body = true;
  bool level_independent = true;
  bool subquery = false;
  bool query_body = false;
  const ParsedExpression* body = nullptr;
  const ParsedExpression* select_item = nullptr;
};

struct BoundMacroArgument {
  std::unique_ptr<Expression> expression;
  optional_ptr<const ExpressionBinder> owner;
};

struct MacroParameterReference {
  std::unique_ptr<ParsedExpression> argument;
  optional_ptr<const ExpressionBinder> caller;
  idx_t names;
};

struct MacroCall {
  optional_ptr<const ExpressionBinder> caller;
  std::vector<optional_idx> references;
};

enum class MacroFunctionKind : uint8_t {
  FUNCTION,
  VOLATILE_FUNCTION,
  MACRO,
  AGGREGATE,
  SET_RETURNING,
  OTHER,
};

struct MacroFunctionLookup {
  MacroFunctionKind kind = MacroFunctionKind::OTHER;
  sdb::catalog::Functions overloads;
};

struct BodyScope {
  explicit BodyScope(sdb::catalog::Lookup lookup) : lookup{std::move(lookup)} {}

  sdb::catalog::Lookup lookup;
  std::shared_ptr<const sdb::catalog::RunScope> run;
  std::shared_ptr<const sdb::catalog::InstanceDirectory> directory;
  sdb::catalog::SecretsOf secrets = sdb::catalog::SecretsOf::Session;
  bool unchecked = false;
  bool restricted = false;
  bool trigger_body = false;
  irs::containers::NodeHashMap<const sdb::catalog::Definition*, MacroBodyUse>
    uses;
  irs::containers::NodeHashMap<sdb::catalog::Oid, Value> constants;
  irs::containers::FlatHashMap<sdb::catalog::Oid, BodyScope*> bodies;
};

struct ViewOutput {
  std::vector<Identifier> names;
  std::vector<sdb::catalog::Oid> oids;
};

struct NamedText {
  std::string text;
  ObjectMark reference;
  uint32_t node = 0;
};

struct WriteTarget {
  std::optional<uint32_t> Find(const Identifier& name) const;
  const sdb::catalog::Column* DefinitionOf(uint32_t column) const;
  bool IsStoredGenerated(uint32_t column) const {
    return columns[column].generated &&
           columns[column].in_row != sdb::connector::RelationColumn::kNotInRow;
  }

  sdb::catalog::Relation relation;
  std::vector<sdb::connector::RelationColumn> columns;
  ColumnNames names;
  std::vector<uint32_t> rows;
  std::vector<uint32_t> listed;
  std::string_view name;
  const sdb::catalog::SourceKind* source = nullptr;
  RelationChecks checks;
  uint32_t node = 0;
};

struct GlobalBinderState {
  idx_t bound_tables = 0;
  idx_t shared_macro_arguments = 0;
  identifier_map_t<BoundMacroArgument> bound_macro_arguments;
  std::vector<MacroParameterReference> macro_parameters;
  idx_t macro_type_probing = 0;
  idx_t relation_references = 0;
  sdb::catalog::PrivilegeCheck relation_check;
  idx_t denied_reference = 0;
  StatementProperties prop;
  BindingMode mode = BindingMode::STANDARD_BINDING;
  std::vector<std::unique_ptr<UsingColumnSet>> using_column_sets;
  optional_ptr<BoundParameterMap> parameters;
  irs::containers::FlatHashSet<sdb::catalog::Oid> trigger_expanded_tables;
  reference_map_t<QueryNode, std::vector<Identifier>> trigger_bases;
  const sdb::catalog::Object* created_trigger = nullptr;
  std::deque<sdb::catalog::CatalogView> views;
  std::deque<BodyScope> scopes;
  optional_ptr<DefinitionRecorder> recorder;
  std::vector<NamedText> named_texts;
  bool tracks_sources = false;
};

class Binder : public std::enable_shared_from_this<Binder> {
  friend class ColumnQualifier;
  friend class ExpressionBinder;
  friend class RecursiveDependentJoinPlanner;

 public:
  static std::shared_ptr<Binder> CreateBinder(
    ClientContext& context, optional_ptr<Binder> parent = nullptr,
    BinderType binder_type = BinderType::REGULAR_BINDER);
  static std::shared_ptr<Binder> CreateBinder(
    ClientContext& context, const sdb::catalog::CatalogView& view);

  ClientContext& context;
  BindContext bind_context;
  CorrelatedColumns correlated_columns;
  Identifier alias;
  optional_ptr<DummyBinding> macro_binding;
  irs::containers::NodeHashMap<TableIndex, LogicalOperator*> recursive_ctes;

  BoundStatement Bind(SQLStatement& statement);
  BoundStatement Bind(QueryNode& node);
  BoundStatement Bind(TableRef& ref);
  std::unique_ptr<BoundPragmaInfo> BindPragma(PragmaInfo& info,
                                              QueryErrorContext error_context);

  sdb::catalog::Lookup& GetLookup() const { return scope->lookup; }
  const sdb::catalog::CatalogView& View() const { return scope->lookup.View(); }
  BodyScope& Scope() const { return *scope; }
  const std::shared_ptr<const sdb::catalog::RunScope>& GetRunScope() const {
    return scope->run;
  }
  const sdb::catalog::RoleAccess& CheckAs() const;
  const sdb::catalog::RoleAccess& ActsAs() const;
  const sdb::catalog::RoleAccess& Role() const;
  sdb::catalog::Oid BoundRole() const;

  BodyScope& NewScope(sdb::catalog::Lookup lookup);
  BodyScope& ScopeAs(const sdb::catalog::RoleAccess& role);
  BodyScope& ScopeOf(const sdb::catalog::Object& function);
  BodyScope& ScopeOf(const sdb::catalog::Object& body, sdb::catalog::Oid place,
                     const sdb::catalog::Acting& acting);
  const sdb::catalog::RoleAccess& OwnerOf(const sdb::catalog::Object& object);
  void Enter(BodyScope& body) { scope = &body; }
  [[nodiscard]] auto Inside(BodyScope& body) {
    return absl::Cleanup{
      [this, outer = std::exchange(scope, &body)] { scope = outer; }};
  }
  void EnterTrigger(const sdb::catalog::Object& trigger);

  optional_ptr<DefinitionRecorder> GetRecorder() const {
    return global_binder_state->recorder;
  }
  void Record(DefinitionRecorder& recorder) {
    global_binder_state->recorder = recorder;
    global_binder_state->tracks_sources = true;
  }
  void TrackSources() { global_binder_state->tracks_sources = true; }
  bool TracksSources() const { return global_binder_state->tracks_sources; }

  void Execute(const sdb::catalog::Object& function);
  RelationChecks NewRelationChecks();
  RelationChecks ReadChecks(const sdb::catalog::Relation& relation,
                            RelationChecks checks);
  RelationChecks ReadChecks(const sdb::catalog::Relation& relation,
                            TableRefUse use, sdb::catalog::AclMode target);
  void Deny(const sdb::catalog::PrivilegeCheck& check,
            const RelationChecks& checks);
  void RequireColumns(const WriteTarget& target, sdb::catalog::AclMode use,
                      std::span<const uint32_t> columns);
  void RequireIndexCalls(const WriteTarget& target,
                         optional_ptr<const std::vector<PhysicalIndex>> changed);
  void CheckColumnRead(const Binding& binding, column_t column,
                       const ColumnRefExpression& written);
  void NoteRead(const Binding& binding, column_t column);
  void NoteRead(const Binding& binding, column_t column,
                const ColumnRefExpression& written, uint32_t part);
  void NotePositions(const Binding& binding, idx_t count);
  void NotePositions(std::span<const ColumnSource> sources, idx_t count);
  void NoteStar(const Binding& binding);
  SortOrder ResolveOrder(const OrderByNode& order) const;
  void CheckPrivileges();

  sdb::catalog::Relation GetRelation(const QualifiedName& name,
                                     const Reference& reference,
                                     const SeenRelation& seen,
                                     QueryLocation location,
                                     const BoundAtClause* at = nullptr);
  FoundFunctions FindFunctions(const QualifiedName& name,
                               const Reference& reference,
                               const sdb::catalog::ArgumentNames& arguments,
                               QueryLocation location);
  FoundFunctions FindFunctions(const FunctionExpression& call);
  const sdb::catalog::Object& GetObject(sdb::catalog::NameSet set,
                                        const QualifiedName& name,
                                        const Reference& reference,
                                        QueryLocation location);

  const sdb::catalog::Object* FindNamed(sdb::catalog::NameSet set,
                                        std::string_view text,
                                        sdb::catalog::AclMode use);
  const sdb::catalog::Object& GetNamed(sdb::catalog::NameSet set,
                                       std::string_view text,
                                       sdb::catalog::AclMode use);
  sdb::catalog::Relation GetNamedRelation(std::string_view text,
                                          sdb::catalog::AclMode use);
  LogicalType GetNamedType(std::string_view text);

  BoundStatement BindTarget(
    TableRef& ref, TableRefUse use,
    sdb::catalog::AclMode target = sdb::catalog::AclMode::NoRights);
  WriteTarget TargetOf(TableBinding& binding);

  void NoteText(const ConstantExpression& constant);
  [[nodiscard]] auto TextsOfCall() {
    return absl::Cleanup{[&texts = global_binder_state->named_texts,
                          outermost = global_binder_state->named_texts.empty()] {
      if (outermost) {
        texts.clear();
      }
    }};
  }

  void BindLogicalType(LogicalType& type);
  LogicalType BindLogicalType(const TypeExpression& type);
  LogicalType BindLogicalType(const ParsedExpression& expression);

  static std::span<const sdb::catalog::ViewColumn> ColumnsOfView(
    ClientContext& context, const sdb::catalog::Object& view);
  static std::unique_ptr<Expression> BindOfRow(
    ClientContext& context, const sdb::catalog::Object& table,
    const ParsedExpression& expression, const LogicalType& type);
  std::unique_ptr<Expression> BindDefault(
    const sdb::catalog::Relation& relation, uint32_t column);
  std::unique_ptr<ParsedExpression> DefaultOf(
    const sdb::catalog::Relation& relation,
    const sdb::connector::RelationColumn& column, uint32_t position) const;

  TableIndex GenerateTableIndex() {
    return TableIndex(global_binder_state->bound_tables++);
  }
  StatementProperties& GetStatementProperties() const {
    return global_binder_state->prop;
  }
  void SetAlwaysRequireRebind() {
    global_binder_state->prop.always_require_rebind = true;
  }
  BindingMode GetBindingMode() const { return global_binder_state->mode; }
  void SetBindingMode(BindingMode mode) { global_binder_state->mode = mode; }
  optional_ptr<BoundParameterMap> GetParameters() const {
    return global_binder_state->parameters;
  }
  void SetParameters(BoundParameterMap& parameters) {
    global_binder_state->parameters = parameters;
  }
  void SetInsideSubquery() { inside_subquery = true; }
  bool IsInsideSubquery() const { return inside_subquery; }

  BoundStatement BindCopyTo(CopyStatement& stmt, const CopyFunction& function,
                            CopyToType copy_to_type);
  void BindCopyOptions(CopyInfo& info);
  static void AddGenericCopyOptions(
    case_insensitive_map_t<CopyOption>& copy_options);
  void CheckCopyOptions(const case_insensitive_map_t<CopyOption>& copy_options,
                        CopyInfo& info);
  case_insensitive_map_t<CopyOption> GetFullCopyOptionsList(
    const CopyFunction& function, CopyOptionMode mode);

  static bool IsQualifiedCountStar(const ParsedExpression& expr);
  std::unique_ptr<ParsedExpression> TryRewriteQualifiedCountStar(
    const ParsedExpression& expr);
  static optional_ptr<LogicalGet> GetPassthroughTableFunctionGet(
    LogicalOperator& op);
  static optional_ptr<ParsedExpression> GetResolvedColumnExpression(
    ParsedExpression& root_expr);
  static void ReplaceStarExpression(
    std::unique_ptr<ParsedExpression>& expr,
    std::unique_ptr<ParsedExpression>& replacement);
  static std::string ReplaceColumnsAlias(std::string_view alias,
                                         std::string_view column_name,
                                         optional_ptr<duckdb_re2::RE2> regex);
  std::unique_ptr<LogicalOperator> UnionOperators(
    std::vector<std::unique_ptr<LogicalOperator>> nodes, idx_t column_count = 1,
    TableIndex table_index = TableIndex());

  optional_ptr<CTEBinding> GetCTEBinding(const QualifiedName& name);
  optional_ptr<Binding> GetMatchingBinding(const QualifiedName& alias,
                                           const Identifier& column_name,
                                           ErrorData& error);

  void BeginSubqueryBind(Binder& parent, ExpressionBinder& binder);
  void FinishSubqueryBind() { active_binders.clear(); }
  ExpressionBinder& GetInnermostScope() { return active_binders.back(); }
  bool HasEnclosingScope() const { return !active_binders.empty(); }
  const std::vector<std::reference_wrapper<ExpressionBinder>>&
  GetEnclosingScopes() const {
    return active_binders;
  }
  void PushScope(ExpressionBinder& binder) { active_binders.push_back(binder); }
  void PopScope() { active_binders.pop_back(); }
  std::vector<std::reference_wrapper<ExpressionBinder>> SaveScopesAfter(
    idx_t count);
  void RestoreScopes(
    const std::vector<std::reference_wrapper<ExpressionBinder>>& scopes);
  void MergeCorrelatedColumns(CorrelatedColumns& other);
  void AddCorrelatedColumn(const CorrelatedColumnInfo& info);

  std::unique_ptr<LogicalOperator> BindUpdateSet(
    LogicalOperator& op, std::unique_ptr<LogicalOperator> root,
    UpdateSetInfo& set_info, const WriteTarget& target,
    const std::vector<std::unique_ptr<Expression>>& bound_defaults,
    std::vector<PhysicalIndex>& columns);
  void BindUpdateSet(
    TableIndex proj_index, std::unique_ptr<LogicalOperator>& root,
    UpdateSetInfo& set_info, const WriteTarget& target,
    std::vector<PhysicalIndex>& columns,
    const std::vector<std::unique_ptr<Expression>>& bound_defaults,
    std::vector<std::unique_ptr<Expression>>& update_expressions,
    std::vector<std::unique_ptr<Expression>>& projection_expressions);

 private:
  struct CTEChain {
    struct Link {
      idx_t position;
      std::reference_wrapper<CTEBinding> binding;
    };

    explicit CTEChain(Binder& root) : root{root} {}

    std::reference_wrapper<Binder> root;
    absl::flat_hash_map<Identifier, absl::InlinedVector<Link, 1>,
                        IdentifierHashFunction, IdentifierEquality>
      bindings;
  };

  Binder(ClientContext& context, std::shared_ptr<Binder> parent,
         BinderType binder_type);

  const NamedText* KnownText(std::string_view text,
                             bool inside_of_constant = false) const;
  sdb::catalog::PrivilegeCheck CheckRight(const sdb::catalog::RoleAccess& role,
                                          const sdb::catalog::Object& object,
                                          sdb::catalog::AclMode use);
  sdb::catalog::PrivilegeCheck CheckRight(
    const sdb::catalog::RoleAccess& role, const sdb::catalog::Object& relation,
    std::span<const sdb::catalog::Oid> columns, sdb::catalog::AclMode use);

  void AddBoundView(const sdb::catalog::Object& view);

  BoundStatement Bind(SelectStatement& stmt);
  BoundStatement Bind(InsertStatement& stmt);
  BoundStatement Bind(CopyStatement& stmt, CopyToType copy_to_type);
  BoundStatement Bind(DeleteStatement& stmt);
  BoundStatement Bind(UpdateStatement& stmt);
  BoundStatement Bind(MergeIntoStatement& stmt);
  BoundStatement Bind(PrepareStatement& stmt);
  BoundStatement Bind(ExecuteStatement& stmt);
  BoundStatement Bind(PragmaStatement& stmt);
  BoundStatement Bind(ExplainStatement& stmt);
  BoundStatement Bind(CallStatement& stmt);
  BoundStatement Bind(SetStatement& stmt);
  BoundStatement Bind(SetVariableStatement& stmt);
  BoundStatement Bind(ResetVariableStatement& stmt);
  BoundStatement Bind(LogicalPlanStatement& stmt);
  BoundStatement Bind(CreateStatement& stmt);
  BoundStatement Bind(AlterStatement& stmt);
  BoundStatement Bind(DropStatement& stmt);
  BoundStatement Bind(TruncateStatement& stmt);
  BoundStatement Bind(UseStatement& stmt);
  BoundStatement Bind(AttachStatement& stmt);
  BoundStatement Bind(DetachStatement& stmt);
  BoundStatement Bind(ExportStatement& stmt);
  BoundStatement Bind(ImportStatement& stmt);
  BoundStatement Bind(CopyDatabaseStatement& stmt);
  BoundStatement Bind(VacuumStatement& stmt);
  BoundStatement Bind(ReindexStatement& stmt);
  BoundStatement Bind(DiscardStatement& stmt);
  BoundStatement Bind(DeallocateStatement& stmt);
  BoundStatement Bind(CheckpointStatement& stmt);
  BoundStatement Bind(ExecuteJobStatement& stmt);

  BoundStatement BindCopyFrom(CopyStatement& stmt,
                              const CopyFunction& function);

  BoundStatement BindNode(QueryNode& node);
  BoundStatement BindNode(SelectNode& node);
  BoundStatement BindNode(SetOperationNode& node);
  BoundStatement BindNode(RecursiveCTENode& node);
  BoundStatement BindNode(InsertQueryNode& node);
  BoundStatement BindNode(UpdateQueryNode& node);
  BoundStatement BindNode(DeleteQueryNode& node);
  BoundStatement BindNode(MergeQueryNode& node, bool inserts_checked = false);
  BoundStatement BindNode(CopyQueryNode& node);
  BoundStatement BindSelectNode(SelectNode& statement,
                                BoundStatement from_table);
  BoundStatement BindCTE(const Identifier& ctename,
                         CommonTableExpressionInfo& info);
  BoundCTEData PrepareCTE(const Identifier& ctename,
                          CommonTableExpressionInfo& statement,
                          bool continues_chain);
  BoundStatement FinishCTE(BoundCTEData& bound_cte, BoundStatement child_data);

  std::vector<const sdb::catalog::Object*> FiringTriggers(
    const sdb::catalog::Relation& table, TriggerTiming timing,
    TriggerEventType event_type, TriggerForEach for_each);
  std::unique_ptr<BoundStatement> TryExpandTriggers(QueryNode& node,
                                                    const WriteTarget& target,
                                                    TriggerEventType event_type);
  BoundStatement ExpandTriggers(
    QueryNode& node, const WriteTarget& target,
    std::span<const sdb::catalog::Object* const> before_triggers,
    std::span<const sdb::catalog::Object* const> after_triggers);
  std::unique_ptr<BoundStatement> TryExpandRowTriggers(
    QueryNode& node,
    std::vector<std::unique_ptr<ParsedExpression>>& returning_list,
    const WriteTarget& target, TriggerEventType event_type);
  BoundStatement ExpandRowTriggers(
    QueryNode& node,
    std::vector<std::unique_ptr<ParsedExpression>>& returning_list,
    const WriteTarget& target,
    std::span<const sdb::catalog::Object* const> triggers,
    TriggerEventType event_type);
  BoundStatement BindTriggerChain(QueryNode& chain, QueryNode& base,
                                  std::vector<Identifier> old_capture_names);

  std::unique_ptr<LogicalOperator> VisitQueryNode(
    BoundQueryNode& node, std::unique_ptr<LogicalOperator> root);
  std::unique_ptr<LogicalOperator> CreatePlan(BoundSelectNode& statement);
  std::unique_ptr<LogicalOperator> CreatePlan(BoundSetOperationNode& node);
  std::unique_ptr<LogicalOperator> CreatePlan(BoundQueryNode& node);
  std::unique_ptr<LogicalOperator> CreatePlan(BoundJoinRef& ref);
  std::unique_ptr<LogicalOperator> PlanLateralAliases(
    BoundSelectNode& statement, std::unique_ptr<LogicalOperator> root);
  std::unique_ptr<LogicalOperator> PlanFilter(
    std::unique_ptr<Expression> condition,
    std::unique_ptr<LogicalOperator> root);
  void PlanSubqueries(std::unique_ptr<Expression>& expr,
                      std::unique_ptr<LogicalOperator>& root);
  std::unique_ptr<Expression> PlanSubquery(
    BoundSubqueryExpression& expr, std::unique_ptr<LogicalOperator>& root);
  std::unique_ptr<LogicalOperator> PlanLateralJoin(
    std::unique_ptr<LogicalOperator> left,
    std::unique_ptr<LogicalOperator> right,
    CorrelatedColumns& correlated_columns, JoinType join_type = JoinType::INNER,
    std::unique_ptr<Expression> condition = nullptr);
  std::unique_ptr<LogicalOperator> CastLogicalOperatorToTypes(
    const std::vector<LogicalType>& source_types,
    const std::vector<LogicalType>& target_types,
    std::unique_ptr<LogicalOperator> op);
  void BuildUnionByNameInfo(BoundSetOperationNode& result);
  bool DebugAggregateStateExportVerify(BoundSelectNode& statement,
                                       std::unique_ptr<LogicalOperator>& root);

  BoundStatement BindJoin(Binder& parent, TableRef& ref);
  BoundStatement Bind(
    BaseTableRef& ref, TableRefUse use = TableRefUse::READ,
    sdb::catalog::AclMode target = sdb::catalog::AclMode::NoRights);
  BoundStatement BindReference(BaseTableRef& ref, CTEBinding& cte);
  BoundStatement BindTable(BaseTableRef& ref, sdb::catalog::Relation relation,
                           TableRefUse use, sdb::catalog::AclMode target,
                           const BoundAtClause* at);
  BoundStatement BindView(BaseTableRef& ref, sdb::catalog::Relation relation,
                          TableRefUse use, sdb::catalog::AclMode target,
                          const BoundAtClause* at);
  BoundStatement BindBody(const sdb::catalog::Object& view, BodyScope& body,
                          const BoundAtClause* at);
  ViewOutput OutputOf(const sdb::catalog::Object& view,
                      const BoundStatement& body) const;
  SeenRelation FullNameOf(const sdb::catalog::Relation& relation) const;
  void RecordRelation(
    uint32_t node, const sdb::catalog::Relation& relation, SeenRelation name,
    std::span<const sdb::connector::RelationColumn> columns);
  void EnterDirectory(
    std::shared_ptr<const sdb::catalog::InstanceDirectory> directory);
  BoundStatement Bind(FileRef& ref);
  BoundStatement Bind(BoundRefWrapper& ref);
  BoundStatement Bind(JoinRef& ref);
  BoundStatement Bind(MatchRecognizeRef& ref);
  BoundStatement BindNearestJoin(JoinRef& ref);
  BoundStatement Bind(SubqueryRef& ref);
  BoundStatement Bind(TableFunctionRef& ref);
  BoundStatement Bind(EmptyTableRef& ref);
  BoundStatement Bind(ExpressionListRef& ref);
  BoundStatement Bind(ColumnDataRef& ref);
  BoundStatement Bind(PivotRef& expr);
  BoundStatement Bind(ShowRef& ref);

  std::unique_ptr<SelectNode> BindPivot(
    PivotRef& expr, std::vector<std::unique_ptr<ParsedExpression>> all_columns);
  std::unique_ptr<SelectNode> BindUnpivot(
    Binder& child_binder, PivotRef& expr,
    std::vector<std::unique_ptr<ParsedExpression>> all_columns);
  BoundStatement BindBoundPivot(PivotRef& expr);
  void ExtractUnpivotEntries(Binder& child_binder, PivotColumnEntry& entry,
                             std::vector<UnpivotEntry>& unpivot_entries);
  void ExtractUnpivotColumnName(ParsedExpression& expr,
                                std::vector<Identifier>& result);

  BoundStatement BindDescribe(ShowRef& ref);
  BoundStatement BindSummarize(ShowRef& ref);

  std::unique_ptr<BoundAtClause> BindAtClause(optional_ptr<AtClause> at_clause);

  std::unique_ptr<QueryNode> BindTableMacro(
    FunctionExpression& function,
    std::span<const sdb::catalog::Object* const> overloads,
    const sdb::catalog::Object*& definition, BodyScope*& body, bool& lifted);
  BoundStatement BindRoutine(
    TableFunctionRef& ref,
    std::span<const sdb::catalog::Object* const> overloads);
  bool BindTableFunctionParameters(
    const sdb::catalog::Object& table_function,
    std::vector<std::unique_ptr<ParsedExpression>>& expressions,
    std::vector<std::unique_ptr<Expression>>& positional_arguments,
    std::vector<std::pair<Identifier, std::unique_ptr<Expression>>>&
      named_arguments,
    BoundStatement& subquery, bool& table_in_out, ErrorData& error);
  void BindTableInTableOutFunction(
    std::vector<std::unique_ptr<ParsedExpression>>& expressions,
    BoundStatement& subquery);
  BoundStatement BindTableFunctionInternal(
    BoundTableFunction& table_function, const TableFunctionRef& ref,
    std::vector<Value> parameters, named_argument_map_t named_parameters,
    std::vector<LogicalType> input_table_types,
    std::vector<Identifier> input_table_names,
    optional_ptr<std::unique_ptr<LogicalOperator>> input_plan);

  BoundLimitNode BindLimitValue(OrderBinder& order_binder,
                                std::unique_ptr<ParsedExpression> limit_val,
                                LimitValueType value_type, bool is_offset);
  void PrepareModifiers(OrderBinder& order_binder, QueryNode& statement,
                        BoundQueryNode& result);
  void BindModifiers(BoundQueryNode& result, TableIndex table_index,
                     const std::vector<Identifier>& names,
                     const std::vector<LogicalType>& sql_types,
                     const SelectBindState& bind_state);
  std::unique_ptr<BoundResultModifier> BindLimit(OrderBinder& order_binder,
                                                 LimitModifier& limit_mod);
  std::unique_ptr<Expression> BindOrderExpression(
    OrderBinder& order_binder, std::unique_ptr<ParsedExpression> expr);
  void MoveCorrelatedExpressions(Binder& other);

  void AddUsingBindingSet(std::unique_ptr<UsingColumnSet> set);

  void ExpandStarExpressions(
    std::vector<std::unique_ptr<ParsedExpression>>& select_list,
    std::vector<std::unique_ptr<ParsedExpression>>& new_select_list,
    optional_ptr<std::vector<ColumnSource>> sources = nullptr);
  void ExpandStarExpression(
    std::unique_ptr<ParsedExpression> expr,
    std::vector<std::unique_ptr<ParsedExpression>>& new_select_list,
    optional_ptr<std::vector<ColumnSource>> sources = nullptr);
  StarExpressionType FindStarExpression(std::unique_ptr<ParsedExpression>& expr,
                                        StarExpression** star, bool is_root,
                                        bool in_columns);
  void ReplaceUnpackedStarExpression(std::unique_ptr<ParsedExpression>& expr,
                                     std::vector<StarColumn>& replacements,
                                     StarExpression& star,
                                     optional_ptr<duckdb_re2::RE2> regex);
  void BindWhereStarExpression(std::unique_ptr<ParsedExpression>& expr);
  void NormalizeFilterStarExpression(ParsedExpression& expr);
  void NormalizeFilterStarExpressions(SelectNode& statement);

  WriteTarget BindInsertTarget(InsertQueryNode& node);
  std::vector<std::unique_ptr<Expression>> BindDefaults(
    const WriteTarget& target,
    absl::FunctionRef<bool(uint32_t column)> evaluated);
  void BindInsertColumnList(const WriteTarget& target,
                            std::vector<Identifier>& columns,
                            bool default_values,
                            std::vector<uint32_t>& named_column_map,
                            std::vector<LogicalType>& expected_types,
                            IndexVector<idx_t, PhysicalIndex>& column_index_map);
  void TryReplaceDefaultExpression(std::unique_ptr<ParsedExpression>& expr,
                                   const WriteTarget& target, uint32_t column);
  static void OmitRemoteDefaults(
    const WriteTarget& target, const std::vector<uint32_t>& named_column_map,
    std::span<const std::vector<std::unique_ptr<ParsedExpression>>> rows,
    IndexVector<idx_t, PhysicalIndex>& column_index_map);
  static std::vector<PhysicalIndex> EraseOmitted(
    const IndexVector<idx_t, PhysicalIndex>& column_index_map,
    std::vector<std::unique_ptr<Expression>>& values);
  void ExpandDefaultInValuesList(
    InsertQueryNode& node, const WriteTarget& target,
    optional_ptr<ExpressionListRef> values_list,
    const std::vector<uint32_t>& named_column_map,
    IndexVector<idx_t, PhysicalIndex>& column_index_map);
  std::unique_ptr<LogicalOperator> ResolveInputProjection(
    LogicalInsert& insert, const WriteTarget& target,
    const IndexVector<idx_t, PhysicalIndex>& column_index_map,
    std::unique_ptr<LogicalOperator> root,
    const std::vector<LogicalType>& source_types);
  void ComputeStoredGeneratedColumns(
    const WriteTarget& target,
    std::vector<std::unique_ptr<Expression>>& column_values);
  static void CheckInsertColumnCountMismatch(idx_t expected_columns,
                                             idx_t result_columns,
                                             bool columns_provided,
                                             std::string_view table);

  void BindRowIdColumns(const WriteTarget& target, LogicalGet& get,
                        std::vector<std::unique_ptr<Expression>>& expressions);
  void BindUpdatedRow(const WriteTarget& target, LogicalGet& get,
                      LogicalProjection& proj, LogicalUpdate& update);
  void BindOldRowCapture(const WriteTarget& target, LogicalGet& get,
                         LogicalProjection& proj, LogicalUpdate& update);
  void BindDeleteReturningColumns(const WriteTarget& target, LogicalGet& get,
                                  std::vector<idx_t>& return_columns);
  void BindDeleteReturningColumns(
    const WriteTarget& target, LogicalGet& get,
    std::vector<idx_t>& return_columns,
    std::vector<std::unique_ptr<Expression>>& projection_expressions,
    LogicalOperator& target_binding);
  BoundStatement BindReturning(
    QueryNode& node,
    std::vector<std::unique_ptr<ParsedExpression>> returning_list,
    const WriteTarget& target, const Identifier& alias,
    TableIndex update_table_index,
    std::unique_ptr<LogicalOperator> child_operator,
    virtual_column_map_t virtual_columns = virtual_column_map_t(),
    optional_ptr<std::vector<column_t>> bound_virtual_columns = nullptr);
  std::unique_ptr<TableBinding> ReturningBinding(
    const WriteTarget& target, const Identifier& alias, TableIndex index,
    std::vector<ColumnIndex>& bound_columns,
    virtual_column_map_t virtual_columns);

  std::unique_ptr<BoundMergeIntoAction> BindMergeAction(
    LogicalMergeInto& merge_into, const WriteTarget& target, LogicalGet& get,
    TableIndex proj_index,
    std::vector<std::unique_ptr<Expression>>& expressions,
    MergeIntoAction& action, const std::vector<QualifiedName>& source_aliases,
    const std::vector<Identifier>& source_names, bool inserts_checked);
  std::unique_ptr<MergeIntoStatement> GenerateMergeInto(
    InsertQueryNode& node, const WriteTarget& target,
    std::unique_ptr<TableRef> source,
    const IndexVector<idx_t, PhysicalIndex>& column_index_map);

  std::shared_ptr<Binder> parent;
  BinderType binder_type = BinderType::REGULAR_BINDER;
  std::shared_ptr<GlobalBinderState> global_binder_state;
  BodyScope* scope;
  std::vector<std::reference_wrapper<ExpressionBinder>> active_binders;
  idx_t from_level = 0;
  bool is_outside_flattened = true;
  bool inside_subquery = false;
  bool allow_procedure_call = false;
  bool cte_barrier = false;
  bool binds_function_body = false;
  const sdb::catalog::Object* bound_view = nullptr;
  const BoundAtClause* at_clause = nullptr;
  idx_t unnamed_subquery_index = 1;
  std::shared_ptr<CTEChain> cte_chain;
  idx_t cte_chain_position = 0;
};

class BinderScope final {
 public:
  explicit BinderScope(Binder& binder) : binder{binder}, scope{binder.Scope()} {}
  ~BinderScope() { binder.Enter(scope); }
  BinderScope(const BinderScope&) = delete;
  BinderScope& operator=(const BinderScope&) = delete;

 private:
  Binder& binder;
  BodyScope& scope;
};

}  // namespace duckdb
