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
#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>

#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/secret/secrets_of.hpp"
#include "server/catalog/table_column.hpp"
#include "server/catalog/trigger_type.hpp"
#include "server/catalog/view.hpp"
#include "server/formats/copy/option_mode.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/qualified_name_set.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/query_node/merge_action_type.hpp"
#include "server/parser/query_node/returning.hpp"
#include "server/parser/reference.hpp"
#include "server/parser/result_modifier.hpp"
#include "server/parser/statement_type.hpp"
#include "server/parser/tableref/match_recognize.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/parser/tokens.hpp"
#include "server/planner/bind_context.hpp"
#include "server/planner/bound_statement.hpp"
#include "server/planner/bound_tokens.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/index_vector.hpp"
#include "server/planner/operator/join_side.hpp"
#include "server/planner/operator/join_type.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/planning_reads.hpp"
#include "server/planner/relation/column.hpp"
#include "server/planner/routine.hpp"
#include "server/storage/keys/conflict_target.hpp"

namespace re2 {

class RE2;

}  // namespace re2
namespace sdb::connector {

struct RelationKey;

}  // namespace sdb::connector
namespace duckdb {

class AtClause;
class BoundAtClause;
class BoundResultModifier;
class BoundSelectNode;
class SelectBinder;
struct BoundColumnReferenceInfo;
class BoundTableFunction;
class ClientContext;
class CopyFunction;
class CopyQueryNode;
class DefinitionRecorder;
class ExpressionBinder;
class LimitModifier;
class LogicalGet;
class LogicalInsert;
class LogicalProjection;
class LogicalWrite;
class OrderBinder;
class UpdateSetInfo;
struct BoundCTEData;
struct CallArguments;
struct BoundLimitNode;
struct BoundParameterMap;
struct CommonTableExpressionInfo;
struct CopyInfo;
struct CopyOption;
struct MergeRows;
struct MergeValues;
struct PivotColumnEntry;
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
  explicit CorrelatedColumnInfo(const BoundColumnRefExpression& expr)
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
    row_number_index++;
  }
  void AddColumnToBack(CorrelatedColumnInfo info) {
    correlated_columns.push_back(std::move(info));
  }
  void AddRowNumber(CorrelatedColumnInfo info) {
    AddColumn(std::move(info));
    row_number_index = 0;
  }
  idx_t GetRowNumberIndex() const { return row_number_index; }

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
  idx_t row_number_index = 1ULL << 63;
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
  bool in_query = false;
  bool blocked = false;
  bool constant = true;
  bool has_parameter = false;
  bool lambda_body = true;
  bool subquery = false;
  bool set_returning = false;
  bool is_volatile = false;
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
  std::unique_ptr<ParsedExpression> as_query;
};

struct BoundMacroArgument {
  std::unique_ptr<Expression> expression;
  optional_ptr<const ExpressionBinder> owner;
  idx_t depth = 0;
};

struct CallSite {
  bool operator==(const CallSite&) const = default;

  Binder* binder = nullptr;
  BodyScope* scope = nullptr;
  size_t outside_body = 0;
};

struct MacroParameterReference {
  std::unique_ptr<ParsedExpression> argument;
  idx_t names = 1;
  Identifier name;
  CallSite site;
};

struct MacroCall {
  CallSite site;
  std::vector<std::unique_ptr<ParsedExpression>> in_queries;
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

struct BodyScope : CastScope {
  explicit BodyScope(sdb::catalog::Lookup lookup) : lookup{std::move(lookup)} {}

  sdb::catalog::Lookup lookup;
  BodyScope* runs_in = this;
  std::shared_ptr<const sdb::catalog::RunScope> run;
  std::shared_ptr<const sdb::catalog::InstanceDirectory> directory;
  const sdb::catalog::Object* server = nullptr;
  sdb::catalog::SecretsOf secrets = sdb::catalog::SecretsOf::Session;
  bool unchecked = false;
  bool trusted = false;
  bool restricted = false;
  bool trigger_body = false;
  absl::InlinedVector<TableIndex, 1> writes;
  irs::containers::NodeHashMap<const sdb::catalog::Definition*, MacroBodyUse>
    uses;
  irs::containers::FlatHashMap<sdb::catalog::Oid, Value> constants;
  irs::containers::NodeHashMap<sdb::catalog::Oid, BodyScope*> bodies;

  const std::shared_ptr<const sdb::catalog::RunScope>& GetRunScope() const {
    return runs_in->run;
  }
};

struct UnfoldedQuery {
  const sdb::catalog::Object* function = nullptr;
  optional_ptr<BodyScope> scope;
  std::unique_ptr<QueryNode> node;
  std::unique_ptr<SubqueryRef> values;
};

struct NamedText {
  static constexpr uint16_t kFarCall = (1 << ParsedExpression::kScopeBits) - 1;

  std::string text;
  ObjectMark reference;
  uint32_t node = 0;
  uint16_t call = 0;
  bool cast = false;
};

struct RelationInText {
  std::optional<sdb::catalog::Relation> relation;
  optional_ptr<CTEBinding> cte;
};

struct WriteTarget {
  WriteTarget(sdb::catalog::Relation relation,
              std::vector<sdb::connector::RelationColumn> columns,
              ColumnNames names, QualifiedName alias, const SeenRelation& seen,
              uint32_t node);
  WriteTarget(const WriteTarget&) = delete;
  WriteTarget(WriteTarget&&) = default;

  std::optional<uint32_t> Find(std::string_view column) const;
  uint32_t Get(std::string_view column) const;
  const sdb::catalog::TableDefinition* Definition() const;
  bool ServerFills() const { return source && !source->fill; }
  bool HasUnknownDefault(uint32_t column) const;
  bool KeepsGivenType(uint32_t column) const;
  [[noreturn]] void RefuseInsert(uint32_t column) const;
  bool KeepsOwnValue(uint32_t column, InsertOverriding overriding) const;
  [[noreturn]] void RefuseValues(size_t expected, size_t given) const;
  void RequireStoredColumn() const;
  std::vector<uint32_t> Writable() const;
  std::vector<ColumnIndex> RowColumns() const;
  bool IsGenerated(uint32_t column) const {
    return !source && columns[column].generated;
  }
  bool IsStoredGenerated(uint32_t column) const {
    return IsGenerated(column) &&
           columns[column].in_row != sdb::connector::RelationColumn::kNotInRow;
  }

  sdb::catalog::Relation relation;
  std::vector<sdb::connector::RelationColumn> columns;
  ColumnNames names;
  QualifiedName alias;
  irs::containers::FlatHashMap<std::string_view, uint32_t> positions;
  std::vector<uint32_t> rows;
  std::vector<uint32_t> listed;
  std::string_view name;
  const sdb::catalog::SourceKind* source = nullptr;
  RelationChecks checks;
  uint32_t node = 0;
  bool has_stored_generated = false;
};

struct BoundConflictTarget {
  std::vector<uint32_t> columns;
  sdb::search::ConflictTarget form;
};

struct AssignedValues {
  size_t Add(const WriteTarget& target, uint32_t column,
             std::unique_ptr<Expression> value);

  TableIndex projection;
  std::vector<std::unique_ptr<Expression>>& projected;
  std::vector<PhysicalIndex>& columns;
  std::vector<std::unique_ptr<Expression>>& values;
  std::vector<size_t> positions;
};

std::vector<std::unique_ptr<Expression>> TakeShared(
  TableIndex row, TableIndex below,
  std::span<std::unique_ptr<Expression>> values);

using RowIndexes = IndexVector<idx_t, PhysicalIndex>;

//! Which row a name in RETURNING stands for
enum class RowVersion : uint8_t {
  Written,
  Scanned,
  WrittenUnlessDeleted,
  Missing,
};

struct ReturnedRows {
  const QueryNode& node;
  const WriteTarget& target;
  TableIndex index;
  std::vector<ColumnIndex>& columns;
  optional_ptr<const LogicalGet> scan;
  bool joined = false;
};

struct TriggerBase {
  bool old_row = false;
  std::vector<column_t> virtual_columns;
};

struct OpenCTE {
  Identifier name;
  std::reference_wrapper<CTEBindState> state;
};

struct GlobalBinderState {
  BodyScope& AddScope(sdb::catalog::Lookup lookup) {
    return scopes.emplace_back(std::move(lookup));
  }

  bool follows_types = false;
  bool leaves_text_bodies = false;
  BindingMode mode = BindingMode::STANDARD_BINDING;
  uint32_t open_calls = 0;
  idx_t bound_tables = 0;
  idx_t shared_macro_arguments = 0;
  identifier_map_t<BoundMacroArgument> bound_macro_arguments;
  std::vector<MacroParameterReference> macro_parameters;
  idx_t macro_type_probing = 0;
  idx_t relation_references = 0;
  sdb::catalog::PrivilegeCheck relation_check;
  idx_t denied_reference = 0;
  StatementProperties prop;
  std::vector<std::unique_ptr<UsingColumnSet>> using_column_sets;
  optional_ptr<BoundParameterMap> parameters;
  irs::containers::NodeHashMap<sdb::catalog::Oid, std::vector<TriggerEventType>>
    expanded_triggers;
  irs::containers::FlatHashMap<const QueryNode*, TriggerBase> trigger_bases;
  const sdb::catalog::Object* created = nullptr;
  irs::containers::FlatHashMap<TableIndex, const sdb::catalog::Object*>
    bound_views;
  irs::containers::FlatHashMap<TableIndex, OpenCTE> open_ctes;
  std::deque<sdb::catalog::CatalogView> views;
  std::deque<BodyScope> scopes;
  optional_ptr<DefinitionRecorder> recorder;
  std::vector<NamedText> named_texts;
  size_t texts_of_call = 0;
  std::vector<RelationInText> relations_in_texts;
  std::vector<CallSite> calls;
  PlanningReads reads;
};

SeenRelation FullNameOf(const sdb::catalog::CatalogView& view,
                        const sdb::catalog::Relation& relation);
QualifiedName AliasOf(const Identifier& given, const SeenRelation& name,
                      bool temporary);

class Binder : public std::enable_shared_from_this<Binder> {
  friend class ColumnQualifier;
  friend class ExpressionBinder;
  friend class RecursiveDependentJoinPlanner;
  friend class SubqueryPlanner;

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
  irs::containers::FlatHashMap<TableIndex, LogicalOperator*> recursive_ctes;

  BoundStatement Bind(SQLStatement& statement);
  BoundStatement Bind(QueryNode& node) { return BindNode(node); }
  BoundStatement Bind(TableRef& ref);

  sdb::catalog::Lookup& GetLookup() const { return scope->lookup; }
  const sdb::catalog::CatalogView& View() const { return scope->lookup.View(); }
  BodyScope& Scope() const { return *scope; }
  const std::shared_ptr<const sdb::catalog::RunScope>& GetRunScope() const {
    return scope->GetRunScope();
  }
  const sdb::catalog::RoleAccess& CheckAs() const;
  const sdb::catalog::RoleAccess& ActsAs() const {
    return *scope->lookup.ActsAs().privileges;
  }
  const sdb::catalog::RoleAccess& Role() const {
    return *scope->lookup.ActsAs().current_user;
  }

  BodyScope& NewScope(sdb::catalog::Lookup lookup);
  BodyScope& NewBodyScope(sdb::catalog::Lookup lookup);
  BodyScope& ScopeAs(const sdb::catalog::RoleAccess& role);
  BodyScope& ScopeOf(const sdb::catalog::Object& function);
  BodyScope& ScopeOf(const sdb::catalog::Object& body, sdb::catalog::Oid place,
                     const sdb::catalog::Acting& acting,
                     bool restricted = false);
  const sdb::catalog::RoleAccess& OwnerOf(const sdb::catalog::Object& object);
  bool ReadsAsAnother(const BodyScope& body) const {
    return body.lookup.ActsAs().privileges != scope->lookup.ActsAs().privileges;
  }
  bool TakesNames(const sdb::catalog::FunctionDefinition& routine,
                  const BodyScope& body) const {
    return IsMacro(routine) && (&body == scope || &body == scope->runs_in);
  }
  void Enter(BodyScope& body) { scope = &body; }
  [[nodiscard]] auto Inside(BodyScope& body) {
    return absl::Cleanup{
      [this, outer = std::exchange(scope, &body)] { scope = outer; }};
  }
  CallSite GetCallSite() { return {this, scope, outside_body}; }
  [[nodiscard]] auto Inside(const CallSite& site) {
    const CallSite outer{caller, scope, outside_body};
    if (site.binder) {
      if (site.binder != this &&
          site.binder->active_binders.size() <= active_binders.size()) {
        caller = site.binder;
      }
      scope = site.scope;
      outside_body = site.outside_body;
    }
    return absl::Cleanup{[this, outer] {
      caller = outer.binder;
      scope = outer.scope;
      outside_body = outer.outside_body;
    }};
  }
  void EnterTrigger(const sdb::catalog::Object& trigger);
  void EnterDirectory(
    std::shared_ptr<const sdb::catalog::InstanceDirectory> directory);
  void AddBoundView(const sdb::catalog::Object& view);

  void LeaveTextBodies() { global_binder_state->leaves_text_bodies = true; }
  bool LeavesBodyOf(const sdb::catalog::FunctionDefinition& function) const;
  optional_ptr<DefinitionRecorder> GetRecorder() const {
    return global_binder_state->recorder;
  }
  void Record(DefinitionRecorder& recorder) {
    global_binder_state->recorder = recorder;
  }
  void FollowTypes() { global_binder_state->follows_types = true; }
  void Create(const sdb::catalog::Object& object) {
    global_binder_state->created = &object;
  }
  bool IsCreated(const sdb::catalog::Object& object) const {
    const auto* created = global_binder_state->created;
    return created && created->header.oid == object.header.oid;
  }

  [[noreturn]] void RefuseInRemoteView(std::string_view what) const;
  sdb::catalog::PrivilegeCheck CheckRight(const sdb::catalog::RoleAccess& role,
                                          const sdb::catalog::Object& object,
                                          sdb::catalog::AclMode use);
  void Execute(const sdb::catalog::Object& function);
  void Call(const sdb::catalog::Object& routine, uint32_t node);
  RelationChecks NewRelationChecks();
  RelationChecks ReadChecks(const sdb::catalog::Relation& relation,
                            RelationChecks checks);
  RelationChecks ReadChecks(const sdb::catalog::Relation& relation,
                            TableRefUse use, sdb::catalog::AclMode target);
  void Deny(const sdb::catalog::PrivilegeCheck& check,
            const RelationChecks& checks);
  void RequireColumns(const WriteTarget& target, sdb::catalog::AclMode use,
                      std::span<const uint32_t> columns);
  void RequireIndexCalls(
    const WriteTarget& target,
    optional_ptr<const std::vector<PhysicalIndex>> changed);
  void CheckRowRead(const Binding& binding);
  void CheckColumnRead(const Binding& binding, column_t column,
                       const ColumnRefExpression& written);
  void NoteRead(const Binding& binding, column_t column);
  void NoteRead(const Binding& binding, column_t column,
                const ColumnRefExpression& written, uint32_t fields);
  void NotePositions(const Binding& binding, idx_t count);
  void NotePositions(std::span<const ColumnSource> sources, idx_t count);
  void NoteNames(std::span<const Identifier> names);
  void NoteStar(const Binding& binding);
  void NoteStar(const ParsedExpression& star, const LogicalType& value);
  void RecordRelation(uint32_t node, const sdb::catalog::Relation& relation,
                      SeenRelation name,
                      std::span<const sdb::connector::RelationColumn> columns);
  static void ListColumns(
    SeenRelation& seen,
    std::span<const sdb::connector::RelationColumn> columns);
  SortOrder ResolveOrder(const OrderByNode& order) const;
  void CheckPrivileges() { global_binder_state->relation_check.Require(); }

  std::optional<sdb::catalog::Relation> FindRelation(
    const sdb::catalog::Asked& asked) const;
  sdb::catalog::Relation GetRelation(const QualifiedName& name,
                                     const Reference& reference,
                                     const SeenRelation& seen,
                                     QueryLocation location,
                                     const BoundAtClause* at = nullptr) const;
  FoundFunctions FindFunctions(const QualifiedName& name,
                               const Reference& reference,
                               const sdb::catalog::ArgumentNames& arguments,
                               QueryLocation location, bool any_case = true);
  FoundFunctions FindFunctions(const FunctionExpression& call,
                               bool any_case = true);
  const sdb::catalog::Object& GetObject(sdb::catalog::NameSet set,
                                        const QualifiedName& name,
                                        const Reference& reference,
                                        QueryLocation location,
                                        bool any_case = false);
  sdb::catalog::NamedType GetType(const QualifiedName& name,
                                  const Reference& reference,
                                  QueryLocation location,
                                  bool any_case = false);

  const sdb::catalog::Object* FindNamed(sdb::catalog::NameSet set,
                                        std::string_view text,
                                        sdb::catalog::AclMode use);
  const sdb::catalog::Object& GetNamed(sdb::catalog::NameSet set,
                                       std::string_view text,
                                       sdb::catalog::AclMode use);
  std::optional<sdb::catalog::Relation> FindNamedRelation(
    std::string_view text, sdb::catalog::AclMode use,
    const NamedText* constant = nullptr);
  sdb::catalog::Relation GetNamedRelation(std::string_view text,
                                          sdb::catalog::AclMode use,
                                          const NamedText* constant = nullptr);
  void AllowLocation(std::string_view location);
  void AllowFilesOfView(const sdb::catalog::LocalRelation& index,
                        const std::string& files);
  LogicalType GetNamedType(std::string_view text);
  std::unique_ptr<Expression> BindName(std::string_view text,
                                       std::unique_ptr<Expression> cast);

  BoundStatement BindTarget(
    TableRef& ref, TableRefUse use,
    sdb::catalog::AclMode target = sdb::catalog::AclMode::NoRights);

  void NoteText(const ConstantExpression& constant);
  void NoteCaller(ParsedExpression& argument);
  std::unique_ptr<ParsedExpression> KeepBound(
    std::unique_ptr<Expression> value,
    optional_ptr<const ExpressionBinder> owner = nullptr, idx_t depth = 0);
  size_t CountTexts() const noexcept {
    return global_binder_state->named_texts.size();
  }
  void CastTextsAfter(size_t count) {
    auto& texts = global_binder_state->named_texts;
    for (auto i = count; i < texts.size(); ++i) {
      texts[i].cast = true;
    }
  }
  void ForgetTextsAfter(size_t count) {
    auto& texts = global_binder_state->named_texts;
    if (count < texts.size()) {
      texts.erase(texts.begin() + static_cast<ptrdiff_t>(count), texts.end());
    }
  }
  [[nodiscard]] auto TextsOfCall() {
    auto& state = *global_binder_state;
    ++state.open_calls;
    return absl::Cleanup{
      [&state,
       outer = std::exchange(state.texts_of_call, state.named_texts.size())] {
        state.texts_of_call = outer;
        if (--state.open_calls == 0) {
          state.named_texts.clear();
        }
      }};
  }

  void BindLogicalType(LogicalType& type);
  LogicalType BindLogicalType(const TypeExpression& type,
                              bool any_case = false);
  LogicalType BindLogicalType(const ParsedExpression& expression);

  static std::span<const sdb::catalog::ViewColumn> ColumnsOfView(
    ClientContext& context, const sdb::catalog::Object& view);
  BoundStatement BindRemoteView(const sdb::catalog::Object& server,
                                const sdb::catalog::RemoteObject& view,
                                const BoundAtClause* at = nullptr);
  const sdb::catalog::Object* ViewAt(TableIndex index) const;
  BoundStatement BindBody(const sdb::catalog::Object& function,
                          RoutineBody body);
  std::vector<LogicalType> TypesOfView(const sdb::catalog::Object& view);
  BoundStatement BindTrigger(const sdb::catalog::Object& trigger,
                             QueryNode& body, const SeenRelation& rows,
                             uint32_t node);
  std::unique_ptr<TableRef> ReaderFor(const FileRef& file);
  std::vector<PivotColumnEntry> ValuesOfEnum(const PivotRef& ref, idx_t pivot);
  TableBinding& AddRows(const sdb::catalog::Object& relation,
                        std::vector<ColumnIndex>& read);
  std::unique_ptr<Expression> BindDefault(
    const sdb::catalog::Relation& relation, uint32_t column);
  std::unique_ptr<Expression> BindDefault(const sdb::catalog::Object& holder,
                                          const ParsedExpression& value,
                                          const LogicalType& type);

  TableIndex GenerateTableIndex() {
    return TableIndex(global_binder_state->bound_tables++);
  }
  StatementProperties& GetStatementProperties() const {
    return global_binder_state->prop;
  }
  void SetAlwaysRequireRebind() {
    global_binder_state->prop.always_require_rebind = true;
  }
  PlanningReads& Reads() const { return global_binder_state->reads; }
  BindingMode GetBindingMode() const { return global_binder_state->mode; }
  bool IsRoot() const noexcept { return !parent; }
  void SetBindingMode(BindingMode mode) { global_binder_state->mode = mode; }
  optional_ptr<BoundParameterMap> GetParameters() const {
    return global_binder_state->parameters;
  }
  bool TryAssumeResultType() const;
  void SetParameters(BoundParameterMap& parameters) {
    global_binder_state->parameters = parameters;
  }
  void SetInsideSubquery() { inside_subquery = true; }
  bool IsInsideSubquery() const { return inside_subquery; }

  BoundStatement Bind(CopyStatement& stmt, CopyToType copy_to_type);
  BoundStatement BindCopyTo(CopyStatement& stmt, const CopyFunction& function,
                            CopyToType copy_to_type);
  void BindCopyOptions(CopyInfo& info);
  static void AddGenericCopyOptions(
    irs::containers::FlatHashMap<std::string, CopyOption>& options);
  void CheckCopyOptions(
    const irs::containers::FlatHashMap<std::string, CopyOption>& known,
    CopyInfo& info);
  irs::containers::FlatHashMap<std::string, CopyOption> GetFullCopyOptionsList(
    const CopyFunction& function, CopyOptionMode mode);

  //! The tbl of COUNT(tbl.*), or nullptr for any other expression
  static const Identifier* CountedRelation(const ParsedExpression& expr);
  void CountRowOfOuterTable(ParsedExpression& expr);
  std::unique_ptr<ParsedExpression> TryRewriteQualifiedCountStar(
    const ParsedExpression& expr, ExpressionBinder* reader);
  static optional_ptr<LogicalGet> GetPassthroughTableFunctionGet(
    LogicalOperator& op);
  static optional_ptr<ParsedExpression> GetResolvedColumnExpression(
    ParsedExpression& root_expr);
  static void ReplaceStarExpression(
    std::unique_ptr<ParsedExpression>& expr,
    std::unique_ptr<ParsedExpression>& replacement);
  static std::string ReplaceColumnsAlias(std::string_view alias,
                                         std::string_view column_name,
                                         optional_ptr<re2::RE2> regex);

  optional_ptr<CTEBinding> GetCTEBinding(const QualifiedName& name,
                                         bool any_case = false);

  void BeginSubqueryBind(Binder& parent, ExpressionBinder& binder);
  void FinishSubqueryBind() {
    active_binders.clear();
    outside_body = 0;
  }
  void HideScopes() { outside_body = active_binders.size(); }
  void StartBody() {
    cte_barrier = true;
    HideScopes();
  }
  std::span<const std::reference_wrapper<ExpressionBinder>> ScopesOfBody()
    const {
    return std::span{active_binders}.subspan(outside_body);
  }
  bool KnowsFurtherOut(const Identifier& name) const;
  bool KnowsFurtherOut(const ColumnRefExpression& column) const;
  bool KnowsTableFurtherOut(const QualifiedNameView& table) const;
  ExpressionBinder& GetInnermostScope() { return active_binders.back(); }
  bool HasEnclosingScope() const { return !active_binders.empty(); }
  const std::vector<std::reference_wrapper<ExpressionBinder>>&
  GetEnclosingScopes() const {
    return active_binders;
  }
  void PushScope(ExpressionBinder& binder) {
    active_binders.emplace_back(binder);
  }
  void PopScope() { active_binders.pop_back(); }
  std::vector<std::reference_wrapper<ExpressionBinder>> SaveScopesAfter(
    idx_t count);
  void RestoreScopes(
    const std::vector<std::reference_wrapper<ExpressionBinder>>& scopes) {
    active_binders.append_range(scopes);
  }
  void MergeCorrelatedColumns(CorrelatedColumns& other);
  void AddCorrelatedColumn(const CorrelatedColumnInfo& info);

 private:
  struct CTEChain {
    struct Link {
      idx_t position;
      std::reference_wrapper<CTEBinding> binding;
    };

    explicit CTEChain(Binder& root) : root{root} {}

    std::reference_wrapper<Binder> root;
    identifier_map_t<absl::InlinedVector<Link, 1>> bindings;
  };

  Binder(ClientContext& context, std::shared_ptr<Binder> parent,
         BinderType binder_type);

  sdb::catalog::Relation InScope(sdb::catalog::Relation relation) const;
  std::span<const NamedText> KnownTexts() const noexcept {
    const auto& state = *global_binder_state;
    return std::span{state.named_texts}.subspan(state.texts_of_call);
  }
  const NamedText* KnownText(std::string_view text,
                             bool inside_of_constant = false) const;
  sdb::catalog::PrivilegeCheck CheckRight(
    const sdb::catalog::RoleAccess& role, const sdb::catalog::Object& relation,
    std::span<const sdb::catalog::Oid> columns, sdb::catalog::AclMode use);

  void TakeOver(Binder& planned);
  void TakeReads(Binder& planned, std::unique_ptr<LogicalOperator> replaced);

  BoundStatement Bind(SelectStatement& stmt);
  BoundStatement Bind(InsertStatement& stmt);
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
  BoundStatement Bind(SetTransactionStatement& statement);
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
  BoundStatement Bind(LockStatement& stmt);
  BoundStatement Bind(SetConstraintsStatement& stmt);
  BoundStatement Bind(DiscardStatement& stmt);
  BoundStatement Bind(DeallocateStatement& stmt);
  BoundStatement Bind(CheckpointStatement& stmt);
  BoundStatement Bind(ExecuteJobStatement& stmt);

  BoundStatement BindCopyFrom(CopyStatement& stmt,
                              const CopyFunction& function);

  BoundStatement BindNode(QueryNode& node);
  BoundStatement BindMain(QueryNode& node);
  BoundStatement BindWithCTEs(QueryNode& node);
  void OrderWrites(std::span<const BoundCTEData> ctes, size_t first_write,
                   BoundStatement& statement);
  BoundStatement BindNode(SelectNode& node);
  BoundStatement BindNode(SetOperationNode& node);
  BoundStatement BindNode(RecursiveCTENode& node);
  BoundStatement BindNode(InsertQueryNode& node) {
    return BindInsert(node, BindInsertTarget(node));
  }
  BoundStatement BindNode(UpdateQueryNode& node);
  BoundStatement BindNode(DeleteQueryNode& node);
  BoundStatement BindNode(
    MergeQueryNode& node,
    const sdb::search::ConflictTarget* upserted = nullptr);
  BoundStatement BindNode(CopyQueryNode& node);
  BoundStatement BindSelectNode(SelectNode& statement,
                                BoundStatement&& from_table);
  std::vector<bool> NameSelectList(SelectNode& statement,
                                   BoundSelectNode& result);
  void QualifyGroups(SelectNode& statement, BoundSelectNode& result);
  void BindWhere(SelectNode& statement, BoundSelectNode& result);
  void BindGroups(SelectNode& statement, BoundSelectNode& result);
  void BindHaving(SelectNode& statement, BoundSelectNode& result);
  std::vector<BoundColumnReferenceInfo> BindQualify(SelectNode& statement,
                                                    BoundSelectNode& result);
  std::vector<LogicalType> BindSelectList(SelectBinder& select_binder,
                                          SelectNode& statement,
                                          BoundSelectNode& result,
                                          const std::vector<bool>& has_alias);
  BoundCTEData PrepareCTE(const Identifier& ctename,
                          CommonTableExpressionInfo& statement,
                          bool continues_chain);
  BoundStatement FinishCTE(BoundCTEData& bound_cte,
                           BoundStatement&& child_data);
  std::unique_ptr<LogicalOperator> WithOpenCTEs(
    std::unique_ptr<LogicalOperator> plan);
  std::unique_ptr<LogicalOperator> ReadAgain(BoundStatement& rows, bool once);
  void DependOnRows(LogicalOperator& source);
  template<typename Read>
  PlanningRead ReadNow(BoundStatement query, Read&& read) {
    query.plan = WithOpenCTEs(std::move(query.plan));
    return Reads().Next(query.types, [&] { return read(std::move(query)); });
  }

  std::vector<const sdb::catalog::Object*> FiringTriggers(
    const QueryNode& node, const WriteTarget& target);
  std::optional<BoundStatement> TryExpandTriggers(QueryNode& node,
                                                  const WriteTarget& target);
  BoundStatement ExpandTriggers(
    QueryNode& node, const WriteTarget& target,
    std::span<const sdb::catalog::Object* const> triggers);
  BoundStatement ExpandRowTriggers(
    QueryNode& node, const WriteTarget& target,
    std::span<const sdb::catalog::Object* const> triggers);
  BoundStatement BindTriggerChain(SelectNode& chain, QueryNode& write,
                                  TriggerBase base);
  BoundStatement BindRowTrigger(const sdb::catalog::Object& trigger,
                                QueryNode& body, std::unique_ptr<Binding> row,
                                CorrelatedColumns& correlated);

  std::unique_ptr<LogicalOperator> VisitQueryNode(
    BoundQueryNode& node, std::unique_ptr<LogicalOperator> root);
  std::unique_ptr<LogicalOperator> PlanDistinct(
    BoundDistinctModifier& distinct, optional_ptr<BoundOrderModifier> order,
    std::unique_ptr<LogicalOperator> root);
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
                      std::unique_ptr<LogicalOperator>& root,
                      const BoundSelectNode* select = nullptr);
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
  BoundStatement BindSequence(BaseTableRef& ref,
                              sdb::catalog::Relation relation);
  BoundStatement BindBody(const sdb::catalog::Object& view, BodyScope& body,
                          const BoundAtClause* at);
  std::vector<sdb::connector::RelationColumn> OutputOf(
    const sdb::catalog::Object& view, BoundStatement& body);
  BoundStatement AddViewBinding(
    BaseTableRef& ref, sdb::catalog::Relation relation,
    std::vector<sdb::connector::RelationColumn> columns, RelationChecks checks,
    BoundStatement body);
  BoundStatement Bind(FileRef& ref) { return Bind(*ReaderFor(ref)); }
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
    const std::shared_ptr<Binder>& source, PivotRef& ref,
    std::vector<std::unique_ptr<ParsedExpression>> all_columns);
  std::unique_ptr<SelectNode> BindUnpivot(
    Binder& child_binder, PivotRef& expr,
    std::vector<std::unique_ptr<ParsedExpression>> all_columns);
  BoundStatement BindBoundPivot(PivotRef& expr);
  std::vector<PivotColumnEntry> ValuesOfQuery(QueryNode& query);
  std::vector<PivotColumnEntry> ValuesInRows(
    BoundStatement& rows, const std::vector<Identifier>& names,
    const ParsedExpression& value);
  void ExtractUnpivotEntries(Binder& child_binder, PivotColumnEntry& entry,
                             std::vector<UnpivotEntry>& unpivot_entries);

  BoundStatement BindDescribe(ShowRef& ref);
  BoundStatement BindSummarize(ShowRef& ref);

  std::unique_ptr<BoundAtClause> BindAtClause(optional_ptr<AtClause> at_clause);

  UnfoldedQuery UnfoldRoutine(
    TableFunctionRef& ref,
    std::span<const sdb::catalog::Object* const> overloads);
  BoundStatement BindRoutine(
    TableFunctionRef& ref,
    std::span<const sdb::catalog::Object* const> overloads);
  BoundStatement BindScalarInFrom(TableFunctionRef& ref,
                                  const sdb::catalog::Object& function);
  BoundStatement BindTableFunction(TableFunctionRef& ref,
                                   const sdb::catalog::Object& function);
  CallArguments BindArguments(const sdb::catalog::Object& function,
                              std::vector<FunctionArgument>& arguments);
  void FindTablesInTexts(const Value& names, SubqueryRef& tables);
  ShownColumns ColumnsOfCall(const TableFunctionRef& ref, uint32_t node,
                             std::vector<Identifier>& names,
                             std::span<const LogicalType> types,
                             std::span<const sdb::catalog::Oid> oids = {},
                             const virtual_column_map_t& virtual_columns = {});
  BoundStatement BindCall(BoundTableFunction function,
                          const TableFunctionRef& ref,
                          std::vector<Value> parameters,
                          named_argument_map_t named_parameters,
                          std::vector<LogicalType> input_types,
                          std::vector<Identifier> input_names,
                          std::unique_ptr<LogicalOperator>& input_plan);

  BoundLimitNode BindLimitValue(OrderBinder& order_binder,
                                std::unique_ptr<ParsedExpression> limit_val,
                                LimitValueType value_type, bool is_offset);
  void PrepareModifiers(OrderBinder& order_binder, QueryNode& statement,
                        BoundQueryNode& result);
  std::vector<std::unique_ptr<Expression>> BindDistinctColumns(
    TableIndex table_index, std::span<const Identifier> names,
    std::span<const LogicalType> types);
  void BindModifiers(BoundQueryNode& result, TableIndex table_index,
                     const std::vector<Identifier>& names,
                     const std::vector<LogicalType>& sql_types,
                     const SelectBindState& bind_state);
  std::unique_ptr<BoundResultModifier> BindLimit(OrderBinder& order_binder,
                                                 LimitModifier& limit_mod);
  std::unique_ptr<Expression> BindOrderExpression(
    OrderBinder& order_binder, std::unique_ptr<ParsedExpression> expr);
  void MoveCorrelatedExpressions(Binder& other);
  Identifier AliasOrUnnamed(const TableRef& ref);

  void AddUsingBindingSet(std::unique_ptr<UsingColumnSet> set) {
    global_binder_state->using_column_sets.push_back(std::move(set));
  }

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
                                     optional_ptr<re2::RE2> regex);
  void BindWhereStarExpression(std::unique_ptr<ParsedExpression>& expr);
  void NormalizeFilterStarExpression(ParsedExpression& expr);
  void NormalizeFilterStarExpressions(SelectNode& statement);

  WriteTarget TargetOf(const BoundStatement& scan, const TableRef& written,
                       std::string_view verb);
  void NoteWrite(const sdb::catalog::Relation& relation);
  void NoteWritten(const WriteTarget& target, std::span<const uint32_t> columns,
                   std::span<const Identifier> written = {});
  std::unique_ptr<Expression> ReadColumn(const LogicalGet& get,
                                         column_t column);
  void BindRowId(const LogicalGet& get,
                 std::vector<std::unique_ptr<Expression>>& expressions);
  std::vector<idx_t> BindOldRow(
    const WriteTarget& target, const LogicalGet& get,
    std::vector<std::unique_ptr<Expression>>& expressions);
  std::unique_ptr<ParsedExpression> DefaultOf(const WriteTarget& target,
                                              uint32_t column);
  std::unique_ptr<Expression> BindValue(const WriteTarget& target,
                                        uint32_t column,
                                        std::unique_ptr<Expression> given);
  void BindGeneratedColumns(const WriteTarget& target, TableIndex row_index,
                            std::vector<std::unique_ptr<Expression>>& row);
  void BindGeneratedColumns(const WriteTarget& target, const LogicalGet& get,
                            AssignedValues& assigned);
  void EvaluateOnce(LogicalProjection& projection);
  std::unique_ptr<TableBinding> WrittenRows(const QueryNode& node,
                                            const WriteTarget& target,
                                            TableIndex index,
                                            std::vector<ColumnIndex>& columns,
                                            RowVersion version);
  BoundStatement BindReturning(ReturningClause returning,
                               const ReturnedRows& rows);
  void ReturnFrom(std::unique_ptr<LogicalOperator> write,
                  BoundStatement& result);
  static std::vector<std::unique_ptr<Expression>> PassColumns(
    LogicalWrite& write, BoundStatement& result);
  static void ReturnHidden(BoundStatement& result, std::string_view name,
                           const LogicalType& type, ColumnBinding column);
  void ReturnVirtual(const QueryNode& node, const WriteTarget& target,
                     TableIndex index, std::vector<ColumnIndex>& returned,
                     BoundStatement& result);
  BoundStatement CountOf(std::unique_ptr<LogicalOperator> write);

  WriteTarget BindInsertTarget(InsertQueryNode& node);
  BoundStatement BindInsert(InsertQueryNode& node, WriteTarget target);
  static void CheckInsertCount(const WriteTarget& target, size_t expected,
                               size_t given);
  std::vector<uint32_t> BindInsertColumns(const WriteTarget& target,
                                          std::span<const Identifier> names);
  std::vector<uint32_t> ColumnsOfValues(
    const WriteTarget& target, size_t values,
    absl::FunctionRef<bool(size_t value)> is_default);
  static RowIndexes IndexesOf(const WriteTarget& target,
                              std::span<const uint32_t> columns);
  static void OmitServerDefaults(
    const WriteTarget& target, std::span<const uint32_t> columns,
    std::span<const std::vector<std::unique_ptr<ParsedExpression>>> rows,
    RowIndexes& indexes);
  static void Omit(const WriteTarget& target, uint32_t column,
                   RowIndexes& indexes);
  void BindValuesList(ExpressionListRef& values, const WriteTarget& target,
                      InsertOverriding overriding,
                      std::span<const uint32_t> columns, RowIndexes& indexes);
  std::vector<std::unique_ptr<Expression>> BindInsertedRow(
    const WriteTarget& target, const RowIndexes& indexes,
    absl::FunctionRef<std::unique_ptr<Expression>(idx_t)> given,
    std::vector<PhysicalIndex>& columns);
  std::unique_ptr<LogicalOperator> BindInsertedRows(
    const WriteTarget& target, const RowIndexes& indexes,
    std::unique_ptr<LogicalOperator> source,
    std::span<const LogicalType> source_types,
    std::vector<PhysicalIndex>& columns);
  void NoteColumn(const WriteTarget& target, const ColumnRefExpression& written,
                  uint32_t column, uint32_t parts_after);
  BoundConflictTarget BindConflictTarget(const InsertQueryNode& node,
                                         const WriteTarget& target);
  bool BindConflict(InsertQueryNode& node, const WriteTarget& target,
                    std::span<const uint32_t> columns,
                    std::vector<sdb::connector::RelationKey>& arbiters,
                    LogicalInsert& insert);
  std::unique_ptr<MergeQueryNode> MergeOf(
    InsertQueryNode& node, const WriteTarget& target,
    std::vector<sdb::connector::RelationKey> arbiters,
    std::span<const uint32_t> columns, const RowIndexes& indexes,
    std::unique_ptr<TableRef> source);

  void BindAssignments(UpdateSetInfo& set, const WriteTarget& target,
                       const LogicalGet& get,
                       optional_ptr<std::unique_ptr<LogicalOperator>> root,
                       AssignedValues& assigned);
  bool BindUpdatedRow(const WriteTarget& target, const LogicalGet& get,
                      bool whole_row, AssignedValues& assigned);

  void BindMergeUpdate(MergeIntoAction& action, const MergeRows& rows,
                       BoundMergeIntoAction& result);
  void BindMergeInsert(MergeIntoAction& action, const MergeRows& rows,
                       BoundMergeIntoAction& result);
  std::unique_ptr<BoundMergeIntoAction> BindMergeAction(MergeIntoAction& action,
                                                        const MergeRows& rows);
  void PlanMergeValues(MergeValues& values, const MergeRows& rows,
                       std::unique_ptr<LogicalOperator>& root);

  std::shared_ptr<Binder> parent;
  std::shared_ptr<GlobalBinderState> global_binder_state;
  BodyScope* scope;
  Binder* caller = nullptr;
  std::vector<std::reference_wrapper<ExpressionBinder>> active_binders;
  size_t outside_body = 0;
  idx_t from_level = 0;
  bool is_outside_flattened = true;
  bool inside_subquery = false;
  bool allow_procedure_call = false;
  bool cte_barrier = false;
  BinderType binder_type = BinderType::REGULAR_BINDER;
  const sdb::catalog::Object* bound_view = nullptr;
  const BoundAtClause* at_clause = nullptr;
  idx_t unnamed_subquery_index = 1;
  std::shared_ptr<CTEChain> cte_chain;
  idx_t cte_chain_position = 0;
};

}  // namespace duckdb
