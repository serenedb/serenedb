//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry/role_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/common/enums/join_type.hpp"
#include "iresearch/common/enums/merge_action_type.hpp"
#include "iresearch/common/enums/statement_type.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_role_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/role_spec.hpp"
#include "iresearch/parser/tableref/match_recognize_ref.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/qualified_name_set.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/tokens.hpp"
#include "iresearch/planner/bind_context.hpp"
#include "iresearch/planner/bound_statement.hpp"
#include "iresearch/planner/bound_tokens.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/planner/joinside.hpp"
#include "iresearch/planner/bound_constraint.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp"
#include "iresearch/common/enums/copy_option_mode.hpp"
#include "iresearch/common/enums/trigger_type.hpp"

#include <absl/container/flat_hash_map.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>

#include <span>

//! fwd declare
namespace duckdb_re2 {
class RE2;
} // namespace duckdb_re2

namespace duckdb {
class BoundResultModifier;
class BoundSelectNode;
class ClientContext;
class ExpressionBinder;
struct ExternalResourceOptions;
class LimitModifier;
class OrderBinder;
class TableCatalogEntry;
class ViewCatalogEntry;
class TableMacroCatalogEntry;
class MacroCatalogEntry;
class MacroFunction;
class ScalarMacroCatalogEntry;
class UpdateSetInfo;
class LogicalProjection;
class LogicalGet;
class LogicalUpdate;
class CopyQueryNode;
class LogicalVacuum;
struct VacuumInfo;

class ColumnList;
struct DomainInfo;
class ExternalDependency;
class FunctionSignature;
class TableFunction;
class BoundTableFunction;
class TableStorageInfo;
class BoundConstraint;
class AtClause;
class BoundAtClause;

struct CreateInfo;
struct CreateSchemaInfo;
struct CreateTriggerInfo;
struct CreateJobInfo;
struct JobSchedule;
struct JobScheduleInfo;
struct QualifiedName;
struct BoundCreateTableInfo;
struct CommonTableExpressionInfo;
struct BoundParameterMap;
struct BoundPragmaInfo;
struct BoundLimitNode;
struct EntryLookupInfo;
struct PivotColumnEntry;
struct UnpivotEntry;
struct CopyInfo;
struct CopyOption;
struct BoundSetOpChild;
struct BoundCTEData;
enum class CopyToType : uint8_t;
template <class T, class INDEX_TYPE>
class IndexVector;

enum class BindingMode : uint8_t {
	STANDARD_BINDING,
	PREPARE,
	EXTRACT_NAMES,
	EXTRACT_REPLACEMENT_SCANS,
	EXTRACT_QUALIFIED_NAMES
};
enum class BinderType : uint8_t { REGULAR_BINDER, VIEW_BINDER };
enum class TableRefUse : uint8_t { READ, DML_TARGET, UTILITY_TARGET };

struct CorrelatedColumnInfo {
	ColumnBinding binding;
	LogicalType type;
	Identifier name;
	idx_t depth;

	// NOLINTNEXTLINE - work-around bug in clang-tidy
	CorrelatedColumnInfo(ColumnBinding binding, LogicalType type_p, Identifier name_p, idx_t depth)
	    : binding(binding), type(std::move(type_p)), name(std::move(name_p)), depth(depth) {
	}
	explicit CorrelatedColumnInfo(BoundColumnRefExpression &expr)
	    : CorrelatedColumnInfo(expr.Binding(), expr.GetReturnType(), expr.GetName(), expr.Depth()) {
	}

	bool operator==(const CorrelatedColumnInfo &rhs) const {
		return binding == rhs.binding;
	}
};

struct CorrelatedColumns {
private:
	using container_type = std::vector<CorrelatedColumnInfo>;

public:
	CorrelatedColumns() : delim_index(1ULL << 63) {
	}

	void AddColumn(container_type::value_type info) {
		// Add to beginning
		correlated_columns.insert(correlated_columns.begin(), std::move(info));
		delim_index++;
	}
	void AddColumnToBack(container_type::value_type info) {
		// Add to end
		correlated_columns.push_back(std::move(info));
	}

	void SetDelimIndexToZero() {
		delim_index = 0;
	}

	idx_t GetDelimIndex() const {
		return delim_index;
	}

	const container_type::value_type &operator[](const idx_t &index) const {
		return correlated_columns.at(index);
	}

	idx_t size() const { // NOLINT: match stl case
		return correlated_columns.size();
	}

	bool empty() const { // NOLINT: match stl case
		return correlated_columns.empty();
	}

	void clear() { // NOLINT: match stl case
		correlated_columns.clear();
	}

	container_type::iterator begin() { // NOLINT: match stl case
		return correlated_columns.begin();
	}

	container_type::iterator end() { // NOLINT: match stl case
		return correlated_columns.end();
	}

	container_type::const_iterator begin() const { // NOLINT: match stl case
		return correlated_columns.begin();
	}

	container_type::const_iterator end() const { // NOLINT: match stl case
		return correlated_columns.end();
	}

private:
	container_type correlated_columns;
	idx_t delim_index;
};

//! GlobalBinderState is state shared over the ENTIRE query, including subqueries, views, etc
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
	identifier_map_t<MacroParameterUse> parameters;
	bool is_volatile = false;
	bool lambda_body = true;
	bool level_independent = true;
	bool subquery = false;
	optional_ptr<const ParsedExpression> select_item;
};

struct BoundMacroArgument {
	std::unique_ptr<Expression> expression;
	optional_ptr<const ExpressionBinder> owner;
};

struct MacroParameterReference {
	std::unique_ptr<ParsedExpression> argument;
	optional_ptr<const ExpressionBinder> caller;
	idx_t names;
	bool sql_function;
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

struct BodyScope {
	optional_ptr<const RoleAccess> role;
	bool search_path = false;
	bool lifted = false;
};

struct MacroFunctionLookup {
	MacroFunctionKind kind = MacroFunctionKind::OTHER;
	optional_ptr<ScalarMacroCatalogEntry> macro;
};

struct GlobalBinderState {
	//! The count of bound_tables
	idx_t bound_tables = 0;
	irs::containers::NodeHashMap<const MacroFunction *, MacroBodyUse> macro_body_uses;
	irs::containers::NodeHashMap<std::pair<const ScalarMacroCatalogEntry *, const RoleAccess *>, Value> constant_macros;
	irs::containers::NodeHashMap<std::pair<const ScalarMacroCatalogEntry *, const RoleAccess *>, Value> unchecked_constant_macros;
	qualified_name_map_t<MacroFunctionLookup> macro_functions;
	idx_t shared_macro_arguments = 0;
	identifier_map_t<BoundMacroArgument> bound_macro_arguments;
	std::vector<MacroParameterReference> macro_parameters;
	idx_t macro_type_probing = 0;
	idx_t relation_references = 0;
	PrivilegeCheck relation_check;
	idx_t denied_reference = 0;
	//! Statement properties
	StatementProperties prop;
	//! Binding mode
	BindingMode mode = BindingMode::STANDARD_BINDING;
	bool ignore_expression_errors = false;
	//! Table names extracted for BindingMode::EXTRACT_NAMES or BindingMode::EXTRACT_QUALIFIED_NAMES.
	irs::containers::NodeHashSet<std::string> table_names;
	//! Replacement Scans extracted for BindingMode::EXTRACT_REPLACEMENT_SCANS
	identifier_map_t<std::unique_ptr<TableRef>> replacement_scans;
	//! Using column sets
	std::vector<std::unique_ptr<UsingColumnSet>> using_column_sets;
	//! The set of parameter expressions bound by this binder
	optional_ptr<BoundParameterMap> parameters;
	//! Tables whose triggers have already been expanded in this query (recursion detection)
	reference_set_t<TableCatalogEntry> trigger_expanded_tables;
	reference_map_t<QueryNode, std::vector<Identifier>> trigger_bases;
	//! Set during CREATE TRIGGER body validation to detect self-recursive writes
	optional_ptr<TableCatalogEntry> trigger_creation_table;
	//! Name of the trigger being created (for error messages)
	Identifier trigger_creation_name;
};

//! Bind the parsed query tree to the actual columns present in the catalog.
/*!
  The binder is responsible for binding tables and columns to actual physical
  tables and columns in the catalog. In the process, it also resolves types of
  all expressions.
*/
class Binder : public std::enable_shared_from_this<Binder> {
	friend class ColumnQualifier;
	friend class ExpressionBinder;
	friend class RecursiveDependentJoinPlanner;

public:
	DUCKDB_API static std::shared_ptr<Binder> CreateBinder(ClientContext &context, optional_ptr<Binder> parent = nullptr,
	                                                  BinderType binder_type = BinderType::REGULAR_BINDER);
	static std::vector<QualifiedName> TruncateIdentitySequences(ClientContext &context, TableCatalogEntry &table);
	static bool DefaultNamesSequence(const ColumnDefinition &column, const QualifiedName &sequence,
	                                 const IdentifierEquality &equals);
	static Identifier FreeSequenceName(CatalogTransaction transaction, SchemaCatalogEntry &schema,
	                                   const Identifier &table, const Identifier &column);
	static std::string SequenceText(const QualifiedName &name);
	//! Returns the correlated-column scope name for a given event type ("new" for INSERT, "old" for DELETE).
	static std::string RowScopeName(TriggerEventType event_type);

	//! The client context
	ClientContext &context;
	//! The bind context
	BindContext bind_context;
	//! The set of correlated columns bound by this binder (FIXME: this should probably be an unordered_set and not a
	//! vector)
	CorrelatedColumns correlated_columns;
	//! The alias for the currently processing subquery, if it exists
	Identifier alias;
	//! Macro parameter bindings (if any)
	optional_ptr<DummyBinding> macro_binding;

	irs::containers::NodeHashMap<TableIndex, LogicalOperator *> recursive_ctes;

public:
	//! Whether the expression is COUNT(tbl.*)
	static bool IsQualifiedCountStar(const ParsedExpression &expr);
	//! Rewrites COUNT(tbl.*) into a COUNT that skips the rows NULL-extended by an outer join, or returns nullptr
	std::unique_ptr<ParsedExpression> TryRewriteQualifiedCountStar(const ParsedExpression &expr);

public:
	DUCKDB_API BoundStatement Bind(SQLStatement &statement);
	DUCKDB_API BoundStatement BindCopyTo(CopyStatement &stmt, const CopyFunction &function, CopyToType copy_to_type);
	DUCKDB_API BoundStatement Bind(QueryNode &node);
	void BindCopyOptions(CopyInfo &info);
	static void AddGenericCopyOptions(identifier_map_t<CopyOption> &copy_options);
	void CheckCopyOptions(const identifier_map_t<CopyOption> &copy_options, CopyInfo &info);
	identifier_map_t<CopyOption> GetFullCopyOptionsList(const CopyFunction &function, CopyOptionMode mode);

	std::unique_ptr<BoundCreateTableInfo> BindCreateTableInfo(std::unique_ptr<CreateInfo> info);
	std::unique_ptr<BoundCreateTableInfo> BindCreateTableInfo(std::unique_ptr<CreateInfo> info, SchemaCatalogEntry &schema,
	                                                     AlterBindMode bind_mode = AlterBindMode::BIND_ON_ALTER);
	std::unique_ptr<BoundCreateTableInfo> BindCreateTableInfo(std::unique_ptr<CreateInfo> info, SchemaCatalogEntry &schema,
	                                                     std::vector<std::unique_ptr<Expression>> &bound_defaults,
	                                                     AlterBindMode bind_mode = AlterBindMode::BIND_ON_ALTER);
	std::unique_ptr<CreateTypeInfo> BindCreateTypeInfo(std::unique_ptr<CreateInfo> info);
	std::unique_ptr<CreateTypeInfo> BindCreateTypeInfo(std::unique_ptr<CreateInfo> info, SchemaCatalogEntry &schema);
	static std::unique_ptr<BoundCreateTableInfo> BindCreateTableCheckpoint(std::unique_ptr<CreateInfo> info,
	                                                                  SchemaCatalogEntry &schema);

	//! The lone LOGICAL_GET reached through identity projections, or nullptr if `op` is not a bare
	//! table-function passthrough.
	static optional_ptr<LogicalGet> GetPassthroughTableFunctionGet(LogicalOperator &op);

	std::vector<std::unique_ptr<BoundConstraint>> BindConstraints(const std::vector<std::unique_ptr<Constraint>> &constraints,
	                                                    const Identifier &table_name, const ColumnList &columns);
	std::vector<std::unique_ptr<BoundConstraint>> BindConstraints(const TableCatalogEntry &table);
	std::vector<std::unique_ptr<BoundConstraint>> BindNewConstraints(BoundCreateTableInfo &info);
	//! A binder that binds the expressions of a table in this schema
	static std::shared_ptr<Binder> CreateTableBinder(ClientContext &context, const SchemaCatalogEntry &schema,
	                                            optional_ptr<Binder> parent = nullptr);
	//! A copy of a table's expression to bind inside another statement: its names mean there what they mean in
	//! the table
	static std::unique_ptr<ParsedExpression> QualifiedGeneratedExpression(ClientContext &context,
	                                                                 const TableCatalogEntry &table,
	                                                                 const ColumnDefinition &column);
	static std::unique_ptr<ParsedExpression> QualifiedDefaultValue(ClientContext &context, const TableCatalogEntry &table,
	                                                          const ColumnDefinition &column);
	//! Fails when a name in the table's expressions would resolve differently once the table is in the target schema
	static void VerifyMovedTableExpressions(ClientContext &context, TableCatalogEntry &table,
	                                        const SchemaCatalogEntry &target);
	void QualifyUserFunctions(const Catalog &home, ParsedExpression &expression);
	void QualifyUserFunctions(const SchemaCatalogEntry &home, ParsedExpression &expression);
	void QualifyUserFunctions(const SchemaCatalogEntry &home, ColumnDefinition &column);
	void QualifyUserFunctions(const SchemaCatalogEntry &home, CreateTableInfo &info);
	void QualifyUserFunctions(const SchemaCatalogEntry &home, DomainInfo &info);
	void BindDomainInfo(SchemaCatalogEntry &schema, const Identifier &domain_name, DomainInfo &info,
	                    const LogicalType &base_type, LogicalDependencyList &dependencies);
	static std::vector<std::unique_ptr<BoundConstraint>>
	BindDomainConstraints(ClientContext &context, const SchemaCatalogEntry &schema, const Identifier &domain_name,
	                      const DomainInfo &info, const LogicalType &value_type);
	std::unique_ptr<BoundConstraint> BindConstraint(const Constraint &constraint, const Identifier &table,
	                                           const ColumnList &columns);
	std::unique_ptr<BoundConstraint> BindUniqueConstraint(const Constraint &constraint, const Identifier &table,
	                                                 const ColumnList &columns);

	BoundStatement BindAlterAddIndex(BoundStatement &result, CatalogEntry &entry, std::unique_ptr<AlterInfo> alter_info);

	void SetCatalogLookupCallback(catalog_entry_callback_t callback);
	void BindCreateViewInfo(CreateViewInfo &base);
	static void BindView(ClientContext &context, const RoleAccess &lookups, const SelectStatement &stmt,
	                     const Identifier &catalog_name, const Identifier &schema_name,
	                     optional_ptr<LogicalDependencyList> dependencies, optional_ptr<std::vector<NameBinding>> resolved,
	                     bool as_owner, const std::vector<Identifier> &aliases, std::vector<LogicalType> &result_types,
	                     std::vector<Identifier> &result_names);

	void SearchSchema(CreateInfo &info);
	static QualifiedName ResolveCatalog(CatalogEntryRetriever &retriever, const QualifiedName &name,
	                                    bool default_catalog = true);
	//! Resolve the (possibly nested) name of a table into a name that can be looked up in the catalog. Unqualified
	//! names and names with a single schema level keep the (catalog, schema, name) shape so that the search path
	//! applies; a nested schema path yields a fully resolved [catalog, schema path..., name].
	static QualifiedName BindTableName(CatalogEntryRetriever &retriever, const QualifiedName &name);
	static QualifiedName ResolveSchemaName(CatalogEntryRetriever &retriever, const QualifiedName &name);
	//! Register a read of the catalog owning the entry - required when bind data holds a reference to the entry,
	//! so that cached prepared statement plans are invalidated when the catalog changes
	QualifiedName BindTableName(const QualifiedName &name);
	//! Resolve the (possibly nested) name of a CREATE SCHEMA statement into a canonical [catalog, parents..., schema]
	Catalog &BindCreateSchema(CreateSchemaInfo &info);
	SchemaCatalogEntry &BindSchema(CreateInfo &info, AclMode use);
	SchemaCatalogEntry &BindCreateFunctionInfo(CreateInfo &info);
	SchemaCatalogEntry &BindCreateTriggerInfo(CreateTriggerInfo &info);
	SchemaCatalogEntry &BindCreateJobInfo(CreateJobInfo &info);
	void BindJobSchedule(JobSchedule &schedule, std::unique_ptr<JobScheduleInfo> &parsed_schedule);

	std::unique_ptr<BoundPragmaInfo> BindPragma(PragmaInfo &info, QueryErrorContext error_context);

	BoundStatement Bind(TableRef &ref);

	//! Generates an unused index for a table
	TableIndex GenerateTableIndex();

	//! Look up an entry using the qualification carried in the lookup info (which can be a nested schema path)
	optional_ptr<CatalogEntry> GetCatalogEntry(AclMode use, const EntryLookupInfo &lookup_info,
	                                           OnEntryNotFound on_entry_not_found);
	optional_ptr<CatalogEntry> GetBuiltinEntry(const EntryLookupInfo &lookup_info, OnEntryNotFound on_entry_not_found);

	//! Find all candidate common table expression by name; returns empty vector if none exists
	optional_ptr<CTEBinding> GetCTEBinding(const BindingAlias &name,
	                                       optional_ptr<const MacroFunction> function_body = nullptr);

	//! Add the view to the set of currently bound views - used for detecting recursive view definitions
	void AddBoundView(ViewCatalogEntry &view);

	ActingRoles acting;
	bool binds_function_body = false;
	//! The functions whose bodies are being bound as expressions of this binder
	std::vector<optional_ptr<const MacroFunction>> bound_bodies;
	const RoleAccess &CheckAs() const;
	const RoleAccess &ActsAs() const;
	const RoleAccess &Role() const;
	optional_idx BoundRole() const;
	std::shared_ptr<const std::vector<CatalogSearchEntry>> BoundSearchPath() const;
	const RoleAccess &FunctionBodyRole(optional_idx owner, const CatalogEntry &routine);
	void BindAsFunctionBody(const RoleAccess &role);
	void BindUnchecked();
	void BindStoredDefinition();
	void Execute(const CatalogEntry &function);
	void Execute(const MacroCatalogEntry &function, const MacroFunction &overload);
	void RequireIndexCalls(TableCatalogEntry &table, const RelationChecks &checks,
	                       optional_ptr<const std::vector<PhysicalIndex>> changed);
	void RequirePlacement(Catalog &catalog, const CreateInfo &info, optional_ptr<const CatalogEntry> indexed);
	bool OwnsSearchPath(const std::vector<std::string> &config, const Catalog &catalog, optional_idx owner);
	void UseFunctionSearchPath(const std::vector<std::string> &config, const Catalog &catalog,
	                           const CatalogEntryRetriever &caller);
	void BindAsTriggerBody(const TriggerCatalogEntry &trigger);
	BoundStatement BindTarget(TableRef &ref, TableRefUse use, AclMode target = AclMode::NoRights);
	RelationChecks NewRelationChecks();
	RelationChecks ReadChecks(const StandardEntry &relation, RelationChecks checks);
	RelationChecks ReadChecks(const StandardEntry &relation, TableRefUse use, AclMode target);
	void Deny(const PrivilegeCheck &check, const RelationChecks &checks);
	template <class COLUMNS>
	void RequireColumns(const TableCatalogEntry &table, const RelationChecks &checks, AclMode use, COLUMNS &&columns) {
		if (!checks.role || Check(context, *checks.role, table, use)) {
			return;
		}
		bool named = false;
		for (const LogicalIndex column : columns) {
			named = true;
			Deny(Check(context, *checks.role, PrivilegeTarget::Columns(table, {&column, 1}), use), checks);
		}
		if (!named) {
			Deny(Check(context, *checks.role, PrivilegeTarget::Columns(table, {}), use), checks);
		}
	}
	void CheckColumnRead(Binding &binding, const Identifier &column);
	void AdoptPrivilegeChecks(Binder &other);
	void CheckPrivileges();
	optional_ptr<CatalogEntry> BindRoutine(const QualifiedName &name, RoutineReference &routine, AclMode use,
	                                       OnEntryNotFound if_not_found, CatalogType type = CatalogType::MACRO_ENTRY,
	                                       bool every_overload = false, bool named_by_statement = false);
	void BindOwnedBy(const std::vector<Identifier> &path, const Catalog &catalog, const std::vector<Identifier> &schema_path);
	optional_ptr<RoleEntry> BindRole(const RoleSpec &role,
	                                 OnEntryNotFound if_not_found = OnEntryNotFound::THROW_EXCEPTION);
	std::string RoleName(idx_t role);
	static void RequireUserSchema(const SchemaCatalogEntry &schema, const Identifier &name);
	void RequireParentCreate(SchemaCatalogEntry &schema);
	static void RefuseSystemTablespace(const CatalogEntry &entry);
	idx_t CreationOwner(const CreateInfo &info, const Catalog &catalog);
	void RequireReplacedOwner(SchemaCatalogEntry &schema, const CreateInfo &info, const Identifier &name);
	void RequireIndexCreate(StandardEntry &relation, const CreateIndexInfo &info);
	static void OwnDefinedOverloads(CreateInfo &info, idx_t defined);
	void RequireStoredTypes(const CreateInfo &info, Catalog &catalog, idx_t defined = 0);
	void RequireTypeUsage(const LogicalType &type, Catalog &catalog);
	void BindCreateRole(CreateRoleInfo &info);
	void BindAlterRole(AlterRoleInfo &info);
	void BindDropRole(const Identifier &name);
	void BindAlterDatabaseSettings(AlterDatabaseSettingsInfo &info);

	void BeginSubqueryBind(Binder &parent, ExpressionBinder &binder);
	//! The innermost enclosing scope
	ExpressionBinder &GetInnermostScope();
	bool HasEnclosingScope();
	void FinishSubqueryBind();

	//! The scopes enclosing this binder, stored outermost first
	const std::vector<std::reference_wrapper<ExpressionBinder>> &GetEnclosingScopes() const;
	//! Add an enclosing scope that expressions bound by this binder can resolve against
	void PushScope(ExpressionBinder &binder);
	//! Remove the innermost enclosing scope
	void PopScope();
	//! Remove and return the scopes added since the chain had `count` entries
	std::vector<std::reference_wrapper<ExpressionBinder>> SaveScopesAfter(idx_t count);
	//! Restore scopes previously removed by SaveScopesAfter
	void RestoreScopes(const std::vector<std::reference_wrapper<ExpressionBinder>> &scopes);

	void MergeCorrelatedColumns(CorrelatedColumns &other);
	//! Add a correlated column to this binder (if it does not exist)
	void AddCorrelatedColumn(const CorrelatedColumnInfo &info);

	std::unique_ptr<LogicalOperator> BindUpdateSet(LogicalOperator &op, std::unique_ptr<LogicalOperator> root,
	                                          UpdateSetInfo &set_info, TableCatalogEntry &table,
	                                          const RelationChecks &target,
	                                          const std::vector<std::unique_ptr<Expression>> &bound_defaults,
	                                          std::vector<PhysicalIndex> &columns,
	                                          bool prioritize_table_when_binding = false);
	void BindUpdateSet(TableIndex proj_index, std::unique_ptr<LogicalOperator> &root, UpdateSetInfo &set_info,
	                   TableCatalogEntry &table, const RelationChecks &target, std::vector<PhysicalIndex> &columns,
	                   const std::vector<std::unique_ptr<Expression>> &bound_defaults,
	                   std::vector<std::unique_ptr<Expression>> &update_expressions,
	                   std::vector<std::unique_ptr<Expression>> &projection_expressions,
	                   bool prioritize_table_when_binding = false);

	void BindVacuumTable(LogicalVacuum &vacuum);

	static void BindSchemaOrCatalog(ClientContext &context, Identifier &catalog, Identifier &schema);
	static void BindSchemaOrCatalog(ClientContext &context, QualifiedName &qualified_name);
	static void BindSchemaOrCatalog(CatalogEntryRetriever &retriever, QualifiedName &qualified_name);

	void BindLogicalType(LogicalType &type);
	//! Resolve a type expression into a concrete type
	LogicalType BindLogicalType(const ParsedExpression &type_expr);

	optional_ptr<Binding> GetMatchingBinding(const Identifier &table_name, const Identifier &column_name,
	                                         ErrorData &error);
	optional_ptr<Binding> GetMatchingBinding(const Identifier &schema_name, const Identifier &table_name,
	                                         const Identifier &column_name, ErrorData &error);
	optional_ptr<Binding> GetMatchingBinding(const Identifier &catalog_name, const Identifier &schema_name,
	                                         const Identifier &table_name, const Identifier &column_name,
	                                         ErrorData &error);
	//! Look up a binding for a (possibly nested) table qualification
	optional_ptr<Binding> GetMatchingBinding(const BindingAlias &alias, const Identifier &column_name,
	                                         ErrorData &error);

	void SetBindingMode(BindingMode mode);
	BindingMode GetBindingMode();
	void AddTableName(std::string table_name);
	void AddReplacementScan(const Identifier &table_name, std::unique_ptr<TableRef> replacement);
	CatalogEntryRetriever &EntryRetriever() {
		return entry_retriever;
	}
	optional_ptr<BoundParameterMap> GetParameters();
	void SetParameters(BoundParameterMap &parameters);
	//! Returns a ColumnRefExpression after it was resolved (i.e. past the STAR expression/USING clauses)
	static optional_ptr<ParsedExpression> GetResolvedColumnExpression(ParsedExpression &root_expr);

	void SetAlwaysRequireRebind();
	void AdoptStatementProperties(Binder &other);
	void SetInsideSubquery();
	bool IsInsideSubquery() const;

	StatementProperties &GetStatementProperties();
	static void ReplaceStarExpression(std::unique_ptr<ParsedExpression> &expr, std::unique_ptr<ParsedExpression> &replacement);
	static std::string ReplaceColumnsAlias(std::string_view alias, const std::string &column_name,
	                                  optional_ptr<duckdb_re2::RE2> regex);

	std::unique_ptr<LogicalOperator> UnionOperators(std::vector<std::unique_ptr<LogicalOperator>> nodes, idx_t column_count = 1,
	                                           TableIndex table_index = TableIndex());

	void SetSearchPath(const SchemaCatalogEntry &schema);
	void SetBodySearchPath(const Catalog &catalog, const Identifier &schema, bool as_owner);
	static bool BindsBodiesAsOwner(const Catalog &catalog);

	void BindDefaultValue(const ColumnDefinition &column, std::vector<std::unique_ptr<Expression>> &bound_defaults,
	                      const SchemaCatalogEntry &schema);
	std::unique_ptr<ParsedExpression> GetSQLValueFunction(const Identifier &column_name);

private:
	//! The parent binder (if any)
	std::shared_ptr<Binder> parent;
	//! What kind of node we are binding using this binder
	BinderType binder_type = BinderType::REGULAR_BINDER;
	//! Global binder state
	std::shared_ptr<GlobalBinderState> global_binder_state;
	//! Active binders
	std::vector<std::reference_wrapper<ExpressionBinder>> active_binders;
	//! Whether or not outside dependent joins have been planned and flattened
	bool is_outside_flattened = true;
	//! Whether this binder is inside a subquery boundary
	bool inside_subquery = false;
	//! Whether procedure calls are allowed (set by CALL statement binding)
	bool allow_procedure_call = false;
	bool cte_barrier = false;
	//! The functions whose bodies begin at this binder
	std::vector<optional_ptr<const MacroFunction>> function_bodies;
	//! The set of bound views
	reference_set_t<ViewCatalogEntry> bound_views;
	//! Used to retrieve CatalogEntry's
	CatalogEntryRetriever entry_retriever;
	//! Unnamed subquery index
	idx_t unnamed_subquery_index = 1;
	struct CTEChain {
		explicit CTEChain(Binder &root_p) : root(root_p) {
		}
		std::reference_wrapper<Binder> root;
		absl::flat_hash_map<Identifier, absl::InlinedVector<std::pair<idx_t, std::reference_wrapper<CTEBinding>>, 1>,
		                    IdentifierHashFunction, IdentifierEquality>
		    bindings;
	};
	std::shared_ptr<CTEChain> cte_chain;
	idx_t cte_chain_position = 0;

private:
	//! Bind the expressions of generated columns to check for errors
	void BindGeneratedColumns(BoundCreateTableInfo &info, bool creates);
	//! Bind the default values of the columns of a table
	void BindDefaultValues(const ColumnList &columns, std::vector<std::unique_ptr<Expression>> &bound_defaults,
	                       const SchemaCatalogEntry &schema,
	                       const std::function<bool(const ColumnDefinition &)> &evaluated = nullptr);
	void BindDefaultValues(const TableCatalogEntry &table, std::vector<std::unique_ptr<Expression>> &bound_defaults,
	                       const std::function<bool(const ColumnDefinition &)> &evaluated = nullptr);
	//! Bind a limit value (LIMIT or OFFSET)
	BoundLimitNode BindLimitValue(OrderBinder &order_binder, std::unique_ptr<ParsedExpression> limit_val,
	                              LimitValueType value_type, bool is_offset);

	//! Move correlated expressions from the child binder to this binder
	void MoveCorrelatedExpressions(Binder &other);

	//! Tries to bind the table name with replacement scans
	BoundStatement BindWithReplacementScan(ClientContext &context, BaseTableRef &ref);

	BoundStatement Bind(SelectStatement &stmt);
	BoundStatement Bind(InsertStatement &stmt);
	BoundStatement Bind(CopyStatement &stmt, CopyToType copy_to_type);
	BoundStatement Bind(DeleteStatement &stmt);
	BoundStatement Bind(UpdateStatement &stmt);
	BoundStatement Bind(CreateStatement &stmt);
	BoundStatement Bind(DropStatement &stmt);
	BoundStatement Bind(AlterStatement &stmt);
	std::unique_ptr<LogicalOperator> BindAlter(std::unique_ptr<AlterInfo> &info);
	BoundStatement Bind(PrepareStatement &stmt);
	BoundStatement Bind(ExecuteStatement &stmt);
	BoundStatement Bind(TransactionStatement &stmt);
	BoundStatement Bind(PragmaStatement &stmt);
	BoundStatement Bind(ExplainStatement &stmt);
	BoundStatement Bind(VacuumStatement &stmt);
	BoundStatement BindVacuumMaintenance(VacuumStatement &stmt);
	BoundStatement Bind(ReindexStatement &stmt);
	BoundStatement Bind(DiscardStatement &stmt);
	BoundStatement Bind(CheckpointStatement &stmt);
	BoundStatement Bind(ExecuteJobStatement &stmt);
	BoundStatement Bind(CallStatement &stmt);
	BoundStatement Bind(ExportStatement &stmt);
	BoundStatement Bind(SetStatement &stmt);
	BoundStatement Bind(SetVariableStatement &stmt);
	BoundStatement Bind(ResetVariableStatement &stmt);
	BoundStatement Bind(LogicalPlanStatement &stmt);
	BoundStatement Bind(AttachStatement &stmt);
	BoundStatement Bind(DetachStatement &stmt);
	BoundStatement Bind(CopyDatabaseStatement &stmt);
	BoundStatement Bind(MergeIntoStatement &stmt);
	BoundStatement Bind(ConnectStatement &stmt);
	BoundStatement Bind(DisconnectStatement &stmt);
	BoundStatement Bind(ExternalResourceStatement &stmt);
	//! Bind + constant-fold a single EXTERNAL RESOURCE expression (a create param, or the REGISTER handle).
	Value BindExternalResourceValue(std::unique_ptr<ParsedExpression> &expr);
	//! Bind + constant-fold the create params of an EXTERNAL RESOURCE statement or clause.
	void BindExternalResourceParams(case_insensitive_map_t<std::unique_ptr<ParsedExpression>> &parsed_params,
	                                irs::containers::NodeHashMap<std::string, Value> &params);
	//! Bind the `ATTACH/CONNECT TO EXTERNAL RESOURCE ...` clause. Shared by ATTACH and CONNECT.
	void BindExternalResource(ExternalResourceOptions &external_resource);

	//! Resolves the base table for DROP TRIGGER, stamps catalog/schema onto stmt.info,
	//! and registers the catalog modification. IF EXISTS only guards the trigger, not the table.
	void BindDropTrigger(DropInfo &info, StatementProperties &properties);
	bool BindDrop(const DropInfo &info, ObjectReference &object, StatementProperties &properties);
	bool BindDropCatalogLevel(const DropInfo &info, const ObjectReference &object);
	bool BindAlterPermissions(AlterPermissionsInfo &info, StatementProperties &properties);
	void ResolveOwned(AlterOwnedInfo &info);
	void BindRowIdColumns(TableCatalogEntry &table, LogicalGet &get, std::vector<std::unique_ptr<Expression>> &expressions);
	//! Append references to the scanned pre-update (OLD) value of every physical column, in table order, to the
	//! UPDATE child projection (before rowid). Records the input-chunk offset of the OLD block on the update.
	void BindOldRowCapture(TableCatalogEntry &table, LogicalGet &get, LogicalProjection &proj, LogicalUpdate &update);
	//! Build a mapping from storage column index to scan chunk index for RETURNING.
	//! Ensures all physical columns are present in the scan.
	//! return_columns[storage_idx] = scan_chunk_idx
	void BindDeleteReturningColumns(TableCatalogEntry &table, LogicalGet &get, std::vector<idx_t> &return_columns);
	//! Overload for MERGE INTO: also creates projection expressions and maps to projection indices
	//! return_columns[storage_idx] = projection_expr_idx
	void BindDeleteReturningColumns(TableCatalogEntry &table, LogicalGet &get, std::vector<idx_t> &return_columns,
	                                std::vector<std::unique_ptr<Expression>> &projection_expressions,
	                                LogicalOperator &target_binding);
	BoundStatement BindReturning(QueryNode &node, std::vector<std::unique_ptr<ParsedExpression>> returning_list,
	                             TableCatalogEntry &table, const RelationChecks &target, const Identifier &alias,
	                             TableIndex update_table_index, std::unique_ptr<LogicalOperator> child_operator,
	                             virtual_column_map_t virtual_columns = virtual_column_map_t(),
	                             optional_ptr<std::vector<column_t>> bound_virtual_columns = nullptr);

	std::unique_ptr<QueryNode> BindTableMacro(FunctionExpression &function, MacroCatalogEntry &macro_func, idx_t depth,
	                                     optional_ptr<MacroFunction> &definition, BodyScope &scope);

	BoundStatement BindCTE(const Identifier &ctename, CommonTableExpressionInfo &info);

	BoundStatement BindNode(SelectNode &node);
	BoundStatement BindNode(SetOperationNode &node);
	BoundStatement BindNode(RecursiveCTENode &node);
	BoundStatement BindNode(QueryNode &node);
	BoundStatement BindNode(InsertQueryNode &node);
	std::vector<std::reference_wrapper<const TriggerCatalogEntry>> FiringTriggers(TableCatalogEntry &table, TriggerTiming timing,
	                                                            TriggerEventType event_type, TriggerForEach for_each);
	std::unique_ptr<BoundStatement> TryExpandTriggers(QueryNode &node, TableCatalogEntry &table,
	                                             TriggerEventType event_type);
	BoundStatement ExpandTriggers(QueryNode &node, TableCatalogEntry &table,
	                              const std::vector<std::reference_wrapper<const TriggerCatalogEntry>> &before_triggers,
	                              const std::vector<std::reference_wrapper<const TriggerCatalogEntry>> &after_triggers);
	std::unique_ptr<BoundStatement> TryExpandRowTriggers(QueryNode &node,
	                                                std::vector<std::unique_ptr<ParsedExpression>> &returning_list,
	                                                TableCatalogEntry &table, TriggerEventType event_type);
	BoundStatement ExpandRowTriggers(QueryNode &node, std::vector<std::unique_ptr<ParsedExpression>> &returning_list,
	                                 const TableCatalogEntry &table,
	                                 const std::vector<std::reference_wrapper<const TriggerCatalogEntry>> &triggers,
	                                 TriggerEventType event_type);
	BoundStatement BindTriggerChain(QueryNode &chain, QueryNode &base, std::vector<Identifier> old_capture_names);
	//! Registers a row scope binding (named "new" for INSERT, "old" for DELETE) so child binders resolve
	//! NEW.col / OLD.col at depth=1. The returned binder is pushed as an enclosing scope.
	//! The caller must keep it alive until the matching pop_back().
	std::unique_ptr<ExpressionBinder> SetupRowScope(TableIndex table_index, const std::vector<Identifier> &col_names,
	                                           const std::vector<LogicalType> &col_types, const std::string &scope_name);
	BoundStatement BindNode(UpdateQueryNode &node);
	BoundStatement BindNode(DeleteQueryNode &node);
	void VerifyTruncateGroup(DeleteQueryNode &node, TableCatalogEntry &table);
	BoundStatement BindNode(MergeQueryNode &node, bool inserts_checked = false);
	BoundStatement BindNode(CopyQueryNode &node);

	std::unique_ptr<LogicalOperator> VisitQueryNode(BoundQueryNode &node, std::unique_ptr<LogicalOperator> root);
	std::unique_ptr<LogicalOperator> CreatePlan(BoundSelectNode &statement);
	std::unique_ptr<LogicalOperator> PlanLateralAliases(BoundSelectNode &statement, std::unique_ptr<LogicalOperator> root);
	std::unique_ptr<LogicalOperator> CreatePlan(BoundSetOperationNode &node);
	std::unique_ptr<LogicalOperator> CreatePlan(BoundQueryNode &node);

	void BuildUnionByNameInfo(BoundSetOperationNode &result);

	BoundStatement BindJoin(Binder &parent, TableRef &ref);
	BoundStatement Bind(BaseTableRef &ref, TableRefUse use = TableRefUse::READ, AclMode target = AclMode::NoRights);
	BoundStatement Bind(BoundRefWrapper &ref);
	BoundStatement Bind(JoinRef &ref);
	BoundStatement Bind(MatchRecognizeRef &ref);
	//! Rewrites a NEAREST BY join into a lateral join over a top-k subquery and binds the result
	BoundStatement BindNearestJoin(JoinRef &ref);
	BoundStatement Bind(SubqueryRef &ref);
	BoundStatement Bind(TableFunctionRef &ref);
	BoundStatement Bind(EmptyTableRef &ref);
	BoundStatement Bind(ExpressionListRef &ref);
	BoundStatement Bind(ColumnDataRef &ref);
	BoundStatement Bind(PivotRef &expr);
	BoundStatement Bind(ShowRef &ref);

	std::unique_ptr<SelectNode> BindPivot(PivotRef &expr, std::vector<std::unique_ptr<ParsedExpression>> all_columns);
	std::unique_ptr<SelectNode> BindUnpivot(Binder &child_binder, PivotRef &expr,
	                                   std::vector<std::unique_ptr<ParsedExpression>> all_columns);
	BoundStatement BindBoundPivot(PivotRef &expr);
	void ExtractUnpivotEntries(Binder &child_binder, PivotColumnEntry &entry, std::vector<UnpivotEntry> &unpivot_entries);
	void ExtractUnpivotColumnName(ParsedExpression &expr, std::vector<Identifier> &result);

	std::unique_ptr<BoundAtClause> BindAtClause(optional_ptr<AtClause> at_clause);

	bool BindTableFunctionParameters(TableFunctionCatalogEntry &table_function,
	                                 std::vector<std::unique_ptr<ParsedExpression>> &expressions,
	                                 std::vector<std::unique_ptr<Expression>> &positional_arguments,
	                                 std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments,
	                                 BoundStatement &subquery, bool &table_in_out, ErrorData &error);
	void BindTableInTableOutFunction(std::vector<std::unique_ptr<ParsedExpression>> &expressions, BoundStatement &subquery);
	BoundStatement BindTableFunctionInternal(BoundTableFunction &table_function, const TableFunctionRef &ref,
	                                         std::vector<Value> parameters, named_argument_map_t named_parameters,
	                                         std::vector<LogicalType> input_table_types,
	                                         std::vector<Identifier> input_table_names,
	                                         optional_ptr<std::unique_ptr<LogicalOperator>> input_plan);

	std::unique_ptr<LogicalOperator> CreatePlan(BoundJoinRef &ref);

	BoundStatement BindCopyFrom(CopyStatement &stmt, const CopyFunction &function);

	void PrepareModifiers(OrderBinder &order_binder, QueryNode &statement, BoundQueryNode &result);
	void BindModifiers(BoundQueryNode &result, TableIndex table_index, const std::vector<Identifier> &names,
	                   const std::vector<LogicalType> &sql_types, const SelectBindState &bind_state);

	std::unique_ptr<BoundResultModifier> BindLimit(OrderBinder &order_binder, LimitModifier &limit_mod);
	std::unique_ptr<Expression> BindOrderExpression(OrderBinder &order_binder, std::unique_ptr<ParsedExpression> expr);

	std::unique_ptr<LogicalOperator> PlanFilter(std::unique_ptr<Expression> condition, std::unique_ptr<LogicalOperator> root);

	void PlanSubqueries(std::unique_ptr<Expression> &expr, std::unique_ptr<LogicalOperator> &root);
	std::unique_ptr<Expression> PlanSubquery(BoundSubqueryExpression &expr, std::unique_ptr<LogicalOperator> &root);
	std::unique_ptr<LogicalOperator> PlanLateralJoin(std::unique_ptr<LogicalOperator> left, std::unique_ptr<LogicalOperator> right,
	                                            CorrelatedColumns &correlated_columns,
	                                            JoinType join_type = JoinType::INNER,
	                                            std::unique_ptr<Expression> condition = nullptr);

	std::unique_ptr<LogicalOperator> CastLogicalOperatorToTypes(const std::vector<LogicalType> &source_types,
	                                                       const std::vector<LogicalType> &target_types,
	                                                       std::unique_ptr<LogicalOperator> op);

	BindingAlias FindBinding(const Identifier &using_column, const std::string &join_side);
	bool TryFindBinding(const Identifier &using_column, const std::string &join_side, BindingAlias &result);

	void AddUsingBindingSet(std::unique_ptr<UsingColumnSet> set);
	BindingAlias RetrieveUsingBinding(Binder &current_binder, optional_ptr<UsingColumnSet> current_set,
	                                  const Identifier &column_name, const std::string &join_side);

	void ExpandStarExpressions(std::vector<std::unique_ptr<ParsedExpression>> &select_list,
	                           std::vector<std::unique_ptr<ParsedExpression>> &new_select_list);
	void ExpandStarExpression(std::unique_ptr<ParsedExpression> expr, std::vector<std::unique_ptr<ParsedExpression>> &new_select_list);
	StarExpressionType FindStarExpression(std::unique_ptr<ParsedExpression> &expr, StarExpression **star, bool is_root,
	                                      bool in_columns);
	void ReplaceUnpackedStarExpression(std::unique_ptr<ParsedExpression> &expr,
	                                   std::vector<std::unique_ptr<ParsedExpression>> &replacements, StarExpression &star,
	                                   optional_ptr<duckdb_re2::RE2> regex);
	void BindWhereStarExpression(std::unique_ptr<ParsedExpression> &expr);
	void NormalizeFilterStarExpression(ParsedExpression &expr);
	void NormalizeFilterStarExpressions(SelectNode &statement);

	//! If only a schema name is provided (e.g. "a.b") then figure out if "a" is a schema or a catalog name
	void BindSchemaOrCatalog(Identifier &catalog_name, Identifier &schema_name);
	static void BindSchemaOrCatalog(CatalogEntryRetriever &retriever, Identifier &catalog, Identifier &schema);
	//! Resolve the (optional) schema/catalog of a qualified name in-place, overwriting it with the resolved name
	void BindSchemaOrCatalog(QualifiedName &qualified_name);
	Identifier BindCatalog(const Identifier &catalog_name);
	SchemaCatalogEntry &BindCreateSchema(CreateInfo &info);
	idx_t MergeMacroOverloads(CreateInfo &info);

	std::vector<CatalogSearchEntry> GetSearchPath(const Catalog &catalog, const Identifier &schema_name,
	                                         bool default_schema_precedence = false);

	BoundStatement BindSelectNode(SelectNode &statement, BoundStatement from_table);

	std::unique_ptr<LogicalOperator> BindCopyDatabaseSchema(Catalog &source_catalog, const Identifier &target_database_name);
	std::unique_ptr<LogicalOperator> BindCopyDatabaseData(Catalog &source_catalog, const Identifier &target_database_name);

	BoundStatement BindDescribeQuery(ShowRef &ref);
	BoundStatement BindDescribeTable(ShowRef &ref);
	//! Describes a ShowRef target: its query if it has one, otherwise the named table
	BoundStatement BindDescribe(ShowRef &ref);
	BoundStatement BindShow(ShowRef &ref);
	BoundStatement BindShowSetting(const Identifier &setting_name);
	BoundStatement BindSummarize(ShowRef &ref);

	void BindInsertColumnList(TableCatalogEntry &table, std::vector<Identifier> &columns, bool default_values,
	                          std::vector<LogicalIndex> &named_column_map, std::vector<LogicalType> &expected_types,
	                          IndexVector<idx_t, PhysicalIndex> &column_index_map);
	void TryReplaceDefaultExpression(std::unique_ptr<ParsedExpression> &expr, const TableCatalogEntry &table,
	                                 const ColumnDefinition &column);
	//! Unmaps the columns that are DEFAULT in every row, if the server fills them in
	static void OmitRemoteDefaults(const TableCatalogEntry &table, const std::vector<LogicalIndex> &named_column_map,
	                               std::span<const std::vector<std::unique_ptr<ParsedExpression>>> rows,
	                               IndexVector<idx_t, PhysicalIndex> &column_index_map);
	//! Drops the values of the unmapped columns and returns the mapped ones
	static std::vector<PhysicalIndex> EraseOmitted(const IndexVector<idx_t, PhysicalIndex> &column_index_map,
	                                               std::vector<std::unique_ptr<Expression>> &values);
	void ExpandDefaultInValuesList(InsertQueryNode &node, TableCatalogEntry &table,
	                               optional_ptr<ExpressionListRef> values_list,
	                               const std::vector<LogicalIndex> &named_column_map,
	                               IndexVector<idx_t, PhysicalIndex> &column_index_map);

	std::unique_ptr<LogicalOperator> ResolveInputProjection(LogicalInsert &insert,
	                                                   const IndexVector<idx_t, PhysicalIndex> &column_index_map,
	                                                   std::unique_ptr<LogicalOperator> root,
	                                                   const std::vector<LogicalType> &source_types);
	//! Expand a stored generated column's expression into a self-contained parsed expression by inlining every
	//! reference to another generated column, so chains resolve without an ordering pass.
	void ExpandStoredGeneratedExpression(std::unique_ptr<ParsedExpression> &expr, TableCatalogEntry &table);
	//! As above, but `substitute` may also replace a reference with a caller-supplied value (the assigned value
	//! in UPDATE); every other reference is left for the caller to bind.
	void
	ExpandStoredGeneratedExpression(std::unique_ptr<ParsedExpression> &expr, TableCatalogEntry &table,
	                                absl::FunctionRef<std::unique_ptr<ParsedExpression>(const Identifier &name)> substitute);
	//! Fill the stored-generated slots of `column_values` (indexed by physical position; non-generated slots
	//! already filled) by expanding each generated expression and inlining the surrounding value expressions.
	void ComputeStoredGeneratedColumns(TableCatalogEntry &table, std::vector<std::unique_ptr<Expression>> &column_values);

	std::unique_ptr<BoundMergeIntoAction>
	BindMergeAction(LogicalMergeInto &merge_into, TableCatalogEntry &table, LogicalGet &get, TableIndex proj_index,
	                std::vector<std::unique_ptr<Expression>> &expressions, MergeIntoAction &action,
	                const std::vector<BindingAlias> &source_aliases, const std::vector<Identifier> &source_names,
	                const RelationChecks &target, bool inserts_checked);

	std::unique_ptr<MergeIntoStatement> GenerateMergeInto(InsertQueryNode &node, TableCatalogEntry &table,
	                                                 std::unique_ptr<TableRef> source,
	                                                 const IndexVector<idx_t, PhysicalIndex> &column_index_map);

	static void CheckInsertColumnCountMismatch(idx_t expected_columns, idx_t result_columns, bool columns_provided,
	                                           const Identifier &tname);

	BoundCTEData PrepareCTE(const Identifier &ctename, CommonTableExpressionInfo &statement, bool continues_chain);
	BoundStatement FinishCTE(BoundCTEData &bound_cte, BoundStatement child_data);

	std::shared_ptr<Binder> CreateBinderWithSearchPath(const Identifier &catalog_name, const Identifier &schema_name);
	static std::unique_ptr<ParsedExpression> QualifyTableExpression(ClientContext &context, const TableCatalogEntry &table,
	                                                           std::unique_ptr<ParsedExpression> expression);
	static void RerootTableExpressions(ClientContext &context, CreateTableInfo &info, const Identifier &source,
	                                   const Identifier &target);

	bool DebugAggregateStateExportVerify(BoundSelectNode &statement, std::unique_ptr<LogicalOperator> &root);

private:
	Binder(ClientContext &context, std::shared_ptr<Binder> parent, BinderType binder_type);
};

class BinderScope {
public:
	explicit BinderScope(Binder &binder);
	~BinderScope();
	BinderScope(const BinderScope &) = delete;
	BinderScope &operator=(const BinderScope &) = delete;

	void UseFunctionSearchPath(const std::vector<std::string> &config, const Catalog &catalog);

private:
	Binder &binder;
	ActingRoles acting;
	bool binds_function_body;
	const idx_t bound_bodies;
	std::optional<CatalogEntryRetriever> caller_path;
};

} // namespace duckdb
