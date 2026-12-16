#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/role_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/default/default_schemas.hpp"
#include "iresearch/function/scalar_macro_function.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/optimizer/remote_pushdown_optimizer.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"
#include "iresearch/parser/constraints/list.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_data/create_database_info.hpp"
#include "iresearch/parser/parsed_data/create_tablespace_info.hpp"
#include "iresearch/parser/parsed_data/create_foreign_server_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/parser/parsed_data/create_tokenizer_info.hpp"
#include "iresearch/parser/parsed_data/create_trigger_info.hpp"
#include "iresearch/parser/parsed_data/create_secret_info.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/parser/common_table_expression_info.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_query_node.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/planner/expression_binder/select_binder.hpp"
#include "iresearch/planner/operator/logical_create.hpp"
#include "iresearch/planner/operator/logical_create_table.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/common/extension_type_info.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/function/table_macro_function.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/common/sql_identifier.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

static std::unique_ptr<CommonTableExpressionInfo> MakeTriggerValidationCTE(const TableCatalogEntry &table) {
	auto alias_select = std::make_unique<SelectNode>();
	alias_select->select_list.push_back(std::make_unique<StarExpression>());
	auto alias_table_ref = std::make_unique<BaseTableRef>();
	alias_table_ref->SetQualifiedName(table.GetQualifiedName(table.name));
	alias_select->from_table = std::move(alias_table_ref);
	auto alias_cte = std::make_unique<CommonTableExpressionInfo>();
	alias_cte->query_node = std::move(alias_select);
	return alias_cte;
}

static bool NamesCatalog(CatalogEntryRetriever &retriever, std::span<const Identifier> qualification) {
	auto &context = retriever.GetContext();
	auto &schema = qualification.front();
	// schema is specified - but catalog is not
	// try searching for the catalog instead
	auto &db_manager = DatabaseManager::Get(context);
	auto database = db_manager.GetDatabase(context, schema);
	if (!database || !retriever.Shows(*database)) {
		//! No database by that name was found
		return false;
	}
	// we have a database with this name
	// check if there is a schema
	auto &search_path = retriever.GetSearchPath();
	auto catalog_names = search_path.GetCatalogsForSchema(schema);
	if (catalog_names.empty()) {
		// with no default database there is no schema for the name to be ambiguous with
		auto default_database = retriever.DefaultCatalog();
		if (!IsInvalidCatalog(default_database)) {
			catalog_names.emplace_back(std::move(default_database));
		}
	}
	const auto local = qualification.first(std::min<size_t>(qualification.size(), 2));
	for (auto &catalog_name : catalog_names) {
		auto catalog_ptr = Catalog::GetCatalogEntry(retriever, catalog_name);
		if (!catalog_ptr || !catalog_ptr->CheckAmbiguousCatalogOrSchema(context, schema) ||
		    !Catalog::FindSchema(retriever, catalog_name, std::vector<Identifier>(local.begin(), local.end()),
		                         OnEntryNotFound::RETURN_NULL)
		         .schema) {
			continue;
		}
		if (local.size() == 1 && catalog_ptr->Compatibility() == SqlCompatibility::POSTGRES) {
			return false;
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_ALIAS),
		                ERR_MSG("Ambiguous reference to catalog or schema ", SQLQuotedIdentifier::ToString(schema),
		                        " - use a fully qualified path like '", SQLIdentifier::ToString(catalog_name), ".",
		                        SQLIdentifier::ToString(schema), "'"));
	}
	return true;
}

void Binder::BindSchemaOrCatalog(CatalogEntryRetriever &retriever, Identifier &catalog, Identifier &schema) {
	if (schema.empty() || !catalog.empty() || !NamesCatalog(retriever, {&schema, 1})) {
		return;
	}
	catalog = schema;
	schema = Identifier();
}

void Binder::BindSchemaOrCatalog(ClientContext &context, Identifier &catalog, Identifier &schema) {
	CatalogEntryRetriever retriever(context);
	BindSchemaOrCatalog(retriever, catalog, schema);
}

void Binder::BindSchemaOrCatalog(Identifier &catalog, Identifier &schema) {
	BindSchemaOrCatalog(entry_retriever, catalog, schema);
}

void Binder::BindSchemaOrCatalog(CatalogEntryRetriever &retriever, QualifiedName &qualified_name) {
	auto &path = qualified_name.Path();
	if (path.size() == 2 && !path[0].empty() && NamesCatalog(retriever, {path.data(), 1})) {
		qualified_name = QualifiedName(path[0], Identifier(), path[1]);
	}
}

void Binder::BindSchemaOrCatalog(ClientContext &context, QualifiedName &qualified_name) {
	CatalogEntryRetriever retriever(context);
	BindSchemaOrCatalog(retriever, qualified_name);
}

void Binder::BindSchemaOrCatalog(QualifiedName &qualified_name) {
	BindSchemaOrCatalog(entry_retriever, qualified_name);
}

Identifier Binder::BindCatalog(const Identifier &catalog) {
	auto &db_manager = DatabaseManager::Get(context);
	optional_ptr<AttachedDatabase> database = db_manager.GetDatabase(context, catalog);
	if (database) {
		return db_manager.GetDatabase(context, catalog).get()->GetName();
	} else {
		return db_manager.GetDefaultDatabase(context);
	}
}

void Binder::SearchSchema(CreateInfo &info) {
	auto &search_path = ClientData::Get(context).catalog_search_path;
	auto resolved = ResolveCatalog(entry_retriever, info.GetQualifiedName(), false);
	auto &path = resolved.Path();
	Identifier name = path.back();
	Identifier catalog = path.front();
	// the schema components sit between the catalog and the name; skip empty placeholders (e.g. from
	// QualifiedName(catalog, "", name)) so that "no schema given" applies the default schema below
	std::vector<Identifier> schema_path;
	for (idx_t i = 1; i + 1 < path.size(); i++) {
		if (!path[i].empty()) {
			schema_path.push_back(path[i]);
		}
	}

	if (IsInvalidCatalog(catalog) && info.temporary) {
		catalog = Identifier::TempCatalog();
		const bool relation = info.type == CatalogType::TABLE_ENTRY || info.type == CatalogType::VIEW_ENTRY ||
		                      info.type == CatalogType::SEQUENCE_ENTRY;
		if (relation && !schema_path.empty() &&
		    (DefaultSchemaGenerator::IsDefaultSchema(schema_path[0]) ||
		     !entry_retriever.GetSchema(AclMode::NoRights, catalog, schema_path, OnEntryNotFound::RETURN_NULL)) &&
		    entry_retriever.GetSchema(AclMode::NoRights, search_path->ResolveCatalog(schema_path[0]), schema_path,
		                              OnEntryNotFound::RETURN_NULL)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
			                ERR_MSG("cannot create temporary relation in non-temporary schema"));
		}
	}
	if (IsInvalidCatalog(catalog) && schema_path.empty()) {
		// no catalog and no schema given: use the search path default for both
		auto default_entry = search_path->GetResolvedDefault();
		catalog = default_entry.GetCatalog();
		schema_path.push_back(default_entry.GetSchema());
	} else if (schema_path.empty()) {
		// a catalog was given but no schema: use the catalog's default schema
		auto default_schema = search_path->GetDefaultSchema(context, catalog);
		if (!default_schema) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
			                ERR_MSG("Catalog ", SQLQuotedIdentifier::ToString(catalog),
			                        " has no default schema - specify a schema explicitly"));
		}
		schema_path.push_back(*default_schema);
	} else if (IsInvalidCatalog(catalog)) {
		// a schema was given but no catalog: resolve the catalog that holds it
		catalog = search_path->ResolveCatalog(schema_path[0]);
	}
	if (IsInvalidCatalog(catalog)) {
		catalog = DatabaseManager::GetDefaultDatabase(context);
	}
	if (IsInvalidSchema(schema_path.back())) {
		// Empty search_path / no resolvable entry -> PG-style error.
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA), ERR_MSG("no schema has been selected to create in"));
	}
	if (!info.temporary) {
		if (catalog == TEMP_CATALOG) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
			                ERR_MSG("Only TEMPORARY table names can use the \"", TEMP_CATALOG, "\" catalog"));
		}
	} else if (catalog != TEMP_CATALOG) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
		                ERR_MSG("TEMPORARY table names can *only* use the \"", TEMP_CATALOG, "\" catalog"));
	}
	info.SetQualifiedName(
	    QualifiedName::FromCatalogSchema(std::move(catalog), std::move(schema_path), std::move(name)));
}

QualifiedName Binder::ResolveCatalog(CatalogEntryRetriever &retriever, const QualifiedName &name,
                                     bool default_catalog) {
	auto path = name.Path();
	if (path.empty()) {
		return name;
	}
	// split off the trailing name; the remaining components are the qualification to resolve
	Identifier trailing = std::move(path.back());
	path.pop_back();
	Identifier catalog;
	if (!path.empty() && !path[0].empty() && NamesCatalog(retriever, path)) {
		catalog = std::move(path[0]);
		path.erase(path.begin());
	}
	if (default_catalog && IsInvalidCatalog(catalog)) {
		// the leading component (if any) is a schema - resolve the catalog that holds it, else the default database
		catalog = retriever.GetSearchPath().ResolveCatalog(path.empty() ? Identifier() : path[0]);
	}
	path.insert(path.begin(), std::move(catalog));
	return QualifiedName(std::move(path), std::move(trailing));
}

QualifiedName Binder::BindTableName(CatalogEntryRetriever &retriever, const QualifiedName &name) {
	if (name.Path().empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME), ERR_MSG("invalid name syntax"));
	}
	if (name.Path().size() == 1) {
		return name;
	}
	auto resolved = ResolveCatalog(retriever, name, false);
	auto &path = resolved.Path();
	std::vector<Identifier> schema_path(path.begin() + 1, path.end() - 1);
	if (schema_path.size() <= 1) {
		// unqualified, or qualified with a single schema level: keep the (catalog, schema, name) shape so that the
		// regular search-path based lookup applies
		return QualifiedName(path.front(), schema_path.empty() ? Identifier() : schema_path[0], resolved.Name());
	}
	// a nested schema path was given - resolve the catalog holding the outermost schema so that the resulting
	// [catalog, schema path..., name] is fully qualified
	auto catalog = path.front();
	if (IsInvalidCatalog(catalog)) {
		EntryLookupInfo schema_lookup(CatalogType::SCHEMA_ENTRY, QualifiedName(schema_path[0]));
		auto schema = Catalog::FindSchema(retriever, schema_lookup, OnEntryNotFound::RETURN_NULL).schema;
		if (schema) {
			catalog = schema->ParentCatalog().GetName();
		} else {
			catalog = retriever.DefaultCatalog();
		}
	}
	return QualifiedName::FromCatalogSchema(std::move(catalog), std::move(schema_path), resolved.Name());
}

QualifiedName Binder::BindTableName(const QualifiedName &name) {
	return BindTableName(entry_retriever, name);
}

QualifiedName Binder::ResolveSchemaName(CatalogEntryRetriever &retriever, const QualifiedName &name) {
	auto &path = name.Path();
	if (path.size() == 2) {
		return QualifiedName(std::vector<Identifier> {DatabaseManager::GetDefaultDatabase(retriever.GetContext()), path[0]},
		                     Identifier());
	}
	return QualifiedName(ResolveCatalog(retriever, name.Parent()).Path(), Identifier());
}

Catalog &Binder::BindCreateSchema(CreateSchemaInfo &info) {
	if (info.temporary) {
		// unsupported - otherwise the schema silently lands in (and is persisted to) the default catalog
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Temporary schemas are not supported"));
	}
	info.SetQualifiedName(ResolveSchemaName(entry_retriever, info.GetQualifiedName()));

	auto &resolved_catalog = Catalog::GetCatalog(context, info.SchemaCatalog());
	auto supports_create_schema = resolved_catalog.SupportsCreateSchema(info);
	if (supports_create_schema.HasError()) {
		supports_create_schema.Throw();
	}
	return resolved_catalog;
}

SchemaCatalogEntry &Binder::BindSchema(CreateInfo &info, AclMode use) {
	// resolve the target into [catalog, schema_path..., name] and fetch the (possibly nested) schema it lives in
	SearchSchema(info);
	auto &path = info.GetQualifiedName().Path();
	std::vector<Identifier> schema_path(path.begin() + 1, path.end() - 1);
	if (auto catalog = info.temporary ? nullptr : Catalog::GetCatalogEntry(context, path.front())) {
		GetStatementProperties().RegisterDBModify(*catalog, context, DatabaseModificationType::CREATE_CATALOG_ENTRY);
	}
	auto &schema_obj = *entry_retriever.GetSchema(use, path.front(), schema_path, OnEntryNotFound::THROW_EXCEPTION);
	D_ASSERT(schema_obj.type == CatalogType::SCHEMA_ENTRY);
	return schema_obj;
}

void Binder::BindOwnedBy(const std::vector<Identifier> &path, const Catalog &catalog,
                         const std::vector<Identifier> &schema_path) {
	if (path.size() < 2 || catalog.Compatibility() != SqlCompatibility::POSTGRES) {
		return;
	}
	const auto qualification = std::span<const Identifier>(path).first(path.size() - 2);
	const IdentifierEquality equals {catalog.IsCaseSensitive()};
	const bool with_catalog =
	    qualification.size() > schema_path.size() && equals(qualification.front(), catalog.GetName());
	if (!qualification.empty() &&
	    !absl::c_equal(with_catalog ? qualification.subspan(1) : qualification, schema_path, equals)) {
		return;
	}
	auto &table = path[path.size() - 2];
	if (!entry_retriever.GetEntry(AclMode::NoRights,
	                              EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName::FromCatalogSchema(
	                                                                            catalog.GetName(), schema_path, table)),
	                              OnEntryNotFound::RETURN_NULL)) {
		THROW_SQL_ERROR_FROM_DATA(MissingObjectError(CatalogType::TABLE_ENTRY, table));
	}
}

SchemaCatalogEntry &Binder::BindCreateSchema(CreateInfo &info) {
	const bool trigger = info.type == CatalogType::TRIGGER_ENTRY;
	auto &schema = BindSchema(info, trigger ? AclMode::NoRights : AclMode::Create);
	if (schema.catalog.IsSystemCatalog()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("Cannot create entry in system catalog"));
	}
	if (!trigger) {
		RequireReplacedOwner(schema, info, info.GetQualifiedName().Name());
	}
	RequireUserSchema(schema, info.GetQualifiedName().Name());
	if (!CheckAs().IsSystem()) {
		schema.ParentCatalog().AssignOwner(context, info.permissions, ObjectKindOf(info.type).acl_class, &schema,
		                                   CreationOwner(info, schema.ParentCatalog()));
	}
	return schema;
}

void Binder::SetCatalogLookupCallback(catalog_entry_callback_t callback) {
	entry_retriever.SetCallback(std::move(callback));
}

class ViewColumnDependencies : public LogicalOperatorVisitor {
public:
	ViewColumnDependencies(Catalog &catalog, LogicalDependencyList &dependencies)
	    : catalog(catalog), dependencies(dependencies) {
	}

	void VisitOperator(LogicalOperator &op) override {
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = op.Cast<LogicalGet>();
			auto table = get.GetTable();
			if (table && CanDepend(catalog, table->ParentCatalog())) {
				LogicalDependency dependency(*table);
				for (auto &column : get.GetColumnIds()) {
					if (column.IsVirtualColumn()) {
						continue;
					}
					dependency.subdependencies.insert(
					    SubDependency {AlterTableType::REMOVE_COLUMN, table->GetColumn(column.ToLogical()).Name()});
				}
				dependencies.AddDependency(dependency);
			}
		}
		VisitOperatorChildren(op);
	}

private:
	Catalog &catalog;
	LogicalDependencyList &dependencies;
};

namespace {

enum class NameKind : uint8_t { RELATION, FUNCTION, TYPE, SEQUENCE, OTHER };

NameKind KindOf(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
		return NameKind::RELATION;
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
	case CatalogType::TABLE_FUNCTION_ENTRY:
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		return NameKind::FUNCTION;
	case CatalogType::TYPE_ENTRY:
		return NameKind::TYPE;
	case CatalogType::SEQUENCE_ENTRY:
		return NameKind::SEQUENCE;
	default:
		return NameKind::OTHER;
	}
}

class NameQualifier {
public:
	explicit NameQualifier(const std::vector<NameBinding> &resolved) : resolved(resolved) {
	}

	void Visit(QueryNode &node) {
		if (node.type == QueryNodeType::INSERT_QUERY_NODE) {
			Qualify(node.Cast<InsertQueryNode>().qualified_name, NameKind::RELATION, QueryLocation());
		}
		ParsedExpressionIterator::EnumerateQueryNodeChildren(
		    node, [&](std::unique_ptr<ParsedExpression> &child) { Visit(*child); },
		    [&](TableRef &ref) {
			    if (ref.type == TableReferenceType::BASE_TABLE && ref.query_location.IsValid()) {
				    Qualify(ref.Cast<BaseTableRef>().GetQualifiedNameMutable(), NameKind::RELATION, ref.query_location);
			    }
		    });
	}

	void Visit(ParsedExpression &expr) {
		const auto location = expr.GetQueryLocation();
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::SUBQUERY:
			Visit(*expr.Cast<SubqueryExpression>().SubqueryMutable()->node);
			break;
		case ExpressionClass::FUNCTION: {
			auto &function = expr.Cast<FunctionExpression>();
			QualifySequence(function);
			if (location.IsValid()) {
				Qualify(function.GetQualifiedNameMutable(), NameKind::FUNCTION, location);
			}
			break;
		}
		case ExpressionClass::WINDOW:
			if (location.IsValid()) {
				Qualify(expr.Cast<WindowExpression>().GetQualifiedNameMutable(), NameKind::FUNCTION, location);
			}
			break;
		case ExpressionClass::TYPE:
			if (location.IsValid()) {
				Qualify(expr.Cast<TypeExpression>().GetQualifiedNameMutable(), NameKind::TYPE, location);
			}
			break;
		case ExpressionClass::CAST:
			Visit(expr.Cast<CastExpression>().TargetTypeMutable());
			break;
		default:
			break;
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { Visit(child); });
	}

private:
	bool Qualify(QualifiedName &name, NameKind kind, QueryLocation location) {
		if (!name.Catalog().empty() || !name.Schema().empty()) {
			return false;
		}
		optional_ptr<const NameBinding> target;
		for (auto &binding : resolved) {
			if (KindOf(binding.type) != kind || binding.name != name.Name() ||
			    (location.IsValid() && (!binding.location.IsValid() || binding.location.Start() != location.Start()))) {
				continue;
			}
			if (target && (target->catalog != binding.catalog || target->schema_path != binding.schema_path)) {
				return false;
			}
			target = &binding;
		}
		if (!target) {
			return false;
		}
		name = QualifiedName::FromCatalogSchema(target->catalog, target->schema_path, name.Name());
		return true;
	}

	void QualifySequence(FunctionExpression &function) {
		auto &name = function.GetQualifiedName().Name();
		auto &arguments = function.GetArgumentsMutable();
		if ((name != "nextval" && name != "currval" && name != "setval") || arguments.empty()) {
			return;
		}
		auto *argument = &arguments[0].GetExpressionMutable();
		if (*argument && (*argument)->GetExpressionClass() == ExpressionClass::CAST) {
			auto &cast = (*argument)->Cast<CastExpression>();
			if (cast.TargetType().GetQualifiedName().Name() == "regclass") {
				argument = &cast.ChildMutable();
			}
		}
		if (!*argument || (*argument)->GetExpressionClass() != ExpressionClass::CONSTANT) {
			return;
		}
		auto &literal = (*argument)->Cast<ConstantExpression>().GetLiteral();
		if (literal.kind != LiteralKind::STRING) {
			return;
		}
		auto sequence = QualifiedName::Parse(literal.text, IdentifierCaseMode::LOWERCASE);
		if (Qualify(sequence, NameKind::SEQUENCE, QueryLocation())) {
			*argument = ConstantExpression::String(sequence.ToString());
		}
	}

	const std::vector<NameBinding> &resolved;
};

} // namespace

void Binder::BindView(ClientContext &context, const RoleAccess &lookups, const SelectStatement &stmt,
                      const Identifier &catalog_name, const Identifier &schema_name,
                      optional_ptr<LogicalDependencyList> dependencies, optional_ptr<std::vector<NameBinding>> resolved,
                      bool as_owner, const std::vector<Identifier> &aliases, std::vector<LogicalType> &result_types,
                      std::vector<Identifier> &result_names) {
	auto view_binder = Binder::CreateBinder(context);
	view_binder->BindAsFunctionBody(lookups);
	view_binder->BindUnchecked();
	auto &catalog = Catalog::GetCatalog(context, catalog_name);

	if (dependencies) {
		view_binder->SetCatalogLookupCallback([&dependencies, &catalog](CatalogEntry &entry) {
			if (!CanDepend(catalog, entry.ParentCatalog())) {
				return;
			}
			dependencies->AddDependency(entry);
		});
	}

	if (resolved) {
		if (view_binder->OwnsSearchPath({}, catalog, optional_idx())) {
			view_binder->UseFunctionSearchPath({}, catalog, view_binder->entry_retriever);
		}
		view_binder->entry_retriever.RecordBindings(catalog.GetName(), *resolved);
	} else {
		view_binder->SetBodySearchPath(catalog, schema_name, as_owner);
	}

	auto copy = stmt.Copy();
	auto query_node = view_binder->Bind(*copy);
	const bool views_depend_on_columns = catalog.Compatibility() == SqlCompatibility::POSTGRES;
	if (dependencies && views_depend_on_columns) {
		ViewColumnDependencies(catalog, *dependencies).VisitOperator(*query_node.plan);
	}
	if (aliases.size() > query_node.names.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("More VIEW aliases than columns in query result"));
	}
	result_types = query_node.types;
	result_names = query_node.names;
	QueryResult::DeduplicateColumns(result_names);
}

void Binder::BindCreateViewInfo(CreateViewInfo &base) {
	auto &catalog = Catalog::GetCatalog(context, base.GetQualifiedName().Catalog());
	// references to the view's own catalog are resolved through the view's search path anyway - drop the qualifier so
	// the view keeps working when the database is attached under a different alias
	if (base.query && !base.GetQualifiedName().Catalog().empty()) {
		RemotePushdownOptimizer::StripCatalogName(*base.query, CatalogQualifier(context, catalog));
	}
	if (base.binding_mode == CreateViewBindingMode::SKIP_BINDING) {
		return;
	}
	// DML statements (INSERT/UPDATE/DELETE) are not allowed as CTE bodies inside a view,
	// because the DML would execute every time the view is queried.
	for (auto &kv : base.query->node->cte_map.map) {
		auto &cte = *kv.second;
		if (!cte.query_node) {
			continue;
		}
		auto t = cte.query_node->type;
		if (t == QueryNodeType::INSERT_QUERY_NODE || t == QueryNodeType::UPDATE_QUERY_NODE ||
		    t == QueryNodeType::DELETE_QUERY_NODE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("DML statements (INSERT/UPDATE/DELETE) are not allowed as CTE bodies inside a VIEW"));
		}
		if (t == QueryNodeType::COPY_QUERY_NODE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("COPY statements are not allowed as CTE bodies inside a VIEW"));
		}
	}
	optional_ptr<LogicalDependencyList> dependencies;
	if (Settings::Get<EnableViewDependenciesSetting>(context)) {
		dependencies = base.dependencies;
	}
	const bool qualify = BindsBodiesAsOwner(catalog);
	std::vector<NameBinding> resolved;
	BindView(context, CheckAs(), *base.query, base.GetQualifiedName().Catalog(), base.GetQualifiedName().Schema(),
	         dependencies, qualify ? &resolved : nullptr, false, base.aliases, base.types, base.names);
	if (!qualify) {
		return;
	}
	SDB_IF_FAILURE("view_unqualified_names") {
		return;
	}
	NameQualifier(resolved).Visit(*base.query->node);
}

idx_t Binder::MergeMacroOverloads(CreateInfo &info) {
	SearchSchema(info);
	auto &catalog = Catalog::GetCatalog(context, info.GetQualifiedName().Catalog());
	const bool merge_overloads = catalog.Compatibility() == SqlCompatibility::POSTGRES;
	if (!merge_overloads || info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		return 0;
	}
	EntryLookupInfo lookup(info.type, info.GetQualifiedName());
	auto existing = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
	if (!existing || existing->type != info.type) {
		return 0;
	}
	auto &macro_info = info.Cast<CreateMacroInfo>();
	for (auto &function : macro_info.macros) {
		for (auto &type : function->types) {
			if (type.id() == LogicalTypeId::UNBOUND) {
				BindLogicalType(type);
			}
		}
	}
	const auto defined = macro_info.macros.size();
	const bool replace = info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT;
	auto &existing_macro = existing->Cast<MacroCatalogEntry>();
	for (auto &overload : existing_macro.macros) {
		const bool redefined = absl::c_any_of(macro_info.macros, [&](const std::unique_ptr<MacroFunction> &function) {
			return function->HasParameterTypes(overload->ParameterTypes());
		});
		if (!redefined) {
			macro_info.macros.push_back(overload->Copy());
		} else if (!replace) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_FUNCTION),
			                ERR_MSG("function \"", macro_info.GetFunctionName().GetIdentifierName(),
			                        "\" already exists with same argument types"));
		} else {
			Check<AclMode::Own>(context, CheckAs(), existing_macro.OverloadTarget(*overload)).Require();
		}
	}
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	return defined;
}

SchemaCatalogEntry &Binder::BindCreateFunctionInfo(CreateInfo &info) {
	//! Set to identify exact matches in macro overloads
	struct VectorOfLogicalTypeHash {
		std::size_t operator()(const std::vector<LogicalType> &k) const {
			auto hash = std::hash<size_t>()(k.size());
			for (auto &type : k) {
				hash = CombineHash(hash, type.Hash());
			}
			return hash;
		}
	};

	struct VectorOfLogicalTypeEquality {
		bool operator()(const std::vector<LogicalType> &a, const std::vector<LogicalType> &b) const {
			if (a.size() != b.size()) {
				return false;
			}
			for (idx_t i = 0; i < a.size(); i++) {
				if (a[i] != b[i]) {
					return false;
				}
			}
			return true;
		}
	};

	using vector_of_logical_type_set_t =
	    irs::containers::NodeHashSet<std::vector<LogicalType>, VectorOfLogicalTypeHash, VectorOfLogicalTypeEquality>;

	// Bind the catalog/schema
	SearchSchema(info);
	auto &catalog = Catalog::GetCatalog(context, info.GetQualifiedName().Catalog());

	// try to bind each of the included functions
	vector_of_logical_type_set_t type_overloads;
	auto &base = info.Cast<CreateMacroInfo>();
	auto creator = std::make_unique<BinderScope>(*this);
	BindUnchecked();
	for (auto &function : base.macros) {
		Settings::ResolveCurrentValues(context, function->config);
		BinderScope body(*this);
		if (OwnsSearchPath(function->config, catalog,
		                   function->security_definer ? optional_idx(Role().role) : optional_idx())) {
			body.UseFunctionSearchPath(function->config, catalog);
		}

		if (info.type == CatalogType::MACRO_ENTRY) {
			auto &scalar_function = function->Cast<ScalarMacroFunction>();
			if (scalar_function.expression->HasParameter()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("Parameter expressions within macro's are not supported!"));
			}
		} else {
			D_ASSERT(info.type == CatalogType::TABLE_MACRO_ENTRY);
			auto &table_function = function->Cast<TableMacroFunction>();
			ParsedExpressionIterator::EnumerateQueryNodeChildren(
			    *table_function.query_node, [](std::unique_ptr<ParsedExpression> &child) {
				    if (child->HasParameter()) {
					    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                    ERR_MSG("Parameter expressions within macro's are not supported!"));
				    }
			    });
		}

		// Constant-fold all default parameter expressions
		identifier_map_t<Value> default_values;
		identifier_set_t integer_literal_defaults;
		for (auto &it : function->default_parameters) {
			auto &param_name = it.first;
			auto &param_expr = it.second;

			if (param_expr->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
				auto value = param_expr->Cast<ConstantExpression>().GetLiteral().ToValue();
				if (value.type().IsIntegral() && !value.IsNull()) {
					integer_literal_defaults.insert(param_name);
				}
				default_values[param_name] = std::move(value);
				continue;
			}

			ConstantBinder binder(*this, context,
			                      absl::StrCat("Default value for parameter ",
			                                   SQLQuotedIdentifier::ToString(param_name)),
			                      ERRCODE_UNDEFINED_COLUMN);
			auto default_expr = param_expr->Copy();
			auto bound_default = binder.Bind(default_expr);
			if (!bound_default->IsFoldable()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
				                ERR_MSG("Default value '", param_expr->ToString(), "' for parameter ",
				                        SQLQuotedIdentifier::ToString(param_name), " is not a constant expression."));
			}

			auto default_val = ExpressionExecutor::EvaluateScalar(context, *bound_default);

			// Save this back as a constant expression
			if (!TypeVisitor::Contains(default_val.type(), [](const LogicalType &type) { return type.HasAlias(); })) {
				auto const_expr = ConstantExpression::FromValue(default_val);
				const_expr->SetAlias(param_name);
				it.second = std::move(const_expr);
			}
			default_values[param_name] = std::move(default_val);
		}

		auto &dependencies = base.dependencies;
		const auto should_create_dependencies = Settings::Get<EnableMacroDependenciesSetting>(context);
		const auto binder_callback = [&dependencies, &catalog](CatalogEntry &entry) {
			if (!CanDepend(catalog, entry.ParentCatalog())) {
				return;
			}
			// Register any catalog entry required to bind the macro function
			dependencies.AddDependency(entry);
		};
		if (should_create_dependencies) {
			SetCatalogLookupCallback(binder_callback);
		}

		// Resolve any user type arguments
		for (idx_t param_idx = 0; param_idx < function->types.size(); param_idx++) {
			auto &type = function->types[param_idx];
			if (type.id() == LogicalTypeId::UNKNOWN) {
				continue;
			}
			if (type.id() == LogicalTypeId::UNBOUND) {
				BindLogicalType(type);
			}
			const auto &param_name = function->parameters[param_idx]->Cast<ColumnRefExpression>().GetColumnName();
			auto it = default_values.find(param_name);
			if (it != default_values.end()) {
				auto &value = it->second;
				auto val_type = value.type();
				if (integer_literal_defaults.find(param_name) != integer_literal_defaults.end()) {
					val_type = LogicalType::INTEGER_LITERAL(value);
				}
				if (CastFunctionSet::ImplicitCastCost(context, val_type, type) < 0) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
					                ERR_MSG("Default value '", function->default_parameters[param_name]->ToString(),
					                        "' for parameter ", SQLQuotedIdentifier::ToString(param_name),
					                        " cannot be implicitly cast to '", type.ToString(),
					                        "'. Please add an explicit type cast."));
				}
			}
		}

		std::vector<LogicalType> dummy_types;
		std::vector<Identifier> dummy_names;
		// positional parameters
		for (idx_t param_idx = 0; param_idx < function->parameters.size(); param_idx++) {
			dummy_types.emplace_back(function->types.empty() ? LogicalType::UNKNOWN : function->types[param_idx]);
			dummy_names.emplace_back(function->parameters[param_idx]->Cast<ColumnRefExpression>().GetColumnName());
		}

		if (!type_overloads.insert(dummy_types).second) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_FUNCTION),
			                ERR_MSG("Ambiguity in macro overloads - macro ", base.GetFunctionName().GetIdentifierName(),
			                        "() has multiple definitions with the same parameters"));
		}

		auto this_macro_binding =
		    std::make_unique<DummyBinding>(dummy_types, dummy_names, base.GetFunctionName().GetIdentifierName());
		macro_binding = this_macro_binding.get();
		std::vector<std::unique_ptr<ParsedExpression>> parameter_references;
		for (auto &name : dummy_names) {
			parameter_references.push_back(
			    bind_context.CreateColumnReference(this_macro_binding->GetBindingAlias(), name));
		}
		this_macro_binding->arguments = &parameter_references;
		ExpressionBinder parameter_binder(*this, context);
		parameter_binder.macro_binding = this_macro_binding.get();
		MacroCall call {nullptr, {}};
		auto reference_parameters = [&](std::unique_ptr<ParsedExpression> &expr, bool in_query) {
			std::vector<identifier_set_t> lambda_params;
			parameter_binder.ReplaceMacroParameters(expr, lambda_params, call, in_query);
		};

		// bind it to verify the function was defined correctly
		ErrorData error;
		auto types_compatible = [&](const LogicalType &actual, const LogicalType &expected) -> bool {
			GetCastFunctionInput input(context);
			return !MacroFunction::ResultNeedsCast(actual, expected) ||
			       !CastFunctionSet::Get(context).GetCastFunction(actual, expected, input).IsNullCast();
		};
		for (auto &return_type : function->return_types) {
			BindLogicalType(return_type);
			return_type = MacroFunction::WithoutTypmod(return_type, context);
		}
		if (info.type == CatalogType::MACRO_ENTRY) {
			BoundSelectNode sel_node;
			SelectBinder binder(*this, context, sel_node);
			if (should_create_dependencies) {
				binder.SetCatalogLookupCallback(binder_callback);
			}

			// create a copy of the expression because we do not want to alter the original
			auto expression = function->Cast<ScalarMacroFunction>().expression->Copy();
			reference_parameters(expression, false);
			ExpressionBinder::QualifyColumnNames(*this, expression);
			try {
				auto &ret_types = function->return_types;
				if (ret_types.size() == 1 && MacroFunction::IsVoid(ret_types[0])) {
					auto &void_function = function->Cast<ScalarMacroFunction>();
					if (void_function.query_body) {
						auto &statement = void_function.expression->Cast<SubqueryExpression>().SubqueryMutable();
						auto body = std::make_unique<SelectStatement>();
						body->node = std::move(statement->node);
						const Identifier body_alias("0_void_body");
						std::vector<std::unique_ptr<ParsedExpression>> row;
						row.push_back(std::make_unique<ColumnRefExpression>(body_alias));
						std::vector<std::unique_ptr<ParsedExpression>> row_hash;
						row_hash.push_back(std::make_unique<FunctionExpression>(Identifier("hash"), std::move(row)));
						auto no_rows = std::make_unique<OperatorExpression>(
						    ExpressionType::OPERATOR_IS_NULL,
						    std::make_unique<FunctionExpression>(Identifier("max"), std::move(row_hash)));
						auto rows_read = std::make_unique<CaseExpression>();
						rows_read->CaseChecksMutable().push_back(CaseCheck {
						    std::move(no_rows), std::make_unique<CastExpression>(ret_types[0], ConstantExpression::Null())});
						rows_read->ElseMutable() = std::make_unique<CastExpression>(ret_types[0], ConstantExpression::Null());
						auto result = std::make_unique<SelectNode>();
						result->select_list.push_back(std::move(rows_read));
						result->from_table = std::make_unique<SubqueryRef>(std::move(body), body_alias);
						statement->node = std::move(result);
					} else {
						void_function.expression = std::make_unique<CastExpression>(ret_types[0], ConstantExpression::Null());
					}
					expression = void_function.expression->Copy();
					reference_parameters(expression, false);
				}
				auto &scalar_function = function->Cast<ScalarMacroFunction>();
				if (binder.InlineSqlFunctionBody(scalar_function)) {
					expression = scalar_function.expression->Copy();
					reference_parameters(expression, false);
					ExpressionBinder::QualifyColumnNames(*this, expression);
				}
				bool query_validated = false;
				// Scalar RETURNS with BEGIN ATOMIC/AS $$ SELECT $$ body was
				// converted to ScalarMacroFunction wrapping a SubqueryExpression.
				// Validate the inner SELECT against the declared RETURNS type by
				// binding it as a query node first (yields clean PG-style errors
				// instead of DuckDB's generic subquery errors).
				if (!ret_types.empty() && expression->GetExpressionClass() == ExpressionClass::SUBQUERY) {
					auto &sub_expr = expression->Cast<SubqueryExpression>();
					if (sub_expr.Subquery() && sub_expr.Subquery()->node) {
						query_validated = true;
						auto dummy_binder = CreateBinder(context, this);
						if (should_create_dependencies) {
							dummy_binder->SetCatalogLookupCallback(binder_callback);
						}
						auto query_node = sub_expr.Subquery()->node->Copy();
						ParsedExpressionIterator::EnumerateQueryNodeChildren(
						    *query_node, [&dummy_binder](std::unique_ptr<ParsedExpression> &child) {
							    ExpressionBinder::QualifyColumnNames(*dummy_binder, child);
						    });
						if (ret_types.size() > 1 && function->Cast<ScalarMacroFunction>().query_body) {
							auto &record = query_node->Cast<SelectNode>().from_table->Cast<SubqueryRef>();
							auto body = record.subquery->node->Copy();
							const auto columns = CreateBinder(context, this)->Bind(*body).types.size();
							if (columns != ret_types.size()) {
								THROW_SQL_ERROR(
								    ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
								    ERR_MSG("return type mismatch in function declared to return record"),
								    ERR_DETAIL("Final statement returns too ", columns > ret_types.size() ? "many" : "few",
								               " columns."));
							}
						}
						auto bound = dummy_binder->Bind(*query_node);
						const auto resolved = function->ResultType();
						const bool is_void_return = MacroFunction::IsVoid(resolved);
						if (!is_void_return) {
							if (!bound.types.empty() && !types_compatible(bound.types[0], resolved)) {
								THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
								                ERR_MSG("return type mismatch in function declared to return ",
								                        absl::AsciiStrToLower(resolved.ToString())),
								                ERR_DETAIL("Actual return type is ",
								                           absl::AsciiStrToLower(bound.types[0].ToString()), "."));
							}
							if (bound.types.size() != 1) {
								THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
								                ERR_MSG("return type mismatch in function declared to return ",
								                        absl::AsciiStrToLower(resolved.ToString())),
								                ERR_DETAIL("Final statement must return exactly one column."));
							}
						}
					}
				}

				if (!query_validated) {
					auto bind_result = binder.Bind(expression, 0, false);
					if (bind_result.HasError()) {
						error = std::move(bind_result.error);
						error.Throw();
					}
					// Validate scalar RETURN expr (non-subquery body).
					if (!ret_types.empty()) {
						const auto resolved = function->ResultType();
						auto &actual = bind_result.expression->GetReturnType();
						if (!types_compatible(actual, resolved)) {
							THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
							                ERR_MSG("return type mismatch in function declared to return ",
							                        absl::AsciiStrToLower(resolved.ToString())),
							                ERR_DETAIL("Actual return type is ", absl::AsciiStrToLower(actual.ToString()), "."));
						}
					}
				}
			} catch (const std::exception &ex) {
				error = ErrorData(ex);
			}
		} else {
			D_ASSERT(info.type == CatalogType::TABLE_MACRO_ENTRY);
			auto dummy_binder = CreateBinder(context, this);
			if (should_create_dependencies) {
				dummy_binder->SetCatalogLookupCallback(binder_callback);
			}

			// create a copy of the query node because we do not want to alter the original
			auto query_node = function->Cast<TableMacroFunction>().query_node->Copy();
			ParsedExpressionIterator::EnumerateQueryNodeChildren(
			    *query_node, [&dummy_binder, &reference_parameters](std::unique_ptr<ParsedExpression> &child) {
				    reference_parameters(child, true);
				    ExpressionBinder::QualifyColumnNames(*dummy_binder, child);
			    });
			try {
				auto &declared = function->return_types;
				auto bound = dummy_binder->Bind(*query_node);
				if (should_create_dependencies && catalog.Compatibility() == SqlCompatibility::POSTGRES) {
					ViewColumnDependencies(catalog, dependencies).VisitOperator(*bound.plan);
				}

				// Validate declared return types against actual query output.
				if (!declared.empty() && bound.types.size() > 0) {
					// is_scalar: RETURNS <type> (single scalar return, stored as TABLE_MACRO)
					bool is_scalar = declared.size() == 1 && info.type == CatalogType::TABLE_MACRO_ENTRY;
					bool is_table = declared.size() > 1 || (declared.size() == 1 && !is_scalar);

					// PG-compat: RETURNS VOID accepts any body shape (PG discards the
					// result and emits a single NULL row).
					const bool is_void_return = is_scalar && MacroFunction::IsVoid(declared[0]);
					// PG checks per-column types first (up to min columns),
					// then reports column count mismatch.
					const auto check_count = MinValue(bound.types.size(), declared.size());
					if (is_scalar && !is_void_return) {
						if (check_count >= 1 && !types_compatible(bound.types[0], declared[0])) {
							THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
							                ERR_MSG("return type mismatch in function declared to return ",
							                        absl::AsciiStrToLower(declared[0].ToString())),
							                ERR_DETAIL("Actual return type is ",
							                           absl::AsciiStrToLower(bound.types[0].ToString()), "."));
						}
						if (bound.types.size() != 1) {
							THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
							                ERR_MSG("return type mismatch in function declared to return ",
							                        absl::AsciiStrToLower(declared[0].ToString())),
							                ERR_DETAIL("Final statement must return exactly one column."));
						}
					} else if (is_table) {
						for (idx_t i = 0; i < check_count; i++) {
							if (!types_compatible(bound.types[i], declared[i])) {
								THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
								                ERR_MSG("return type mismatch in function declared to return record"),
								                ERR_DETAIL("Final statement returns ",
								                           absl::AsciiStrToLower(bound.types[i].ToString()), " instead of ",
								                           absl::AsciiStrToLower(declared[i].ToString()), " at column ", i + 1,
								                           "."));
							}
						}
						if (bound.types.size() > declared.size()) {
							THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
							                ERR_MSG("return type mismatch in function declared to return record"),
							                ERR_DETAIL("Final statement returns too many columns."));
						}
						if (bound.types.size() < declared.size()) {
							THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
							                ERR_MSG("return type mismatch in function declared to return record"),
							                ERR_DETAIL("Final statement returns too few columns."));
						}
					}
				}
			} catch (const std::exception &ex) {
				error = ErrorData(ex);
			}
		}

		// if we cannot resolve parameters we postpone binding until the macro function is used
		if (error.HasError() && error.Code() != ERRCODE_INDETERMINATE_DATATYPE) {
			error.Throw();
		}
		if (error.HasError() && should_create_dependencies) {
			for (idx_t param_idx = 0; param_idx < parameter_references.size(); param_idx++) {
				if (dummy_types[param_idx].id() == LogicalTypeId::UNKNOWN) {
					parameter_references[param_idx] = ConstantExpression::Null();
				}
			}
			auto call_binder = CreateBinder(context, this);
			call_binder->SetCatalogLookupCallback(binder_callback);
			global_binder_state->ignore_expression_errors = true;
			try {
				if (info.type == CatalogType::MACRO_ENTRY) {
					auto expression = function->Cast<ScalarMacroFunction>().expression->Copy();
					reference_parameters(expression, false);
					BoundSelectNode sel_node;
					SelectBinder(*call_binder, context, sel_node).Bind(expression, 0, false);
				} else {
					auto query_node = function->Cast<TableMacroFunction>().query_node->Copy();
					ParsedExpressionIterator::EnumerateQueryNodeChildren(
					    *query_node, [&](std::unique_ptr<ParsedExpression> &child) { reference_parameters(child, false); });
					call_binder->Bind(*query_node);
				}
			} catch (const std::exception &) { // NOLINT(bugprone-empty-catch)
			}
			global_binder_state->ignore_expression_errors = false;
		}
	}
	creator.reset();

	return BindCreateSchema(info);
}

LogicalType Binder::BindLogicalType(const ParsedExpression &type_expr) {
	ConstantBinder binder(*this, context, "Type binding");
	auto copy = type_expr.Copy();
	auto expr = binder.Bind(copy);

	if (!expr->IsFoldable()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Type expression is not constant"),
		                CURSOR_POS(type_expr.GetQueryLocation()));
	}

	if (expr->GetReturnType() != LogicalTypeId::TYPE) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
		                ERR_MSG("Expected a type returning expression, but got expression of type '",
		                        expr->GetReturnType().ToString(), "'"),
		                CURSOR_POS(type_expr.GetQueryLocation()));
	}

	// Shortcut for constant expressions
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		auto &const_expr = expr->Cast<BoundConstantExpression>();
		return TypeValue::GetType(const_expr.GetValue());
	}

	// Else, evaluate the type expression
	auto type_value = ExpressionExecutor::EvaluateScalar(context, *expr);
	D_ASSERT(type_value.type().id() == LogicalTypeId::TYPE);
	return TypeValue::GetType(type_value);
}

void Binder::BindLogicalType(LogicalType &type) {
	// Check if we need to bind this type at all
	if (!TypeVisitor::Contains(type, LogicalTypeId::UNBOUND)) {
		return;
	}

	// Replace all unbound types within the type
	//   Normally, the unbound type is the root type, but it can also be nested within other types if we e.g.
	//   alter-table and change a struct field.
	type = TypeVisitor::VisitReplace(type, [&](const LogicalType &ty) {
		if (ty.id() == LogicalTypeId::UNBOUND) {
			auto &type_expr = UnboundType::GetTypeExpression(ty);
			return BindLogicalType(*type_expr);
		}

		return ty;
	});
}

bool BoundBodyContainsTrigger(const LogicalOperator &op);

SchemaCatalogEntry &Binder::BindCreateTriggerInfo(CreateTriggerInfo &create_trigger_info) {
	if (create_trigger_info.temporary) {
		// unsupported - a trigger is temporary iff its base table is (see below)
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Temporary triggers are not supported"));
	}
	// Resolve the base table first — triggers inherit catalog/schema from their table (like Postgres).
	TableDescription table_description(create_trigger_info.base_table->GetQualifiedName());
	auto table_ref = std::make_unique<BaseTableRef>(table_description);
	auto bound_table = BindTarget(*table_ref, TableRefUse::UTILITY_TARGET, AclMode::Trigger);
	if (bound_table.plan->type != LogicalOperatorType::LOGICAL_GET) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("CREATE TRIGGER requires a base table, not a view or subquery"));
	}
	auto &get = bound_table.plan->Cast<LogicalGet>();
	auto table_ptr = get.GetTable();
	if (!table_ptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("CREATE TRIGGER requires a base table"));
	}
	auto &table = *table_ptr;
	// Dropping the trigger's own table must not require CASCADE. If the trigger body also references this table,
	// the body-reference dependency below merges in ALTER-blocking flags.
	create_trigger_info.dependencies.AddDependency(table, DependencyDependentFlags());

	// Trigger inherits the catalog and the (possibly nested) schema from the base table
	create_trigger_info.SetQualifiedName(table.GetQualifiedName(create_trigger_info.GetQualifiedName().Name()));
	// ... and its temporariness, so that a trigger on a temporary table lands in the temp catalog
	create_trigger_info.temporary = table.temporary;

	auto &schema = BindCreateSchema(create_trigger_info);
	auto &catalog = Catalog::GetCatalog(context, create_trigger_info.GetQualifiedName().Catalog());

	if (create_trigger_info.timing == TriggerTiming::INSTEAD_OF) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("INSTEAD OF triggers are not yet supported"));
	}

	// Validate UPDATE OF columns exist
	if (create_trigger_info.event_type == TriggerEventType::UPDATE_EVENT && !create_trigger_info.columns.empty()) {
		for (const auto &col_name : create_trigger_info.columns) {
			if (!table.ColumnExists(col_name)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
				                ERR_MSG("Column ", SQLQuotedIdentifier::ToString(col_name), " does not exist in table ",
				                        SQLQuotedIdentifier::ToString(table.name)));
			}
		}
	}
	if (create_trigger_info.for_each == TriggerForEach::ROW &&
	    (!create_trigger_info.referencing_new_table.empty() || !create_trigger_info.referencing_old_table.empty())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("REFERENCING is not valid for FOR EACH ROW triggers"));
	}
	if (create_trigger_info.for_each == TriggerForEach::ROW && create_trigger_info.timing != TriggerTiming::AFTER) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("BEFORE FOR EACH ROW triggers are not yet supported"));
	}
	if (create_trigger_info.for_each == TriggerForEach::ROW &&
	    create_trigger_info.event_type == TriggerEventType::UPDATE_EVENT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("UPDATE FOR EACH ROW triggers are not yet supported"));
	}
	if ((!create_trigger_info.referencing_new_table.empty() || !create_trigger_info.referencing_old_table.empty()) &&
	    create_trigger_info.timing != TriggerTiming::AFTER) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
		                ERR_MSG("Transition tables can only be specified for AFTER triggers"));
	}
	if ((!create_trigger_info.referencing_new_table.empty() || !create_trigger_info.referencing_old_table.empty()) &&
	    !create_trigger_info.columns.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("UPDATE OF is not valid with transition tables"));
	}
	if (!create_trigger_info.referencing_old_table.empty()) {
		if (create_trigger_info.event_type == TriggerEventType::INSERT_EVENT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
			                ERR_MSG("REFERENCING OLD TABLE AS is not valid for AFTER INSERT triggers"));
		}
	}
	if (!create_trigger_info.referencing_new_table.empty() &&
	    create_trigger_info.event_type == TriggerEventType::DELETE_EVENT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
		                ERR_MSG("REFERENCING NEW TABLE AS is not valid for AFTER DELETE triggers"));
	}

	auto opposite_for_each =
	    create_trigger_info.for_each == TriggerForEach::ROW ? TriggerForEach::STATEMENT : TriggerForEach::ROW;
	// Statement and row triggers use separate expansion paths that don't compose, so reject mixing them per event.
	// CREATE OR REPLACE that targets the same-named trigger is allowed: that trigger is atomically replaced,
	// so the final catalog contains only the new one and there is no mixing.
	auto conflicting = table.GetTriggersForEvent(table.ParentCatalog().GetCatalogTransaction(context),
	                                             create_trigger_info.event_type, opposite_for_each);
	bool is_replace = create_trigger_info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT;
	auto has_real_conflict = absl::c_any_of(conflicting, [&](std::reference_wrapper<const TriggerCatalogEntry> t) {
		return !(is_replace && t.get().name == create_trigger_info.GetTriggerName());
	});
	if (has_real_conflict) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		    ERR_MSG("Mixing FOR EACH STATEMENT and FOR EACH ROW triggers on the same table is not yet supported"));
	}

	// Validate the trigger body using an isolated binder (own GlobalBinderState).
	// Set up trigger_expanded_tables to match runtime behavior.
	// Set up trigger_creation_table to detect recursive triggers during the validation.
	auto validation_binder = Binder::CreateBinder(context);
	validation_binder->BindUnchecked();
	validation_binder->acting.trigger_body = true;
	if (validation_binder->OwnsSearchPath({}, catalog, optional_idx())) {
		validation_binder->UseFunctionSearchPath({}, catalog, validation_binder->entry_retriever);
	}
	validation_binder->global_binder_state->trigger_expanded_tables.insert(table);
	validation_binder->global_binder_state->trigger_creation_table = &table;
	validation_binder->global_binder_state->trigger_creation_name = create_trigger_info.GetTriggerName();
	// Track every catalog entry resolved while binding the trigger body as a dependency, so an ALTER that could
	// invalidate the body is blocked, and DROP of a table/view/function referenced by the body is blocked too -
	// except for the trigger's own base table, which can never outlive it regardless of what the body reads.
	validation_binder->SetCatalogLookupCallback([&create_trigger_info, &catalog, &table](CatalogEntry &entry) {
		if (&catalog != &entry.ParentCatalog()) {
			if (entry.internal) {
				return;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Trigger ", SQLQuotedIdentifier::ToString(create_trigger_info.GetTriggerName()),
			                        " cannot reference ", SQLQuotedIdentifier::ToString(entry.name),
			                        " from a different catalog (",
			                        SQLQuotedIdentifier::ToString(entry.ParentCatalog().GetName()), ")"));
		}
		DependencyDependentFlags flags;
		flags.SetAlterBlocking();
		if (&entry != &table) {
			flags.SetBlocking();
		}
		create_trigger_info.dependencies.AddDependency(entry, flags);
	});
	const bool qualify = BindsBodiesAsOwner(catalog);
	std::vector<NameBinding> resolved;
	if (qualify) {
		validation_binder->entry_retriever.RecordBindings(catalog.GetName(), resolved);
	}
	auto body_copy = create_trigger_info.trigger_action->Copy();

	for (const auto &alias : {create_trigger_info.referencing_new_table, create_trigger_info.referencing_old_table}) {
		if (!alias.empty() && body_copy->cte_map.map.find(alias) == body_copy->cte_map.map.end()) {
			body_copy->cte_map.map[alias] = MakeTriggerValidationCTE(table);
		}
	}
	// For FOR EACH ROW: register NEW (INSERT) or OLD (DELETE) as a generic binding so that scope resolution can
	// resolve NEW.col / OLD.col references.
	std::unique_ptr<ExpressionBinder> row_scope_binder;
	if (create_trigger_info.for_each == TriggerForEach::ROW) {
		if (table.HasGeneratedColumns()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("FOR EACH ROW triggers on tables with generated columns are not yet supported"));
		}
		if (create_trigger_info.trigger_action->type == QueryNodeType::UPDATE_QUERY_NODE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("UPDATE trigger bodies in FOR EACH ROW triggers are not yet supported"));
		}
		std::vector<Identifier> col_names;
		std::vector<LogicalType> col_types;
		for (auto &col : table.GetColumns().Physical()) {
			col_names.push_back(col.GetName());
			col_types.push_back(col.GetType());
		}
		auto new_idx = validation_binder->GenerateTableIndex();
		auto scope_name = Binder::RowScopeName(create_trigger_info.event_type);
		row_scope_binder = validation_binder->SetupRowScope(new_idx, col_names, col_types, scope_name);
	}
	if (row_scope_binder) {
		auto body_binder = Binder::CreateBinder(context, validation_binder.get());
		auto bound_body = body_binder->Bind(*body_copy);
		validation_binder->PopScope();
		if (body_binder->correlated_columns.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("FOR EACH ROW trigger ",
			                        SQLQuotedIdentifier::ToString(create_trigger_info.GetTriggerName()), " on table ",
			                        SQLQuotedIdentifier::ToString(table.name),
			                        " must reference at least one NEW or OLD column in the trigger body (use FOR EACH "
			                        "STATEMENT if row data is not needed)"));
		}
		if (BoundBodyContainsTrigger(*bound_body.plan)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("FOR EACH ROW trigger ",
			                        SQLQuotedIdentifier::ToString(create_trigger_info.GetTriggerName()), " on table ",
			                        SQLQuotedIdentifier::ToString(table.name),
			                        " writes to a table that has its own FOR EACH ROW trigger (cascading row triggers "
			                        "are not yet supported)"));
		}
	} else {
		validation_binder->Bind(*body_copy);
	}
	if (qualify) {
		SDB_IF_FAILURE("trigger_unqualified_names") {
			return schema;
		}
		NameQualifier(resolved).Visit(*create_trigger_info.trigger_action);
	}
	return schema;
}

BoundStatement Binder::Bind(CreateStatement &stmt) {
	BoundStatement result;
	result.names = {"Count"};
	result.types = {LogicalType::BIGINT};

	auto catalog_type = stmt.info->type;
	auto return_type = StatementReturnType::NOTHING;
	auto &properties = GetStatementProperties();
	switch (catalog_type) {
	case CatalogType::SCHEMA_ENTRY: {
		auto &info = stmt.info->Cast<CreateSchemaInfo>();
		optional_ptr<RoleEntry> authorization;
		if (!info.authorization.empty()) {
			authorization = BindRole(info.authorization);
			if (info.authorization.type != RoleSpecType::NAME) {
				auto path = info.GetQualifiedName().Path();
				if (path.size() == 2 && path[0].empty()) {
					path[0] = authorization->name;
					info.SetQualifiedName(QualifiedName::FromPath(std::move(path)));
				}
				info.authorization = RoleSpec(authorization->name);
			}
		}
		auto &catalog = BindCreateSchema(info);
		auto &role = CheckAs();
		auto database = entry_retriever.GetEntry(
		    AclMode::Create, EntryLookupInfo(CatalogType::DATABASE_ENTRY, QualifiedName(info.SchemaCatalog())),
		    OnEntryNotFound::RETURN_NULL);
		if (!database && !role.IsSystem()) {
			const StatementNaming naming {"database", {&info.SchemaCatalog(), 1}};
			Check<AclMode::Create>(context, role, PrivilegeTarget(CatalogType::DATABASE_ENTRY, Permissions()))
			    .Require(&naming);
		}
		if (info.IsNested()) {
			auto parents = info.ParentSchemas();
			if (!entry_retriever.GetSchema(AclMode::NoRights, info.SchemaCatalog(), {parents[0]},
			                               OnEntryNotFound::RETURN_NULL)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
				                ERR_MSG(SQLQuotedIdentifier::ToString(parents[0]), " is not a catalog or schema"));
			}
			RequireUserSchema(*entry_retriever.GetSchema(AclMode::Create, info.SchemaCatalog(), parents,
			                                             OnEntryNotFound::THROW_EXCEPTION),
			                  info.SchemaName());
		}
		if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
			if (auto existing = catalog.GetSchema(
			        NoCheck, context, EntryLookupInfo(CatalogType::SCHEMA_ENTRY, info.GetQualifiedName().Parent()),
			        OnEntryNotFound::RETURN_NULL)) {
				Check<AclMode::Own>(context, role, *existing).Require();
			}
		}
		if (!role.IsSystem()) {
			if (authorization) {
				Check<AclMode::SetRole>(
				    context, context.security.AccessIn(role, info.SchemaCatalog().GetIdentifierName()), *authorization)
				    .Require();
			}
			catalog.AssignOwner(context, info.permissions, CatalogType::SCHEMA_ENTRY, nullptr,
			                    authorization ? authorization->oid : CreationOwner(info, catalog));
		}
		properties.RegisterDBModify(catalog, context, DatabaseModificationType::CREATE_CATALOG_ENTRY);
		result.plan = std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_SCHEMA, std::move(stmt.info));
		break;
	}
	case CatalogType::VIEW_ENTRY: {
		auto &base = stmt.info->Cast<CreateViewInfo>();
		// bind the schema
		auto &schema = BindCreateSchema(*stmt.info);
		const bool replace_alters_entry = schema.catalog.Compatibility() == SqlCompatibility::POSTGRES;
		if (replace_alters_entry && stmt.info->on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
			stmt.info->on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
		}
		const bool binds_on_create = schema.catalog.Compatibility() == SqlCompatibility::POSTGRES;
		if (binds_on_create && base.binding_mode == CreateViewBindingMode::SKIP_BINDING) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("unrecognized parameter \"defer_binding\""));
		}
		if (stmt.info->on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			CatalogTransaction transaction(schema.ParentCatalog(), context);
			if (schema.GetNameHolder(transaction, CatalogType::VIEW_ENTRY, base.GetViewName())) {
				// IF NOT EXISTS and the name is taken - avoid binding
				base.binding_mode = CreateViewBindingMode::SKIP_BINDING;
			}
		}
		BindCreateViewInfo(base);
		RequireStoredTypes(base, schema.ParentCatalog());
		result.plan = std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_VIEW, std::move(stmt.info), &schema);
		break;
	}
	case CatalogType::SEQUENCE_ENTRY: {
		auto &schema = BindCreateSchema(*stmt.info);
		auto &sequence = stmt.info->Cast<CreateSequenceInfo>();
		if (!sequence.serial) {
			auto schema_path = schema.GetParentSchemaPath();
			schema_path.push_back(schema.name);
			BindOwnedBy(sequence.owned_by, schema.ParentCatalog(), schema_path);
		}
		result.plan =
		    std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_SEQUENCE, std::move(stmt.info), &schema);
		break;
	}
	case CatalogType::TABLE_MACRO_ENTRY:
	case CatalogType::MACRO_ENTRY: {
		const auto defined = MergeMacroOverloads(*stmt.info);
		auto &schema = BindCreateFunctionInfo(*stmt.info);
		RequireStoredTypes(*stmt.info, schema.ParentCatalog(), defined);
		OwnDefinedOverloads(*stmt.info, defined);
		result.plan =
		    std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_MACRO, std::move(stmt.info), &schema);
		break;
	}
	case CatalogType::INDEX_ENTRY: {
		auto &create_index_info = stmt.info->Cast<CreateIndexInfo>();
		if (create_index_info.temporary) {
			// unsupported - an index is temporary iff the table it is created on is (see below)
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Temporary indexes are not supported"));
		}

		// Plan the table scan - the table lives in the same (possibly nested) schema as the index.
		TableDescription table_description(create_index_info.GetQualifiedName().WithName(create_index_info.table));
		auto table_ref = std::make_unique<BaseTableRef>(table_description);
		auto bound_table = BindTarget(*table_ref, TableRefUse::UTILITY_TARGET, AclMode::Own);
		auto plan = std::move(bound_table.plan);
		// Tables go through the LOGICAL_GET; otherwise resolve a view and let its catalog decide.
		optional_ptr<TableCatalogEntry> table_ptr;
		if (plan->type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = plan->Cast<LogicalGet>();
			table_ptr = get.GetTable();
		}
		if (table_ptr) {
			// CREATE INDEX is dispatched on table.catalog (below). A facade
			// catalog delegates the scan to a storage table in another catalog;
			// dispatching on that scanned table would build the index in the
			// store catalog and skip the owning catalog's index routing. Resolve
			// the named entry so dispatch lands on the catalog that owns it.
			EntryLookupInfo table_lookup(
			    CatalogType::TABLE_ENTRY,
			    BindTableName(create_index_info.GetQualifiedName().WithName(create_index_info.table)));
			auto resolved = EntryRetriever().GetEntry(AclMode::NoRights, table_lookup, OnEntryNotFound::RETURN_NULL);
			if (resolved) {
				table_ptr = resolved->type == CatalogType::TABLE_ENTRY ? &resolved->Cast<TableCatalogEntry>() : nullptr;
			} else if (table_ptr->name != create_index_info.table) {
				table_ptr = nullptr;
			}
		}
		if (table_ptr) {
			auto &table = *table_ptr;
			RequireIndexCreate(table, create_index_info);
			if (table.temporary) {
				stmt.info->temporary = true;
			}
			properties.RegisterDBModify(table.catalog, context, DatabaseModificationType::CREATE_INDEX);
			result.plan = table.catalog.BindCreateIndex(*this, stmt, table, std::move(plan));
		} else {
			EntryLookupInfo view_lookup(
			    CatalogType::VIEW_ENTRY,
			    BindTableName(create_index_info.GetQualifiedName().WithName(create_index_info.table)));
			auto &view = EntryRetriever().GetEntry(AclMode::NoRights, view_lookup)->Cast<ViewCatalogEntry>();
			RequireIndexCreate(view, create_index_info);
			properties.RegisterDBModify(view.catalog, context, DatabaseModificationType::CREATE_INDEX);
			result.plan = view.catalog.BindCreateViewIndex(*this, stmt, view, std::move(plan));
		}
		break;
	}
	case CatalogType::TABLE_ENTRY: {
		// Skip real catalog/schema resolution in EXTRACT_NAMES or EXTRACT_QUALIFIED_NAMES mode
		if (GetBindingMode() == BindingMode::EXTRACT_NAMES ||
		    GetBindingMode() == BindingMode::EXTRACT_QUALIFIED_NAMES) {
			auto &create_info = stmt.info->Cast<CreateTableInfo>();
			if (GetBindingMode() == BindingMode::EXTRACT_QUALIFIED_NAMES) {
				AddTableName(create_info.GetQualifiedName().ToString());
			} else {
				AddTableName(create_info.GetQualifiedName().Name().GetIdentifierName());
			}
			if (create_info.query) {
				auto query_obj = Bind(*create_info.query);
				result.plan = std::move(query_obj.plan);
			}
			break;
		}
		auto &create_info = stmt.info->Cast<CreateTableInfo>();
		auto &table_schema = BindCreateSchema(create_info);
		auto &table_catalog = table_schema.ParentCatalog();
		if (table_catalog.Compatibility() == SqlCompatibility::POSTGRES) {
			QualifyUserFunctions(table_schema, create_info);
		}
		auto bound_info = BindCreateTableInfo(std::move(stmt.info), table_schema, AlterBindMode::BIND_ON_CREATE);
		RequireStoredTypes(bound_info->Base(), bound_info->schema.ParentCatalog());
		auto &base = bound_info->Base();
		if (base.on_conflict != OnCreateConflict::IGNORE_ON_CONFLICT ||
		    !table_schema.GetEntry(table_catalog.GetCatalogTransaction(context), CatalogType::TABLE_ENTRY,
		                           base.GetQualifiedName().Name())) {
			RequirePlacement(table_catalog, base, nullptr);
		}
		if (!CheckAs().IsSystem()) {
			for (auto &serial : bound_info->serial_sequences) {
				bound_info->schema.ParentCatalog().AssignOwner(context, serial.permissions, CatalogType::SEQUENCE_ENTRY,
				                                               &bound_info->schema, base.permissions.owner);
			}
		}
		auto root = std::move(bound_info->query);

		// create the logical operator
		auto &schema = bound_info->schema;
		auto create_table = std::make_unique<LogicalCreateTable>(schema, std::move(bound_info));
		if (root) {
			// CREATE TABLE AS
			return_type = StatementReturnType::CHANGED_ROWS;
			create_table->children.push_back(std::move(root));
		}
		result.plan = std::move(create_table);
		break;
	}
	case CatalogType::TYPE_ENTRY: {
		auto &schema = BindCreateSchema(*stmt.info);
		auto &create_type_info = stmt.info->Cast<CreateTypeInfo>();
		result.plan = std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_TYPE, std::move(stmt.info), &schema);

		auto &catalog = Catalog::GetCatalog(context, create_type_info.GetQualifiedName().Catalog());
		auto &dependencies = create_type_info.dependencies;
		auto dependency_callback = [&dependencies, &catalog](CatalogEntry &entry) {
			if (!CanDepend(catalog, entry.ParentCatalog())) {
				return;
			}
			dependencies.AddDependency(entry);
		};
		if (create_type_info.query) {
			// CREATE TYPE mood AS ENUM (SELECT 'happy')
			auto query_obj = Bind(*create_type_info.query);
			auto query = std::move(query_obj.plan);
			create_type_info.query.reset();

			auto &sql_types = query_obj.types;
			if (sql_types.size() != 1) {
				// add cast expression?
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("The query must return a single column"));
			}
			if (sql_types[0].id() != LogicalType::VARCHAR) {
				// push a projection casting to varchar
				std::vector<std::unique_ptr<Expression>> select_list;
				auto ref = std::make_unique<BoundColumnRefExpression>(sql_types[0], query->GetColumnBindings()[0]);
				auto cast_expr = BoundCastExpression::AddCastToType(*this, std::move(ref), LogicalType::VARCHAR);
				select_list.push_back(std::move(cast_expr));
				auto proj = std::make_unique<LogicalProjection>(GenerateTableIndex(), std::move(select_list));
				proj->AddChild(std::move(query));
				query = std::move(proj);
			}

			result.plan->AddChild(std::move(query));
		} else {
			if (create_type_info.domain_info) {
				if (catalog.Compatibility() != SqlCompatibility::POSTGRES) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("domains are supported only in a PostgreSQL-compatible database"));
				}
				QualifyUserFunctions(schema, *create_type_info.domain_info);
			}
			SetCatalogLookupCallback(dependency_callback);
			// Bind the underlying type
			BindLogicalType(create_type_info.type);
			RequireStoredTypes(create_type_info, catalog);
			if (!create_type_info.domain_info && TypeCatalogEntry::IsDomain(create_type_info.type)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
				                ERR_MSG("type ", create_type_info.GetTypeName().GetIdentifierName(),
				                        " cannot be defined as a domain, use CREATE DOMAIN instead"));
			}
			if (create_type_info.domain_info) {
				if (create_type_info.temporary) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("temporary domains are not supported"));
				}
				if (create_type_info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("syntax error at or near \"DOMAIN\""));
				}
				auto &domain_info = *create_type_info.domain_info;
				if (!create_type_info.collation.empty()) {
					if (create_type_info.type.id() != LogicalTypeId::VARCHAR) {
						THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
						                ERR_MSG("collations are not supported by type ",
						                        create_type_info.type.ToString()));
					}
					ExpressionBinder::TestCollation(context, create_type_info.collation);

					auto collated = LogicalType::VARCHAR_COLLATION(create_type_info.collation);
					if (create_type_info.type.HasAlias()) {
						collated = collated.WithAlias(create_type_info.type.GetAlias());
					}
					if (create_type_info.type.HasExtensionInfo()) {
						collated = collated.WithExtensionInfo(
						    std::make_unique<ExtensionTypeInfo>(*create_type_info.type.GetExtensionInfo()));
					}
					create_type_info.type = collated;
				}
				auto base_domain = TypeCatalogEntry::TryGetDomain(context, create_type_info.type);
				if (base_domain && &base_domain->ParentCatalog() != &catalog) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("cross-database references are not implemented: ",
					                        base_domain->ParentCatalog().GetName().GetIdentifierName(), ".",
					                        base_domain->ParentSchema(context).name.GetIdentifierName(), ".",
					                        base_domain->name.GetIdentifierName()));
				}
				domain_info.base_domain_oid = base_domain ? base_domain->oid : 0;
				if (!domain_info.default_value && base_domain && base_domain->domain_info->default_value) {
					domain_info.default_value = base_domain->domain_info->default_value->Copy();
				}
				BindDomainInfo(schema, create_type_info.GetTypeName(), domain_info,
				               TypeCatalogEntry::WithoutDomain(create_type_info.type), dependencies);
			}
		}
		break;
	}
	case CatalogType::SECRET_ENTRY: {
		Check<StatementRule::CreateSecret>(CheckAs()).Require();
		CatalogTransaction transaction = CatalogTransaction(Catalog::GetSystemCatalog(context), context);
		return_type = StatementReturnType::QUERY_RESULT;

		auto &info = stmt.info->Cast<CreateSecretInfo>();

		// We need to execute all expressions in the CreateSecretInfo to construct a CreateSecretInput
		ConstantBinder default_binder(*this, context, "Secret Parameter");

		std::string provider_string, type_string;
		std::vector<std::string> scope_strings;

		if (info.provider) {
			auto bound_provider = default_binder.Bind(info.provider);
			if (bound_provider->HasParameter()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Create Secret expressions can not have parameters!"));
			}
			provider_string =
			    absl::AsciiStrToLower(ExpressionExecutor::EvaluateScalar(context, *bound_provider, true).ToString());
		}
		if (info.type) {
			auto bound_type = default_binder.Bind(info.type);
			if (bound_type->HasParameter()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Create Secret expressions can not have parameters!"));
			}
			type_string =
			    absl::AsciiStrToLower(ExpressionExecutor::EvaluateScalar(context, *bound_type, true).ToString());
		}
		if (info.scope) {
			auto bound_scope = default_binder.Bind(info.scope);
			if (bound_scope->HasParameter()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Create Secret expressions can not have parameters!"));
			}
			// Execute all scope expressions
			Value scope = ExpressionExecutor::EvaluateScalar(context, *bound_scope, true);
			if (scope.type() == LogicalType::VARCHAR) {
				scope_strings.push_back(scope.ToString());
			} else if (scope.type() == LogicalType::LIST(LogicalType::VARCHAR)) {
				for (const auto &item : ListValue::GetChildren(scope)) {
					scope_strings.push_back(item.GetValue<std::string>());
				}
			} else if (scope.type().InternalType() == PhysicalType::STRUCT) {
				// struct expression with empty keys is also allowed for backwards compatibility to when the create
				// secret statement would be parsed differently: this allows CREATE SECRET (TYPE x, SCOPE ('bla',
				// 'bloe'))
				for (const auto &child : StructValue::GetChildren(scope)) {
					if (child.type() != LogicalType::VARCHAR) {
						THROW_SQL_ERROR(
						    ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
						    ERR_MSG("Invalid input to scope parameter of create secret: only struct of VARCHARs is allowed"));
					}
					scope_strings.push_back(child.GetValue<std::string>());
				}
			} else {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
				                ERR_MSG("Create Secret scope must be of type VARCHAR or LIST(VARCHAR)"));
			}
		}

		// Execute all options expressions
		case_insensitive_map_t<Value> bound_options;
		for (auto &option : info.options) {
			auto bound_value = default_binder.Bind(option.second);
			if (bound_value->HasParameter()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Create Secret expressions can not have parameters!"));
			}
			bound_options.insert({option.first, ExpressionExecutor::EvaluateScalar(context, *bound_value, true)});
		}

		CreateSecretInput create_secret_input {Identifier(type_string),
		                                       Identifier(provider_string),
		                                       Identifier(info.storage_type),
		                                       info.GetSecretName(),
		                                       scope_strings,
		                                       bound_options,
		                                       info.on_conflict,
		                                       info.persist_type};

		result = SecretManager::Get(context).BindCreateSecret(transaction, create_secret_input);
		break;
	}
	case CatalogType::TRIGGER_ENTRY: {
		auto &create_trigger_info = stmt.info->Cast<CreateTriggerInfo>();
		auto &schema = BindCreateTriggerInfo(create_trigger_info);
		result.plan =
		    std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_TRIGGER, std::move(stmt.info), &schema);
		break;
	}
	case CatalogType::JOB_ENTRY: {
		auto &schema = BindCreateJobInfo(stmt.info->Cast<CreateJobInfo>());
		result.plan = std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_JOB, std::move(stmt.info), &schema);
		break;
	}
	case CatalogType::ROLE_ENTRY:
		BindCreateRole(stmt.info->Cast<CreateRoleInfo>());
		result.plan = std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_ROLE, std::move(stmt.info));
		break;
	case CatalogType::TABLESPACE_ENTRY: {
		auto &info = stmt.info->Cast<CreateTablespaceInfo>();
		const StatementNaming naming {{}, {&info.GetQualifiedName().Name(), 1}};
		Check<StatementRule::CreateTablespace>(CheckAs()).Require(&naming);
		info.permissions.owner = info.owner.empty() ? CheckAs().role : BindRole(info.owner)->oid;
		result.plan = std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_TABLESPACE, std::move(stmt.info));
		break;
	}
	case CatalogType::DATABASE_ENTRY: {
		auto &info = stmt.info->Cast<CreateDatabaseInfo>();
		auto &role = CheckAs();
		optional_ptr<RoleEntry> owner;
		if (!info.owner.empty()) {
			owner = BindRole(RoleSpec(info.owner));
		}
		Check<StatementRule::CreateDatabase>(role).Require();
		if (owner) {
			Check<AclMode::SetRole>(context, role, *owner).Require();
			info.permissions.owner = owner->oid;
		} else if (!role.IsSystem()) {
			info.permissions.owner = role.role;
		}
		if (!info.tablespace.empty()) {
			entry_retriever.GetEntry(AclMode::Create,
			                         EntryLookupInfo(CatalogType::TABLESPACE_ENTRY, QualifiedName(info.tablespace)),
			                         OnEntryNotFound::RETURN_NULL);
		}
		result.plan = std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_DATABASE, std::move(stmt.info));
		break;
	}
	case CatalogType::FOREIGN_SERVER_ENTRY: {
		auto &catalog = Catalog::GetCatalog(context, BindCatalog(stmt.info->GetQualifiedName().Catalog()));
		auto database = Catalog::GetEntry(
		    NoCheck, context, EntryLookupInfo(CatalogType::DATABASE_ENTRY, QualifiedName(catalog.GetName())),
		    OnEntryNotFound::RETURN_NULL);
		if (!CheckAs().IsSystem() && database) {
			entry_retriever.GetEntry(
			    AclMode::Usage,
			    EntryLookupInfo(CatalogType::FOREIGN_DATA_WRAPPER_ENTRY,
			                    QualifiedName(catalog.GetName(), Identifier(),
			                                  Identifier(stmt.info->Cast<CreateForeignServerInfo>().fdw_name))));
			stmt.info->permissions.owner = CreationOwner(*stmt.info, catalog);
		}
		properties.RegisterDBModify(catalog, context, DatabaseModificationType::CREATE_CATALOG_ENTRY);
		result.plan =
		    std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_FOREIGN_SERVER, std::move(stmt.info));
		break;
	}
	case CatalogType::SUBSCRIPTION_ENTRY: {
		Check<StatementRule::CreateSubscription>(CheckAs()).Require();
		auto &catalog = Catalog::GetCatalog(context, BindCatalog(stmt.info->GetQualifiedName().Catalog()));
		stmt.info->SetQualifiedName(
		    QualifiedName(catalog.GetName(), Identifier(), stmt.info->GetQualifiedName().Name()));
		if (auto &role = CheckAs(); !role.IsSystem()) {
			entry_retriever.GetEntry(AclMode::Create,
			                         EntryLookupInfo(CatalogType::DATABASE_ENTRY, QualifiedName(catalog.GetName())),
			                         OnEntryNotFound::RETURN_NULL);
			stmt.info->permissions.owner = CreationOwner(*stmt.info, catalog);
			catalog.RequireSubscription(context, role, stmt.info->Cast<CreateSubscriptionInfo>());
		}
		properties.RegisterDBModify(catalog, context, DatabaseModificationType::CREATE_CATALOG_ENTRY);
		result.plan = std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_SUBSCRIPTION, std::move(stmt.info));
		break;
	}
	case CatalogType::TOKENIZER_ENTRY: {
		auto &info = stmt.info->Cast<CreateTokenizerInfo>();
		auto &schema = BindCreateSchema(info);
		ConstantBinder option_binder(*this, context, "text search dictionary option");
		for (auto &entry : info.parsed_options) {
			auto bound = option_binder.Bind(entry.second);
			info.options[Identifier(entry.first)] = ExpressionExecutor::EvaluateScalar(context, *bound, true);
		}
		info.parsed_options.clear();
		result.plan =
		    std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_TOKENIZER, std::move(stmt.info), &schema);
		break;
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized type!"));
	}

	properties.return_type = return_type;
	properties.result_eagerness = ResultEagerness::FORCED;

	return result;
}

} // namespace duckdb
