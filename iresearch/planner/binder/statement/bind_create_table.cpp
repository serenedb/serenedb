#include "iresearch/common/fault_points.hpp"
#include "iresearch/parser/constraints/list.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/constraints/list.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_binder/check_binder.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/dependency_manager.hpp"
#include "iresearch/catalog/standard_entry.hpp"
#include "iresearch/function/table/table_scan.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/queue.hpp"
#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/parser/expression/list.hpp"
#include "iresearch/common/index_map.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression_binder/index_binder.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/storage/data_table.hpp"
#include "iresearch/storage/storage_manager.hpp"
#include "iresearch/common/type_visitor.hpp"

#include <absl/algorithm/container.h>
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

static void CreateColumnDependencyManager(BoundCreateTableInfo &info) {
	auto &base = info.base->Cast<CreateTableInfo>();
	for (auto &col : base.columns.Logical()) {
		if (!col.Generated()) {
			continue;
		}
		info.column_dependency_manager.AddGeneratedColumn(col, base.columns);
	}
}

static void VerifyCompressionType(ClientContext &context, optional_ptr<StorageManager> storage_manager,
                                  DBConfig &config, BoundCreateTableInfo &info) {
	auto &base = info.base->Cast<CreateTableInfo>();
	auto &catalog = info.schema.ParentCatalog();
	for (auto &col : base.columns.Logical()) {
		auto compression_type = col.CompressionType();
		if (catalog.VerifyColumnCompression(context, storage_manager, base, col, col.GetType())) {
			continue;
		}
		auto compression_availability_result = CompressionTypeIsAvailable(compression_type, storage_manager);
		if (!compression_availability_result.IsAvailable()) {
			if (compression_availability_result.IsDeprecated()) {
				throw BinderException(
				    "Can't compress using user-provided compression type '%s', that type is deprecated "
				    "and only has decompress support",
				    CompressionTypeToString(compression_type));
			} else {
				throw BinderException(
				    "Can't compress using user-provided compression type '%s', that type is not available yet",
				    CompressionTypeToString(compression_type));
			}
		}
		auto logical_type = col.GetType();
		if (logical_type.id() == LogicalTypeId::UNBOUND && logical_type.HasAlias()) {
			// Resolve user type if possible
			const auto type_entry = Catalog::GetEntry<TypeCatalogEntry>(
			    context,
			    QualifiedName(Identifier::InvalidCatalog(), Identifier::InvalidSchema(),
			                  Identifier(logical_type.GetAlias())),
			    OnEntryNotFound::RETURN_NULL);
			if (type_entry) {
				logical_type = type_entry->user_type;
			}
		}
		auto physical_type = logical_type.InternalType();
		if (compression_type == CompressionType::COMPRESSION_AUTO) {
			continue;
		}
		auto compression_method = config.TryGetCompressionFunction(compression_type, physical_type);
		if (!compression_method) {
			throw BinderException("Can't compress column %s with type '%s' (physical: %s) using compression type '%s'",
			                      col.Name(), logical_type.ToString(), EnumUtil::ToString(physical_type),
			                      CompressionTypeToString(compression_type));
		}
	}
}

vector<unique_ptr<BoundConstraint>> Binder::BindConstraints(ClientContext &context,
                                                            const vector<unique_ptr<Constraint>> &constraints,
                                                            const Identifier &table_name, const ColumnList &columns) {
	auto binder = Binder::CreateBinder(context);
	return binder->BindConstraints(constraints, table_name, columns);
}

vector<unique_ptr<BoundConstraint>> Binder::BindConstraints(const TableCatalogEntry &table) {
	auto binder = CreateTableBinder(context, table.ParentSchema(context), this);
	binder->BindStoredDefinition();
	return binder->BindConstraints(table.GetConstraints(), table.name, table.GetColumns());
}

vector<unique_ptr<BoundConstraint>> Binder::BindConstraints(const vector<unique_ptr<Constraint>> &constraints,
                                                            const Identifier &table_name, const ColumnList &columns) {
	vector<unique_ptr<BoundConstraint>> bound_constraints;
	for (const auto &constr : constraints) {
		bound_constraints.push_back(BindConstraint(*constr, table_name, columns));
	}
	return bound_constraints;
}

string Binder::SequenceText(const QualifiedName &name) {
	string result;
	for (auto &component : name.Path()) {
		if (component.empty()) {
			continue;
		}
		if (!result.empty()) {
			result += '.';
		}
		result += KeywordHelper::WriteOptionallyQuoted(component.GetIdentifierName(), '"', false);
	}
	return result;
}

namespace {

//! A function, a sequence or a type that a table expression names
struct NameSite {
	optional_ptr<FunctionExpression> function;
	//! The string constant naming the sequence, as in nextval('seq'); null for a function
	optional_ptr<unique_ptr<ParsedExpression>> sequence_name;
	optional_ptr<TypeExpression> type;
	QualifiedName name;

	const char *Kind() const {
		return sequence_name ? "sequence" : type ? "type" : "function";
	}

	void Rename(const QualifiedName &qualified) {
		if (sequence_name) {
			*sequence_name = ConstantExpression::String(Binder::SequenceText(qualified));
		} else if (type) {
			type->GetQualifiedNameMutable() = qualified;
		} else {
			function->SetQualifiedName(qualified);
		}
	}
};

struct TableExpressionName : NameSite {
	CatalogEntry &entry;
};

} // namespace

static optional_ptr<CatalogEntry> LookupName(CatalogEntryRetriever &scope, CatalogType type, QualifiedName name) {
	Binder::BindSchemaOrCatalog(scope, name);
	return scope.GetEntry(AclMode::NoRights, EntryLookupInfo(type, Binder::BindTableName(scope, name)),
	                      OnEntryNotFound::RETURN_NULL);
}

static optional_ptr<CatalogEntry> LookupName(CatalogEntryRetriever &scope, const TableExpressionName &use) {
	return LookupName(scope,
	                  use.entry.type == CatalogType::SEQUENCE_ENTRY || use.entry.type == CatalogType::TYPE_ENTRY
	                      ? use.entry.type
	                      : CatalogType::SCALAR_FUNCTION_ENTRY,
	                  use.name);
}

static optional_ptr<unique_ptr<ParsedExpression>> SequenceName(FunctionExpression &function) {
	auto &arguments = function.GetArgumentsMutable();
	if (arguments.empty()) {
		return nullptr;
	}
	reference<unique_ptr<ParsedExpression>> argument = arguments[0].GetExpressionMutable();
	while (argument.get()->GetExpressionClass() == ExpressionClass::CAST) {
		argument = argument.get()->Cast<CastExpression>().ChildMutable();
	}
	if (argument.get()->GetExpressionClass() != ExpressionClass::CONSTANT ||
	    argument.get()->Cast<ConstantExpression>().GetLiteral().IsNull()) {
		return nullptr;
	}
	return &argument.get();
}

static string SequenceNameText(const unique_ptr<ParsedExpression> &sequence_name) {
	return sequence_name->Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
}

static bool TakesSequenceName(const FunctionExpression &function) {
	auto &name = function.GetQualifiedName().Name();
	return name == Identifier("nextval") || name == Identifier("currval") || name == Identifier("setval");
}

//! Resolves the function a call names in the scope; x.f() that names no function f of a schema x is a call of f on
//! the column x and is rewritten to f(x), the form it binds as
static optional_ptr<CatalogEntry> ResolveFunction(CatalogEntryRetriever &scope, FunctionExpression &function,
                                                  bool copy) {
	auto name = function.GetQualifiedName();
	Binder::BindSchemaOrCatalog(scope, name);
	auto entry = LookupName(scope, CatalogType::SCALAR_FUNCTION_ENTRY, name);
	if (entry || name.Schema().empty() || !name.Catalog().empty()) {
		return entry;
	}
	entry = LookupName(scope, CatalogType::SCALAR_FUNCTION_ENTRY, QualifiedName(name.Name()));
	if (!entry || (entry->internal && !copy)) {
		return nullptr;
	}
	unique_ptr<ParsedExpression> column = make_uniq<ColumnRefExpression>(name.Schema());
	function.GetArgumentsMutable().insert(function.GetArgumentsMutable().begin(), std::move(column));
	function.SetQualifiedName(QualifiedName(name.Name()));
	return entry;
}

template <class CALLBACK>
static void ForEachNameSite(ParsedExpression &expression, IdentifierCaseMode mode, bool types, CALLBACK &&callback) {
	if (expression.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &function = expression.Cast<FunctionExpression>();
		if (!function.IsOperator()) {
			callback(NameSite {&function, nullptr, nullptr, function.GetQualifiedName()});
			if (auto sequence_name = TakesSequenceName(function) ? SequenceName(function) : nullptr) {
				callback(NameSite {&function, sequence_name, nullptr,
				                   QualifiedName::Parse(SequenceNameText(*sequence_name), mode)});
			}
		}
	}
	if (types && expression.GetExpressionClass() == ExpressionClass::TYPE) {
		auto &type = expression.Cast<TypeExpression>();
		callback(NameSite {nullptr, nullptr, &type, type.GetQualifiedName()});
	}
	if (types && expression.GetExpressionClass() == ExpressionClass::CAST) {
		ForEachNameSite(expression.Cast<CastExpression>().TargetTypeMutable(), mode, types, callback);
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](ParsedExpression &child) { ForEachNameSite(child, mode, types, callback); });
}

//! Calls the callback for every function and sequence the expression names that the scope resolves; a copy also gets
//! the built-ins it calls as methods and the user types it names
template <class CALLBACK>
static void ForEachName(CatalogEntryRetriever &scope, ParsedExpression &expression, CALLBACK &&callback,
                        bool copy = false) {
	const auto mode = Settings::Get<PreserveIdentifierCaseSetting>(scope.GetContext());
	ForEachNameSite(expression, mode, copy, [&](NameSite site) {
		optional_ptr<CatalogEntry> entry;
		if (site.sequence_name) {
			entry = LookupName(scope, CatalogType::SEQUENCE_ENTRY, site.name);
		} else if (site.type) {
			entry = LookupName(scope, CatalogType::TYPE_ENTRY, site.name);
			if (entry && entry->internal) {
				entry = nullptr;
			}
		} else {
			entry = ResolveFunction(scope, *site.function, copy);
			site.name = site.function->GetQualifiedName();
		}
		if (entry) {
			callback(TableExpressionName {std::move(site), *entry});
		}
	});
}

static void VerifyNotTemporary(const TableExpressionName &use, const Catalog &home) {
	if (use.entry.ParentCatalog().IsTemporaryCatalog() && !home.IsTemporaryCatalog()) {
		throw BinderException("Cannot use temporary %s %s in a non-temporary relation", use.Kind(), use.entry.name);
	}
}

static QualifiedName FullName(CatalogEntry &entry, const Catalog &home) {
	auto &catalog = entry.ParentCatalog();
	if (catalog.IsSystemCatalog()) {
		D_ASSERT(!catalog.IsDuckCatalog());
		// the system catalog serves its entries as a schema of every database
		return QualifiedName(home.GetName(), *catalog.GetDefaultSchema(), entry.name);
	}
	return entry.Cast<StandardEntry>().GetQualifiedName(entry.name);
}

//! The name stored for an entry: without the database when it is the table's, unless the entry's schema is nested
static QualifiedName StoredName(CatalogEntry &entry, const Catalog &home) {
	auto qualified = FullName(entry, home);
	if (&entry.ParentCatalog() == &home && entry.ParentSchemaPath().size() == 1) {
		qualified.StripCatalog();
	}
	return qualified;
}

void Binder::QualifyUserFunctions(const Catalog &home, ParsedExpression &expression) {
	ForEachName(entry_retriever, expression, [&](TableExpressionName use) {
		if (use.entry.internal) {
			return;
		}
		VerifyNotTemporary(use, home);
		use.Rename(StoredName(use.entry, home));
	});
}

void Binder::QualifyUserFunctions(const SchemaCatalogEntry &home, ParsedExpression &expression) {
	auto &catalog = home.ParentCatalog();
	CatalogEntryRetriever table_scope(context);
	table_scope.SetTableSearchPath(home);
	ForEachName(entry_retriever, expression, [&](TableExpressionName use) {
		if (use.entry.internal) {
			return;
		}
		VerifyNotTemporary(use, catalog);
		// a nested schema's path is read positionally, so without its database a replay takes its head for one
		if (use.entry.ParentSchemaOid() != home.oid || use.entry.ParentSchemaPath().size() > 1 ||
		    LookupName(table_scope, use).get() != &use.entry) {
			use.Rename(StoredName(use.entry, catalog));
		}
	});
}

unique_ptr<ParsedExpression> Binder::QualifyTableExpression(ClientContext &context, const TableCatalogEntry &table,
                                                            unique_ptr<ParsedExpression> expression) {
	if (table.ParentCatalog().Compatibility() != SqlCompatibility::POSTGRES ||
	    table.ParentCatalog().IsTemporaryCatalog()) {
		return expression;
	}
	CatalogEntryRetriever table_scope(NoCheck, context);
	table_scope.SetTableSearchPath(table.ParentSchema(context));
	ForEachName(
	    table_scope, *expression,
	    [&](TableExpressionName use) { use.Rename(FullName(use.entry, table.ParentCatalog())); }, true);
	return expression;
}

static void RerootNames(ParsedExpression &expression, const Identifier &source, const Identifier &target,
                        IdentifierCaseMode mode) {
	ForEachNameSite(expression, mode, true, [&](NameSite site) {
		if (site.name.Catalog() == source) {
			site.Rename(site.name.WithCatalog(target));
		}
	});
}

void Binder::RerootTableExpressions(ClientContext &context, CreateTableInfo &info, const Identifier &source,
                                    const Identifier &target) {
	const auto mode = Settings::Get<PreserveIdentifierCaseSetting>(context);
	for (idx_t i = 0; i < info.columns.LogicalColumnCount(); i++) {
		auto &column = info.columns.GetColumnMutable(LogicalIndex(i));
		if (column.HasDefaultValue()) {
			RerootNames(column.DefaultValueMutable(), source, target, mode);
		}
		if (column.Generated()) {
			RerootNames(column.GeneratedExpressionMutable(), source, target, mode);
		}
	}
	for (auto &constraint : info.constraints) {
		if (constraint->type == ConstraintType::CHECK) {
			RerootNames(*constraint->Cast<CheckConstraint>().expression, source, target, mode);
		}
	}
}

unique_ptr<ParsedExpression> Binder::QualifiedGeneratedExpression(ClientContext &context,
                                                                  const TableCatalogEntry &table,
                                                                  const ColumnDefinition &column) {
	return QualifyTableExpression(context, table, table.GetColumns().SharedGeneratedExpression(column));
}

unique_ptr<ParsedExpression> Binder::QualifiedDefaultValue(ClientContext &context, const TableCatalogEntry &table,
                                                           const ColumnDefinition &column) {
	if (!column.HasDefaultValue()) {
		return ConstantExpression::FromValue(Value(column.Type()));
	}
	return QualifyTableExpression(context, table, column.DefaultValue().Copy());
}

void Binder::VerifyMovedTableExpressions(ClientContext &context, TableCatalogEntry &table,
                                         const SchemaCatalogEntry &target) {
	CatalogEntryRetriever current(context);
	current.SetTableSearchPath(table.ParentSchema(context));
	CatalogEntryRetriever moved(context);
	moved.SetTableSearchPath(target);
	auto &catalog = table.ParentCatalog();
	auto transaction = catalog.GetCatalogTransaction(context);
	auto verify = [&](const ParsedExpression &expression) {
		ForEachName(current, *expression.Copy(), [&](TableExpressionName use) {
			if (LookupName(moved, use).get() == &use.entry) {
				return;
			}
			if (use.sequence_name && catalog.OwnerOf(transaction, use.entry).get() == &table) {
				return;
			}
			throw BinderException("Cannot move table %s to schema %s: its expressions %s %s %s, which would resolve "
			                      "to a different %s there",
			                      table.name, target.name, use.sequence_name ? "use" : "call", use.Kind(),
			                      use.entry.name, use.Kind());
		});
	};
	for (auto &column : table.GetColumns().Logical()) {
		if (column.Generated()) {
			verify(column.GeneratedExpression());
		} else if (column.HasDefaultValue()) {
			verify(column.DefaultValue());
		}
	}
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type == ConstraintType::CHECK) {
			verify(*constraint->Cast<CheckConstraint>().expression);
		}
	}
}

void Binder::QualifyUserFunctions(const SchemaCatalogEntry &home, ColumnDefinition &column) {
	if (column.Generated()) {
		QualifyUserFunctions(home, column.GeneratedExpressionMutable());
	} else if (column.HasDefaultValue()) {
		QualifyUserFunctions(home, column.DefaultValueMutable());
	}
}

void Binder::QualifyUserFunctions(const SchemaCatalogEntry &home, CreateTableInfo &info) {
	for (idx_t i = 0; i < info.columns.LogicalColumnCount(); i++) {
		QualifyUserFunctions(home, info.columns.GetColumnMutable(LogicalIndex(i)));
	}
	for (auto &constraint : info.constraints) {
		if (constraint->type == ConstraintType::CHECK) {
			QualifyUserFunctions(home, *constraint->Cast<CheckConstraint>().expression);
		}
	}
}

void BoundCreateTableInfo::AddSubDependency(AlterTableType alter, const Identifier &name) {
	if (schema.ParentCatalog().Compatibility() != SqlCompatibility::POSTGRES) {
		return;
	}
	subdependency = SubDependency {alter, name};
}

static void CollectColumnNames(const ParsedExpression &expr, case_insensitive_set_t &names) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		names.insert(expr.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { CollectColumnNames(child, names); });
}

static string DefaultConstraintName(const CreateTableInfo &base, const Constraint &constraint) {
	auto &table = base.GetTableName();
	switch (constraint.type) {
	case ConstraintType::UNIQUE: {
		auto &unique = constraint.Cast<UniqueConstraint>();
		if (unique.IsPrimaryKey()) {
			return table + "_pkey";
		}
		if (unique.HasIndex()) {
			return table + "_" + base.columns.GetColumn(unique.GetIndex()).Name() + "_key";
		}
		return table + "_" + StringUtil::Join(unique.GetColumnNames(), "_") + "_key";
	}
	case ConstraintType::CHECK: {
		case_insensitive_set_t columns;
		CollectColumnNames(*constraint.Cast<CheckConstraint>().expression, columns);
		return columns.size() == 1 ? table + "_" + *columns.begin() + "_check" : table + "_check";
	}
	case ConstraintType::FOREIGN_KEY:
		return table + "_" + StringUtil::Join(constraint.Cast<ForeignKeyConstraint>().fk_columns, "_") + "_fkey";
	case ConstraintType::NOT_NULL:
		return table + "_" + base.columns.GetColumn(constraint.Cast<NotNullConstraint>().index).Name() + "_not_null";
	default:
		throw InternalException("Unrecognized constraint type in DefaultConstraintName");
	}
}

static void NameConstraints(CreateTableInfo &base) {
	unordered_set<string> names;
	for (auto &constraint : base.constraints) {
		const auto &name = constraint->constraint_name;
		if (!name.empty() && !names.insert(name).second) {
			auto extra_info = Exception::InitializeExtraInfo("ENTRY_ALREADY_EXISTS", optional_idx());
			extra_info["type"] = "Constraint";
			throw CatalogException(extra_info,
			                       StringUtil::Format("constraint \"%s\" for relation \"%s\" already exists", name,
			                                          base.GetTableName().GetIdentifierName()));
		}
	}
	for (auto &constraint : base.constraints) {
		if (!constraint->constraint_name.empty()) {
			continue;
		}
		auto name = DefaultConstraintName(base, *constraint);
		auto candidate = name;
		for (idx_t attempt = 1; names.contains(candidate); attempt++) {
			candidate = name + to_string(attempt);
		}
		names.insert(candidate);
		constraint->constraint_name = candidate;
	}
}

vector<unique_ptr<BoundConstraint>> Binder::BindNewConstraints(BoundCreateTableInfo &info) {
	auto &base = info.Base();
	auto &constraints = base.constraints;
	const auto &table_name = base.GetTableName();
	auto &columns = base.columns;
	vector<unique_ptr<BoundConstraint>> bound_constraints;
	for (const auto &constr : constraints) {
		info.AddSubDependency(AlterTableType::DROP_CONSTRAINT, Identifier(constr->constraint_name));
		bound_constraints.push_back(BindConstraint(*constr, table_name, columns));
	}

	// Handle PK and NOT NULL constraints.
	bool has_primary_key = false;
	physical_index_set_t not_null_columns;
	vector<PhysicalIndex> primary_keys;

	for (const auto &bound_constr : bound_constraints) {
		switch (bound_constr->type) {
		case ConstraintType::NOT_NULL: {
			auto &not_null = bound_constr->Cast<BoundNotNullConstraint>();
			not_null_columns.insert(not_null.index);
			break;
		}
		case ConstraintType::UNIQUE: {
			const auto &unique = bound_constr->Cast<BoundUniqueConstraint>();
			if (unique.is_primary_key) {
				if (has_primary_key) {
					throw ParserException("table %s has more than one primary key", table_name);
				}
				has_primary_key = true;
				primary_keys = unique.keys;
			}
			break;
		}
		default:
			break;
		}
	}

	if (has_primary_key) {
		// Create a PK constraint, and a NOT NULL constraint for each indexed column.
		for (auto &column_index : primary_keys) {
			if (not_null_columns.count(column_index) != 0) {
				continue;
			}

			auto logical_index = columns.PhysicalToLogical(column_index);
			constraints.push_back(make_uniq<NotNullConstraint>(logical_index));
			bound_constraints.push_back(make_uniq<BoundNotNullConstraint>(column_index));
		}
		if (info.schema.ParentCatalog().Compatibility() == SqlCompatibility::POSTGRES) {
			NameConstraints(base);
		}
	}

	return bound_constraints;
}

unique_ptr<BoundConstraint> BindCheckConstraint(Binder &binder, const Constraint &constraint, const Identifier &table,
                                                const ColumnList &columns) {
	auto &check = constraint.Cast<CheckConstraint>();
	auto bound_constraint = make_uniq<BoundCheckConstraint>(check);
	auto &bound_check = bound_constraint->Cast<BoundCheckConstraint>();

	// Bind the CHECK expression.
	CheckBinder check_binder(binder, binder.context, table, columns, bound_check.bound_columns);

	// Create a copy of the unbound expression because binding can invalidate it.
	auto check_copy = check.expression->Copy();

	// Bind the constraint and reset the original expression.
	bound_check.expression = check_binder.Bind(check_copy);
	return std::move(bound_constraint);
}

void Binder::VerifyConstraintCheckModeStorageVersion(const Constraint &constraint, Catalog &catalog, bool temporary) {
	if (constraint.type != ConstraintType::UNIQUE || temporary || !catalog.IsDuckCatalog() || catalog.InMemory()) {
		return;
	}
	auto &unique = constraint.Cast<UniqueConstraint>();
	if (unique.check_mode == ConstraintCheckMode::DEFAULT) {
		return;
	}
	if (StorageManager::Get(catalog).GetStorageVersion() < StorageVersion::V2_0_0) {
		throw BinderException(
		    "Explicit constraint check mode is only supported for storage versions v2.0.0 and higher.\n"
		    "Use an in-memory database, or ATTACH with (STORAGE_VERSION 'v2.0.0')");
	}
}

unique_ptr<BoundConstraint> Binder::BindUniqueConstraint(const Constraint &constraint, const Identifier &table,
                                                         const ColumnList &columns) {
	auto &unique = constraint.Cast<UniqueConstraint>();

	// Resolve the columns.
	vector<PhysicalIndex> indexes;
	physical_index_set_t index_set;

	// HasIndex refers to a column index, not an index(-structure).
	// If set, then the UNIQUE constraint is defined on a single column.
	if (unique.HasIndex()) {
		auto &col = columns.GetColumn(unique.GetIndex());
		indexes.push_back(col.Physical());
		index_set.insert(col.Physical());
		return make_uniq<BoundUniqueConstraint>(std::move(indexes), std::move(index_set), unique.IsPrimaryKey());
	}

	// The UNIQUE constraint is defined on a list of columns.
	for (auto &col_name : unique.GetColumnNames()) {
		if (!columns.ColumnExists(col_name)) {
			throw CatalogException("table %s does not have a column named %s", table, col_name);
		}
		auto &col = columns.GetColumn(col_name);
		if (col.Generated()) {
			string constraint_type = unique.IsPrimaryKey() ? "PRIMARY KEY" : "UNIQUE constraint";
			throw BinderException("cannot create a %s on a generated column: %s", constraint_type,
			                      SQLIdentifier(col.GetName()));
		}

		auto physical_index = col.Physical();
		if (index_set.find(physical_index) != index_set.end()) {
			throw ParserException("column %s appears twice in primary key constraint", col_name);
		}
		indexes.push_back(physical_index);
		index_set.insert(physical_index);
	}

	return make_uniq<BoundUniqueConstraint>(std::move(indexes), std::move(index_set), unique.IsPrimaryKey());
}

unique_ptr<BoundConstraint> BindForeignKey(const Constraint &constraint) {
	auto &fk = constraint.Cast<ForeignKeyConstraint>();
	D_ASSERT((fk.info.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE && !fk.info.pk_keys.empty()) ||
	         (fk.info.type == ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE && !fk.info.pk_keys.empty()) ||
	         fk.info.type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE);

	physical_index_set_t pk_key_set;
	for (auto &pk_key : fk.info.pk_keys) {
		if (pk_key_set.find(pk_key) != pk_key_set.end()) {
			throw ParserException("duplicate primary key referenced in FOREIGN KEY constraint");
		}
		pk_key_set.insert(pk_key);
	}

	physical_index_set_t fk_key_set;
	for (auto &fk_key : fk.info.fk_keys) {
		if (fk_key_set.find(fk_key) != fk_key_set.end()) {
			throw ParserException("duplicate key specified in FOREIGN KEY constraint");
		}
		fk_key_set.insert(fk_key);
	}

	return make_uniq<BoundForeignKeyConstraint>(fk.info, std::move(pk_key_set), std::move(fk_key_set));
}

unique_ptr<BoundConstraint> Binder::BindConstraint(const Constraint &constraint, const Identifier &table,
                                                   const ColumnList &columns) {
	switch (constraint.type) {
	case ConstraintType::CHECK: {
		return BindCheckConstraint(*this, constraint, table, columns);
	}
	case ConstraintType::NOT_NULL: {
		auto &not_null = constraint.Cast<NotNullConstraint>();
		auto &col = columns.GetColumn(not_null.index);
		return make_uniq<BoundNotNullConstraint>(col.Physical());
	}
	case ConstraintType::UNIQUE: {
		return BindUniqueConstraint(constraint, table, columns);
	}
	case ConstraintType::FOREIGN_KEY: {
		return BindForeignKey(constraint);
	}
	default:
		throw NotImplementedException("unrecognized constraint type in bind");
	}
}

void Binder::BindGeneratedColumns(BoundCreateTableInfo &info, bool creates) {
	auto &base = info.base->Cast<CreateTableInfo>();

	vector<Identifier> names;
	vector<LogicalType> types;

	D_ASSERT(base.type == CatalogType::TABLE_ENTRY);
	for (auto &col : base.columns.Logical()) {
		names.emplace_back(col.Name());
		types.push_back(col.Type());
	}
	auto table_index = GenerateTableIndex();

	// Create a new binder because we dont need (or want) these bindings in this scope
	auto binder = Binder::CreateTableBinder(context, info.schema);
	const bool postgres = info.schema.ParentCatalog().Compatibility() == SqlCompatibility::POSTGRES;
	optional_ptr<CatalogEntry> user_defined;
	binder->SetCatalogLookupCallback([&user_defined, callback = entry_retriever.GetCallback()](CatalogEntry &entry) {
		if (!entry.internal &&
		    (entry.type == CatalogType::MACRO_ENTRY || entry.type == CatalogType::TABLE_MACRO_ENTRY)) {
			user_defined = &entry;
		}
		if (callback) {
			callback(entry);
		}
	});
	binder->bind_context.AddGenericBinding(table_index, base.GetTableName(), names, types,
	                                       base.columns.IsCaseSensitive());
	auto expr_binder = ExpressionBinder(*binder, context);
	ErrorData ignore;
	auto table_binding = binder->bind_context.GetBinding(base.GetTableName(), ignore);
	D_ASSERT(table_binding && !ignore.HasError());

	auto bind_order = info.column_dependency_manager.GetBindOrder(base.columns);
	logical_index_set_t bound_indices;

	while (!bind_order.empty()) {
		auto i = bind_order.top();
		bind_order.pop();
		auto &col = base.columns.GetColumnMutable(i);

		//! Already bound this previously
		//! This can not be optimized out of the GetBindOrder function
		//! These occurrences happen because we need to make sure that ALL dependencies of a column are resolved before
		//! it gets resolved
		if (bound_indices.count(i)) {
			continue;
		}
		D_ASSERT(col.Generated());

		auto expression = col.GeneratedExpression().Copy();

		info.AddSubDependency(AlterTableType::REMOVE_COLUMN, col.Name());
		auto &properties = binder->GetStatementProperties();
		properties.always_require_rebind = false;
		user_defined = nullptr;
		auto bound_expression = expr_binder.Bind(expression);
		D_ASSERT(bound_expression);
		if (bound_expression->HasSubquery()) {
			throw BinderException("Failed to bind generated column %s because the expression contains a subquery",
			                      col.Name());
		}
		bool computed_by_readers = postgres && creates && col.Category() == TableColumnType::GENERATED_VIRTUAL;
		SDB_IF_FAILURE("generated_column_unchecked") {
			computed_by_readers = false;
		}
		if (computed_by_readers && (!bound_expression->IsConsistent() || properties.always_require_rebind)) {
			throw BinderException("generation expression is not immutable");
		}
		if (computed_by_readers && user_defined) {
			auto extra_info = Exception::InitializeExtraInfo("FEATURE_NOT_SUPPORTED", optional_idx());
			extra_info["detail"] =
			    "Virtual generated columns that make use of user-defined functions are not yet supported.";
			throw BinderException(extra_info, "generation expression uses user-defined function");
		}
		if (col.Type().id() == LogicalTypeId::ANY) {
			// Do this before changing the type, so we know it's the first time the type is set
			col.ChangeGeneratedExpressionType(bound_expression->GetReturnType());
			col.SetType(bound_expression->GetReturnType());

			// Update the type in the binding, for future expansions
			table_binding->SetColumnType(i.index, col.Type());
		} else if (col.Type().id() == LogicalTypeId::UNBOUND) {
			// Bind column type
			BindLogicalType(col.TypeMutable());
			table_binding->SetColumnType(i.index, col.Type());
		}

		bound_indices.insert(i);
	}
}

void Binder::BindDefaultValue(const ColumnDefinition &column, vector<unique_ptr<Expression>> &bound_defaults,
                              const SchemaCatalogEntry &schema) {
	ColumnList col_list;
	col_list.AddColumn(column.Copy());
	BindDefaultValues(col_list, bound_defaults, schema);
}

void Binder::BindDefaultValues(const TableCatalogEntry &table, vector<unique_ptr<Expression>> &bound_defaults,
                               const std::function<bool(const ColumnDefinition &)> &evaluated) {
	BinderScope definition(*this);
	BindStoredDefinition();
	BindDefaultValues(table.GetColumns(), bound_defaults, table.ParentSchema(context), evaluated);
}

void Binder::BindDefaultValues(const ColumnList &columns, vector<unique_ptr<Expression>> &bound_defaults,
                               const SchemaCatalogEntry &schema,
                               const std::function<bool(const ColumnDefinition &)> &evaluated) {
	auto default_binder = CreateTableBinder(context, schema, this);
	shared_ptr<Binder> unused_binder;

	for (auto &column : columns.Physical()) {
		unique_ptr<Expression> bound_default;
		if (column.HasDefaultValue()) {
			// we bind a copy of the DEFAULT value because binding is destructive
			// and we want to keep the original expression around for serialization
			auto default_copy = column.DefaultValue().Copy();
			if (default_copy->HasParameter()) {
				throw BinderException("DEFAULT values cannot contain parameters");
			}
			auto binder = default_binder;
			if (evaluated && !evaluated(column)) {
				if (!unused_binder) {
					unused_binder = CreateTableBinder(context, schema, this);
					unused_binder->BindUnchecked();
				}
				binder = unused_binder;
			}
			ConstantBinder default_value_binder(*binder, context, "DEFAULT value");
			default_value_binder.target_type = column.Type();
			bound_default = default_value_binder.Bind(default_copy);
		} else {
			// no default value specified: push a default value of constant null
			bound_default = make_uniq<BoundConstantExpression>(Value(column.Type()));
		}
		bound_defaults.push_back(std::move(bound_default));
	}
}

unique_ptr<BoundCreateTableInfo> Binder::BindCreateTableInfo(unique_ptr<CreateInfo> info, SchemaCatalogEntry &schema,
                                                             AlterBindMode bind_mode) {
	vector<unique_ptr<Expression>> bound_defaults;
	return BindCreateTableInfo(std::move(info), schema, bound_defaults, bind_mode);
}

unique_ptr<BoundCreateTableInfo> Binder::BindCreateTableCheckpoint(unique_ptr<CreateInfo> info,
                                                                   SchemaCatalogEntry &schema) {
	auto result = make_uniq<BoundCreateTableInfo>(schema, std::move(info));
	CreateColumnDependencyManager(*result);
	return result;
}

static void ExpressionContainsGeneratedColumn(const ParsedExpression &root_expr, const identifier_set_t &gcols,
                                              bool &contains_gcol) {
	ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(root_expr,
	                                                               [&](const ColumnRefExpression &column_ref) {
		                                                               auto &name = column_ref.GetColumnName();
		                                                               if (gcols.count(name)) {
			                                                               contains_gcol = true;
			                                                               return;
		                                                               }
	                                                               });
}

static bool AnyConstraintReferencesGeneratedColumn(CreateTableInfo &table_info) {
	identifier_set_t generated_columns;
	for (auto &col : table_info.columns.Logical()) {
		if (col.Category() != TableColumnType::GENERATED_VIRTUAL) {
			continue;
		}
		generated_columns.insert(col.Name());
	}
	if (generated_columns.empty()) {
		return false;
	}

	for (auto &constr : table_info.constraints) {
		switch (constr->type) {
		case ConstraintType::CHECK: {
			auto &constraint = constr->Cast<CheckConstraint>();
			auto &expr = constraint.expression;
			bool contains_generated_column = false;
			ExpressionContainsGeneratedColumn(*expr, generated_columns, contains_generated_column);
			if (contains_generated_column) {
				return true;
			}
			break;
		}
		case ConstraintType::NOT_NULL: {
			auto &constraint = constr->Cast<NotNullConstraint>();
			if (table_info.columns.GetColumn(constraint.index).Generated()) {
				return true;
			}
			break;
		}
		case ConstraintType::UNIQUE: {
			auto &constraint = constr->Cast<UniqueConstraint>();
			if (!constraint.HasIndex()) {
				for (auto &col : constraint.GetColumnNames()) {
					if (generated_columns.count(col)) {
						return true;
					}
				}
			} else {
				if (table_info.columns.GetColumn(constraint.GetIndex()).Generated()) {
					return true;
				}
			}
			break;
		}
		case ConstraintType::FOREIGN_KEY: {
			// If it contained a generated column, an exception would have been thrown inside AddDataTableIndex earlier
			break;
		}
		default: {
			throw NotImplementedException("ConstraintType not implemented");
		}
		}
	}
	return false;
}

static void FindForeignKeyIndexes(const ColumnList &columns, const vector<Identifier> &names,
                                  vector<PhysicalIndex> &indexes) {
	D_ASSERT(indexes.empty());
	D_ASSERT(!names.empty());
	for (auto &name : names) {
		if (!columns.ColumnExists(name)) {
			throw BinderException("column %s named in key does not exist", name);
		}
		auto &column = columns.GetColumn(name);
		if (column.Generated()) {
			throw BinderException("Failed to create foreign key: referenced column %s is a generated column",
			                      column.Name());
		}
		indexes.push_back(column.Physical());
	}
}

static void ThrowDeferredReferencedKey() {
	throw BinderException(
	    "Failed to create foreign key: the referenced PRIMARY KEY or UNIQUE constraint cannot be DEFERRED");
}

static void FindMatchingPrimaryKeyColumns(const ColumnList &columns, const vector<unique_ptr<Constraint>> &constraints,
                                          ForeignKeyConstraint &fk) {
	// find the matching primary key constraint
	bool found_constraint = false;
	bool found_deferred = false;
	// if no columns are defined, we will automatically try to bind to the primary key
	bool find_primary_key = fk.pk_columns.empty();
	if (!find_primary_key && fk.pk_columns.size() != fk.fk_columns.size()) {
		throw BinderException(
		    "Failed to create foreign key: number of referencing (%s) and referenced columns (%s) differ",
		    StringUtil::Join(fk.fk_columns, ","), StringUtil::Join(fk.pk_columns, ","));
	}
	for (auto &constr : constraints) {
		if (constr->type != ConstraintType::UNIQUE) {
			continue;
		}
		auto &unique = constr->Cast<UniqueConstraint>();
		if (find_primary_key && !unique.IsPrimaryKey()) {
			continue;
		}
		found_constraint = true;

		vector<Identifier> pk_names;
		if (unique.HasIndex()) {
			pk_names.emplace_back(columns.GetColumn(LogicalIndex(unique.GetIndex())).Name());
		} else {
			pk_names = unique.GetColumnNames();
		}
		if (find_primary_key) {
			// found matching primary key
			if (pk_names.size() != fk.fk_columns.size()) {
				auto pk_name_str = StringUtil::Join(pk_names, ",");
				auto fk_name_str = StringUtil::Join(fk.fk_columns, ",");
				throw BinderException(
				    "Failed to create foreign key: number of referencing (%s) and referenced columns (%s) differ",
				    fk_name_str, pk_name_str);
			}
			if (unique.IsDeferred()) {
				ThrowDeferredReferencedKey();
			}
			fk.pk_columns = pk_names;
			return;
		}
		if (!absl::c_is_permutation(pk_names, fk.pk_columns)) {
			continue;
		}
		if (unique.IsDeferred()) {
			// keep looking for a matching constraint that is not deferred
			found_deferred = true;
			continue;
		}
		// found match
		return;
	}
	if (found_deferred) {
		ThrowDeferredReferencedKey();
	}
	// no match found! examine why
	if (!found_constraint) {
		// no unique constraint or primary key
		string search_term = find_primary_key ? "primary key" : "primary key or unique constraint";
		throw BinderException("Failed to create foreign key: there is no %s for referenced table %s", search_term,
		                      fk.info.table);
	}
	// check if all the columns exist
	for (auto &name : fk.pk_columns) {
		bool found = columns.ColumnExists(name);
		if (!found) {
			throw BinderException("Failed to create foreign key: referenced table %s does not have a column named %s",
			                      fk.info.table, name);
		}
	}
	auto fk_names = StringUtil::Join(fk.pk_columns, ",");
	throw BinderException("Failed to create foreign key: referenced table %s does not have a primary key or unique "
	                      "constraint on the columns %s",
	                      fk.info.table, fk_names);
}

static void CheckForeignKeyTypes(const ColumnList &pk_columns, const ColumnList &fk_columns, ForeignKeyConstraint &fk) {
	D_ASSERT(fk.info.pk_keys.size() == fk.info.fk_keys.size());
	for (idx_t c_idx = 0; c_idx < fk.info.pk_keys.size(); c_idx++) {
		auto &pk_col = pk_columns.GetColumn(fk.info.pk_keys[c_idx]);
		auto &fk_col = fk_columns.GetColumn(fk.info.fk_keys[c_idx]);
		if (pk_col.Type() != fk_col.Type()) {
			throw BinderException("Failed to create foreign key: incompatible types between column %s (\"%s\") and "
			                      "column %s (\"%s\")",
			                      pk_col.Name(), pk_col.Type().ToString(), fk_col.Name(), fk_col.Type().ToString());
		}
	}
}

static EntryLookupInfo ReferencedTableLookup(SchemaCatalogEntry &schema, const ForeignKeyConstraint &fk) {
	// Resolve the table reference in the same catalog/schema as the table being
	// created, so FK references work for external catalogs (not just the default).
	EntryLookupInfo table_lookup(CatalogType::TABLE_ENTRY, QualifiedName(fk.info.table));
	QualifiedName fk_name;
	if (fk.info.schema.empty() || fk.info.schema == schema.name) {
		// a foreign key can only reference a table in the same (possibly nested) schema
		fk_name = schema.GetQualifiedName(fk.info.table);
	} else {
		fk_name = QualifiedName(Identifier::InvalidCatalog(), fk.info.schema, fk.info.table);
	}
	return EntryLookupInfo(table_lookup, fk_name);
}

static void RequireReferences(CatalogEntryRetriever &entry_retriever, CatalogEntry &entry,
                              const ForeignKeyConstraint &fk) {
	auto &role = entry_retriever.LookupRole();
	if (entry.type != CatalogType::TABLE_ENTRY ||
	    Check<AclMode::References>(entry_retriever.GetContext(), role, entry)) {
		return;
	}
	auto &table = entry.Cast<TableCatalogEntry>();
	vector<LogicalIndex> columns;
	for (auto &column : fk.pk_columns) {
		Identifier name(column);
		columns.push_back(table.GetColumnIndex(name));
	}
	Check<AclMode::References>(entry_retriever.GetContext(), role, PrivilegeTarget::Columns(table, columns)).Require();
}

static void BindCreateTableConstraints(BoundCreateTableInfo &info, CatalogEntryRetriever &entry_retriever,
                                       SchemaCatalogEntry &schema) {
	auto &create_info = info.Base();
	// If there is a foreign key constraint, resolve primary key column's index from primary key column's name
	reference_set_t<SchemaCatalogEntry> fk_schemas;
	for (idx_t i = 0; i < create_info.constraints.size(); i++) {
		auto &cond = create_info.constraints[i];
		if (cond->type != ConstraintType::FOREIGN_KEY) {
			continue;
		}
		auto &fk = cond->Cast<ForeignKeyConstraint>();
		if (fk.info.type != ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE) {
			continue;
		}
		info.AddSubDependency(AlterTableType::DROP_CONSTRAINT, Identifier(cond->constraint_name));
		if (!fk.info.pk_keys.empty() && !fk.info.fk_keys.empty()) {
			if (auto parent = entry_retriever.GetEntry(AclMode::NoRights, ReferencedTableLookup(schema, fk))) {
				RequireReferences(entry_retriever, *parent, fk);
			}
			continue;
		}
		D_ASSERT(fk.info.pk_keys.empty());
		D_ASSERT(fk.info.fk_keys.empty());
		FindForeignKeyIndexes(create_info.columns, fk.fk_columns, fk.info.fk_keys);

		// Resolve the self-reference.
		if (create_info.GetTableName() == fk.info.table) {
			fk.info.type = ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE;
			FindMatchingPrimaryKeyColumns(create_info.columns, create_info.constraints, fk);
			FindForeignKeyIndexes(create_info.columns, fk.pk_columns, fk.info.pk_keys);
			CheckForeignKeyTypes(create_info.columns, create_info.columns, fk);
			continue;
		}

		auto table_entry = entry_retriever.GetEntry(AclMode::NoRights, ReferencedTableLookup(schema, fk));
		if (table_entry->type == CatalogType::VIEW_ENTRY) {
			throw BinderException("cannot reference a VIEW with a FOREIGN KEY");
		}

		auto &pk_table_entry_ptr = table_entry->Cast<TableCatalogEntry>();
		fk.info.schema = pk_table_entry_ptr.ParentSchema(entry_retriever.GetContext()).name;
		if (pk_table_entry_ptr.schema_info != schema.GetSchemaInfo()) {
			throw BinderException("Creating foreign keys across different schemas or catalogs is not supported");
		}
		FindMatchingPrimaryKeyColumns(pk_table_entry_ptr.GetColumns(), pk_table_entry_ptr.GetConstraints(), fk);
		RequireReferences(entry_retriever, pk_table_entry_ptr, fk);
		FindForeignKeyIndexes(pk_table_entry_ptr.GetColumns(), fk.pk_columns, fk.info.pk_keys);
		CheckForeignKeyTypes(pk_table_entry_ptr.GetColumns(), create_info.columns, fk);
		if (pk_table_entry_ptr.IsDuckTable()) {
			auto &storage = pk_table_entry_ptr.GetStorage();

			if (!storage.HasForeignKeyIndex(fk.info.pk_keys, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE)) {
				auto fk_column_names = StringUtil::Join(fk.pk_columns, ",");
				throw BinderException("Failed to create foreign key on %s(%s): no UNIQUE or PRIMARY KEY constraint "
				                      "present on these columns",
				                      pk_table_entry_ptr.name, fk_column_names);
			}
		}

		D_ASSERT(fk.info.pk_keys.size() == fk.info.fk_keys.size());
		D_ASSERT(fk.info.pk_keys.size() == fk.pk_columns.size());
		D_ASSERT(fk.info.fk_keys.size() == fk.fk_columns.size());
	}
}

Identifier Binder::FreeSequenceName(CatalogTransaction transaction, SchemaCatalogEntry &schema, const Identifier &table,
                                    const Identifier &column) {
	auto taken = [&](const Identifier &name) {
		for (auto type : {CatalogType::SEQUENCE_ENTRY, CatalogType::TABLE_ENTRY, CatalogType::INDEX_ENTRY}) {
			if (schema.GetEntry(transaction, type, name)) {
				return true;
			}
		}
		return transaction.HasContext() &&
		       Catalog::GetEntry(transaction.GetContext(),
		                         EntryLookupInfo(CatalogType::SEQUENCE_ENTRY, QualifiedName(name)),
		                         OnEntryNotFound::RETURN_NULL);
	};
	auto stem = table.GetIdentifierName() + "_" + column.GetIdentifierName() + "_seq";
	Identifier candidate(stem);
	for (idx_t suffix = 1; taken(candidate); suffix++) {
		candidate = Identifier(stem + to_string(suffix));
	}
	return candidate;
}

bool Binder::DefaultNamesSequence(const ColumnDefinition &column, const QualifiedName &sequence,
                                  const IdentifierEquality &equals) {
	if (!column.HasDefaultValue() || column.DefaultValue().GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &function = column.DefaultValue().Cast<FunctionExpression>();
	auto &arguments = function.GetArguments();
	if (!(function.GetQualifiedName().Name() == Identifier("nextval")) || arguments.size() != 1) {
		return false;
	}
	reference<const ParsedExpression> argument = arguments[0].GetExpression();
	while (argument.get().GetExpressionClass() == ExpressionClass::CAST) {
		argument = argument.get().Cast<CastExpression>().Child();
	}
	if (argument.get().GetExpressionClass() != ExpressionClass::CONSTANT) {
		return false;
	}
	auto &literal = argument.get().Cast<ConstantExpression>().GetLiteral();
	if (literal.IsNull()) {
		return false;
	}
	auto named = QualifiedName::Parse(literal.ToValue().ToString());
	return (named.Catalog().empty() || equals(named.Catalog(), sequence.Catalog())) &&
	       (named.Schema().empty() || equals(named.Schema(), sequence.Schema())) &&
	       equals(named.Name(), sequence.Name());
}

static void BindSerialSequences(ClientContext &context, SchemaCatalogEntry &schema, BoundCreateTableInfo &result) {
	auto &table = result.Base();
	auto &catalog = schema.ParentCatalog();
	auto transaction = catalog.GetCatalogTransaction(context);
	IdentifierEquality equals(catalog.IsCaseSensitive());
	for (auto &serial_column : table.serial_columns) {
		BoundSerialSequence serial;
		serial.column = serial_column;
		serial.name = Binder::FreeSequenceName(transaction, schema, table.GetTableName(), serial_column);
		auto sequence = schema.GetQualifiedName(serial.name);
		vector<unique_ptr<ParsedExpression>> arguments;
		arguments.push_back(ConstantExpression::String(
		    Binder::SequenceText(schema.GetParentSchemaPath().empty() ? QualifiedName(serial.name) : sequence)));
		table.columns.GetColumnMutable(serial_column)
		    .SetDefaultValue(make_uniq<FunctionExpression>(Identifier("nextval"), std::move(arguments)));
		for (auto &column : table.columns.Physical()) {
			if (Binder::DefaultNamesSequence(column, sequence, equals)) {
				serial.dependents.push_back(column.Name());
			}
		}
		result.serial_sequences.push_back(std::move(serial));
	}
}

static bool NamesUserType(const LogicalType &type, idx_t oid) {
	if (type.HasExtensionInfo()) {
		auto &properties = type.GetExtensionInfo()->properties;
		auto entry = properties.find(ExtensionTypeInfo::CATALOG_OID_PROPERTY);
		if (entry != properties.end()) {
			return entry->second.GetValue<idx_t>() == oid;
		}
	}
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
		for (auto &child : StructType::GetChildTypes(type)) {
			if (NamesUserType(child.second, oid)) {
				return true;
			}
		}
		return false;
	case LogicalTypeId::UNION:
		for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
			if (NamesUserType(UnionType::GetMemberType(type, i), oid)) {
				return true;
			}
		}
		return false;
	case LogicalTypeId::LIST:
		return NamesUserType(ListType::GetChildType(type), oid);
	case LogicalTypeId::ARRAY:
		return NamesUserType(ArrayType::GetChildType(type), oid);
	case LogicalTypeId::MAP:
		return NamesUserType(MapType::KeyType(type), oid) || NamesUserType(MapType::ValueType(type), oid);
	default:
		return false;
	}
}

static bool NamesPendingSerialSequence(BoundCreateTableInfo &info, const Identifier &column) {
	IdentifierEquality equals(info.Base().columns.IsCaseSensitive());
	for (auto &serial : info.serial_sequences) {
		for (auto &dependent : serial.dependents) {
			if (equals(dependent, column)) {
				return true;
			}
		}
	}
	return false;
}

unique_ptr<BoundCreateTableInfo> Binder::BindCreateTableInfo(unique_ptr<CreateInfo> info, SchemaCatalogEntry &schema,
                                                             vector<unique_ptr<Expression>> &bound_defaults,
                                                             AlterBindMode bind_mode) {
	auto result = make_uniq<BoundCreateTableInfo>(schema, std::move(info));
	auto &base = result->Base();
	const auto previous_dependencies = std::move(base.dependencies);
	base.dependencies = LogicalDependencyList();
	auto &dependencies = base.dependencies;
	dependencies.AddDependency(schema);
	auto &catalog = schema.ParentCatalog();
	base.columns.SetCaseSensitive(catalog.IsCaseSensitive());
	optional_ptr<StorageManager> storage_manager;
	if (catalog.IsDuckCatalog() && !catalog.InMemory()) {
		storage_manager = StorageManager::Get(catalog);
	}

	vector<unique_ptr<BoundConstraint>> bound_constraints;
	if (base.query) {
		// construct the result object
		auto query_obj = Bind(*base.query);
		base.query.reset();
		result->query = std::move(query_obj.plan);

		// construct the set of columns based on the names and types of the query
		auto &names = query_obj.names;
		auto &sql_types = query_obj.types;
		// e.g. create table (col1 ,col2) as QUERY
		// col1 and col2 are the target_col_names
		auto target_col_names = base.columns.GetColumnNames();
		// TODO check  types and target_col_names are mismatch in size
		D_ASSERT(names.size() == sql_types.size());
		base.columns.SetAllowDuplicates(true);
		if (!target_col_names.empty()) {
			if (target_col_names.size() > sql_types.size()) {
				throw BinderException("Target table has more column names than query result.");
			} else if (target_col_names.size() < sql_types.size()) {
				// filled the target_col_names with the name of query names
				for (idx_t i = target_col_names.size(); i < sql_types.size(); i++) {
					target_col_names.emplace_back(names[i]);
				}
			}
			ColumnList new_columns(false, base.columns.IsCaseSensitive());
			for (idx_t i = 0; i < target_col_names.size(); i++) {
				new_columns.AddColumn(ColumnDefinition(Identifier(target_col_names[i]), sql_types[i]));
			}
			base.columns = std::move(new_columns);
		} else {
			const auto case_sensitive = base.columns.IsCaseSensitive();
			identifier_set_t taken(names.begin(), names.end(), 0, IdentifierHashFunction(case_sensitive),
			                       IdentifierEquality(case_sensitive));
			identifier_set_t used(0, IdentifierHashFunction(case_sensitive), IdentifierEquality(case_sensitive));
			for (idx_t i = 0; i < names.size(); i++) {
				auto name = names[i];
				for (idx_t n = 1; !used.insert(name).second; n++) {
					Identifier candidate(names[i].GetIdentifierName() + "_" + to_string(n));
					if (taken.insert(candidate).second) {
						name = std::move(candidate);
					}
				}
				base.columns.AddColumn(ColumnDefinition(std::move(name), sql_types[i]));
			}
		}

		// Bind all types
		auto type_binder = Binder::CreateBinder(context, *this);
		type_binder->SetSearchPath(result->schema.catalog, result->schema.name);
		for (idx_t i = 0; i < base.columns.PhysicalColumnCount(); i++) {
			auto &column = base.columns.GetColumnMutable(PhysicalIndex(i));
			type_binder->BindLogicalType(column.TypeMutable());
		}

	} else {
		SetCatalogLookupCallback([&dependencies, &subdependency = result->subdependency, &schema](CatalogEntry &entry) {
			if (!DependencyManager::CanDepend(schema.ParentCatalog(), entry.ParentCatalog())) {
				return;
			}

			if (entry.type == CatalogType::TYPE_ENTRY && entry.internal) {
				// Don't register dependencies on internal types
				return;
			}

			LogicalDependency dependency(entry);
			if (subdependency.alter != AlterTableType::INVALID) {
				dependency.subdependencies.insert(subdependency);
			}
			dependencies.AddDependency(dependency);
		});

		// Bind all physical column types
		auto type_binder = Binder::CreateBinder(context, *this);
		type_binder->SetSearchPath(result->schema.catalog, result->schema.name);
		const bool column_types_are_dependencies = catalog.Compatibility() == SqlCompatibility::POSTGRES;
		auto dependency_manager = catalog.GetDependencyManager();
		for (idx_t i = 0; i < base.columns.PhysicalColumnCount(); i++) {
			auto &column = base.columns.GetColumnMutable(PhysicalIndex(i));
			result->AddSubDependency(AlterTableType::REMOVE_COLUMN, column.Name());
			type_binder->BindLogicalType(column.TypeMutable());
			if (!column_types_are_dependencies) {
				continue;
			}
			for (auto &previous : previous_dependencies.Set()) {
				if (previous.entry.type != CatalogType::TYPE_ENTRY || !NamesUserType(column.Type(), previous.oid)) {
					continue;
				}
				auto current = previous;
				if (dependency_manager && previous.catalog == catalog.GetName()) {
					current = dependency_manager->WithCurrentNames(catalog.GetCatalogTransaction(context), previous);
				}
				EntryLookupInfo lookup(
				    CatalogType::TYPE_ENTRY,
				    QualifiedName::FromCatalogSchema(current.catalog, current.entry.schema_path, current.entry.name));
				type_binder->EntryRetriever().GetEntry(AclMode::NoRights, lookup, OnEntryNotFound::RETURN_NULL);
			}
		}

		auto &config = DBConfig::Get(catalog.GetAttached());
		VerifyCompressionType(context, storage_manager, config, *result);
		CreateColumnDependencyManager(*result);
		if (bind_mode != AlterBindMode::SKIP_BINDING) {
			// bind the generated column expressions
			BindGeneratedColumns(*result, bind_mode == AlterBindMode::BIND_ON_CREATE);
		}
		// bind any constraints
		if (catalog.Compatibility() == SqlCompatibility::POSTGRES) {
			NameConstraints(base);
		}
		BindCreateTableConstraints(*result, entry_retriever, schema);

		if (AnyConstraintReferencesGeneratedColumn(base)) {
			throw BinderException("Constraints on virtual generated columns are not supported");
		}
		auto constraint_binder = CreateTableBinder(context, schema, this);
		bound_constraints = constraint_binder->BindNewConstraints(*result);
		for (auto &constraint : base.constraints) {
			VerifyConstraintCheckModeStorageVersion(*constraint, catalog, base.temporary);
		}
		if (bind_mode != AlterBindMode::SKIP_BINDING) {
			BindSerialSequences(context, schema, *result);
			for (auto &column : base.columns.Physical()) {
				result->AddSubDependency(AlterTableType::SET_DEFAULT, column.Name());
				if (NamesPendingSerialSequence(*result, column.Name())) {
					continue;
				}
				BindDefaultValue(column, bound_defaults, schema);
			}
		}
	}

	for (auto &column : base.columns.Physical()) {
		if (TypeVisitor::Contains(column.Type(), LogicalTypeId::TYPE)) {
			throw InvalidInputException("A table cannot be created with a 'TYPE' column");
		}
	}

	if (base.columns.PhysicalColumnCount() == 0 && schema.catalog.IsDuckCatalog()) {
		throw BinderException("Creating a table without physical (non-generated) columns is not supported");
	}

#ifdef DEBUG
	// Ensure all types are bound
	for (idx_t i = 0; i < base.columns.LogicalColumnCount(); i++) {
		auto &column = base.columns.GetColumn(LogicalIndex(i));
		if (TypeVisitor::Contains(column.Type(), LogicalTypeId::UNBOUND)) {
			throw InternalException("Unbound type remaining in column %s during Create Table bind", column.Name());
		}
	}
#endif

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	return result;
}

unique_ptr<BoundCreateTableInfo> Binder::BindCreateTableInfo(unique_ptr<CreateInfo> info) {
	auto &base = info->Cast<CreateTableInfo>();
	auto &schema = BindCreateSchema(base);
	return BindCreateTableInfo(std::move(info), schema, AlterBindMode::BIND_ON_CREATE);
}

} // namespace duckdb
