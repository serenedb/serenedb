#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/postgres/storage/postgres_table_entry.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/table_storage_info.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/postgres/postgres_filter_pushdown.hpp"
#include "iresearch/postgres/postgres_scanner.hpp"

namespace duckdb {

PostgresTableEntry::PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info)
    : TableCatalogEntry(catalog, schema, info), columns(std::move(info.columns)) {
	for (idx_t c = 0; c < columns.LogicalColumnCount(); c++) {
		auto &col = columns.GetColumnMutable(LogicalIndex(c));
		if (col.GetType().HasAlias()) {
			col.TypeMutable() = PostgresUtils::RemoveAlias(col.GetType());
		}
		postgres_types.push_back(PostgresUtils::CreateEmptyPostgresType(col.GetType()));
		postgres_names.push_back(col.GetName().GetIdentifierName());
	}
	approx_num_pages.store(0, std::memory_order_release);
}

PostgresTableEntry::PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, PostgresTableInfo &info)
    : TableCatalogEntry(catalog, schema, *info.create_info), columns(std::move(info.create_info->columns)),
      postgres_types(std::move(info.postgres_types)), postgres_names(std::move(info.postgres_names)) {
	D_ASSERT(postgres_types.size() == columns.LogicalColumnCount());
	approx_num_pages.store(info.approx_num_pages, std::memory_order_release);
}

const ColumnList &PostgresTableEntry::GetColumns() const {
	return columns;
}

unique_ptr<BaseStatistics> PostgresTableEntry::GetStatistics(ClientContext &context, column_t column_id) {
	return nullptr;
}

void PostgresTableEntry::BindUpdateConstraints(Binder &binder, LogicalGet &, LogicalProjection &, LogicalUpdate &,
                                               ClientContext &) {
}

TableFunction PostgresTableEntry::GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) {
	auto &pg_catalog = catalog.Cast<PostgresCatalog>();
	auto &transaction = Transaction::Get(context, catalog).Cast<PostgresTransaction>();

	auto result = make_uniq<PostgresBindData>(context);

	result->schema_name = ParentSchemaName().GetIdentifierName();
	result->table_name = name.GetIdentifierName();
	result->dsn = transaction.GetDSN();
	result->attach_path = pg_catalog.attach_path;
	result->catalog_name = pg_catalog.GetName();
	result->qualified_table_name = QualifiedName(ParentCatalog().GetName(), ParentSchemaName(), name);
	result->context_ptr = transaction.context;
	for (auto &col : columns.Logical()) {
		result->types.push_back(col.GetType());
	}
	result->names = postgres_names;
	result->postgres_types = postgres_types;
	result->read_only = transaction.IsReadOnly();
	result->type_config = PostgresTypeConfig::FromContext(context);
	PostgresScanFunction::PrepareBind(pg_catalog.GetPostgresVersion(), context, *result,
	                                  approx_num_pages.load(std::memory_order_acquire), pg_catalog);

	bind_data = std::move(result);
	auto function = PostgresScanFunction();
	Value filter_pushdown;
	if (context.TryGetCurrentSetting("pg_experimental_filter_pushdown", filter_pushdown)) {
		function.filter_pushdown = BooleanValue::Get(filter_pushdown);
	}
	if (function.filter_pushdown) {
		function.pushdown_expression = PostgresFilterPushdown::CanPushExpressionDown;
		function.supports_pushdown_filter = PostgresFilterPushdown::SupportsPushdownFilter;
	}
	return function;
}

TableStorageInfo PostgresTableEntry::GetStorageInfo(ClientContext &context) {
	TableStorageInfo result;
	result.cardinality = 0;
	// get index info based on constraints
	for (auto &constraint : constraints) {
		if (constraint->type != ConstraintType::UNIQUE) {
			continue;
		}
		IndexInfo info;
		auto &unique = constraint->Cast<UniqueConstraint>();
		info.is_unique = true;
		info.is_primary = unique.IsPrimaryKey();
		info.is_foreign = false;
		if (unique.HasIndex()) {
			info.column_set.insert(unique.GetIndex().index);
		} else {
			for (auto &name : unique.GetColumnNames()) {
				info.column_set.insert(columns.GetColumn(name).Logical().index);
			}
		}
		result.index_info.push_back(std::move(info));
	}
	return result;
}

static bool CopyRequiresText(const LogicalType &type, const PostgresType &pg_type) {
	if (pg_type.info != PostgresTypeAnnotation::STANDARD || type.id() == LogicalTypeId::BIT) {
		return true;
	}
	if (type.HasAlias() && pg_type.oid != 0 && pg_type.oid < PostgresUtils::FIRST_GENBKI_OBJECT_ID) {
		return true;
	}
	switch (type.id()) {
	case LogicalTypeId::LIST: {
		D_ASSERT(pg_type.children.size() == 1);
		auto &child_type = ListType::GetChildType(type);
		if (child_type.id() != LogicalTypeId::LIST) {
			if (!PostgresUtils::SupportedPostgresOid(child_type)) {
				return true;
			}
			if (pg_type.children[0].oid != PostgresUtils::ToPostgresOid(child_type)) {
				return true;
			}
		}
		if (CopyRequiresText(child_type, pg_type.children[0])) {
			return true;
		}
		return false;
	}
	case LogicalTypeId::STRUCT: {
		auto &children = StructType::GetChildTypes(type);
		D_ASSERT(children.size() == pg_type.children.size());
		for (idx_t c = 0; c < pg_type.children.size(); c++) {
			if (!PostgresUtils::SupportedPostgresOid(children[c].second)) {
				return true;
			}
			if (CopyRequiresText(children[c].second, pg_type.children[c])) {
				return true;
			}
		}
		return false;
	}
	default:
		return false;
	}
}

PostgresCopyFormat PostgresTableEntry::GetCopyFormat(ClientContext &context) {
	Value use_binary_copy;
	if (context.TryGetCurrentSetting("pg_use_binary_copy", use_binary_copy)) {
		if (!BooleanValue::Get(use_binary_copy)) {
			return PostgresCopyFormat::TEXT;
		}
	}
	D_ASSERT(postgres_types.size() == columns.LogicalColumnCount());
	for (idx_t c = 0; c < postgres_types.size(); c++) {
		if (CopyRequiresText(columns.GetColumn(LogicalIndex(c)).GetType(), postgres_types[c])) {
			return PostgresCopyFormat::TEXT;
		}
	}
	return PostgresCopyFormat::BINARY;
}

dbconnector::attached::AttachedTable PostgresTableEntry::Lookup(ClientContext &ctx, QualifiedName name) {
	using namespace dbconnector::attached;

	AttachedTable table = AttachedTable::Lookup(ctx, "postgres", name);
	if (!table) {
		throw InvalidInputException("Attached PostgreSQL table, name: %s is not found in the specified client session",
		                            name.ToString());
	}
	return table;
}

} // namespace duckdb
