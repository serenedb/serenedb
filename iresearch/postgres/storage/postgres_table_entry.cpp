#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/containers/reserve.hpp"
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
#include "iresearch/pg/serialize.hpp"
#include "iresearch/pg/types/mapping.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

PostgresTableEntry::PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info)
    : TableCatalogEntry(catalog, schema, info), columns(false, info.columns.IsCaseSensitive()) {
	irs::containers::ReserveMore(postgres_names, info.columns.LogicalColumnCount());
	irs::containers::ReserveMore(postgres_types, info.columns.LogicalColumnCount());
	for (auto &created : info.columns.Logical()) {
		auto col = created.Copy();
		if (col.GetType().HasAlias() && !PostgresUtils::IsBuiltinType(col.GetType())) {
			col.TypeMutable() = PostgresUtils::RemoveAlias(col.GetType());
		}
		if (const auto sql = col.DefaultSQL(); !sql.IsNull()) {
			col.SetRemoteDefault(StringValue::Get(sql));
		}
		postgres_types.push_back(PostgresUtils::CreateEmptyPostgresType(col.GetType()));
		postgres_names.push_back(col.GetName().GetIdentifierName());
		columns.AddColumn(std::move(col));
	}
	approx_num_pages.store(0, std::memory_order_release);
}

PostgresTableEntry::PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, PostgresTableInfo &info)
    : TableCatalogEntry(catalog, schema, *info.create_info), columns(std::move(info.create_info->columns)),
      postgres_types(std::move(info.postgres_types)), postgres_names(std::move(info.postgres_names)),
      unique_ctid(info.unique_ctid) {
	D_ASSERT(postgres_types.size() == columns.LogicalColumnCount());
	approx_num_pages.store(info.approx_num_pages, std::memory_order_release);
}

const ColumnList &PostgresTableEntry::GetColumns() const {
	return columns;
}

std::unique_ptr<BaseStatistics> PostgresTableEntry::GetStatistics(ClientContext &context, column_t column_id) {
	return nullptr;
}

void PostgresTableEntry::BindUpdateConstraints(Binder &binder, LogicalGet &, LogicalProjection &, LogicalUpdate &,
                                               ClientContext &) {
}

TableFunction PostgresTableEntry::GetScanFunction(ClientContext &context, std::unique_ptr<FunctionData> &bind_data) {
	auto &pg_catalog = catalog.Cast<PostgresCatalog>();
	auto &transaction = Transaction::Get(context, catalog).Cast<PostgresTransaction>();

	auto result = std::make_unique<PostgresBindData>(context);

	result->schema_name = ParentSchemaName().GetIdentifierName();
	result->table_name = name.GetIdentifierName();
	result->attach_path = pg_catalog.attach_path;
	result->catalog_name = pg_catalog.GetName();
	result->qualified_table_name = QualifiedName(ParentCatalog().GetName(), ParentSchemaName(), name);
	result->context_ptr = transaction.context;
	result->types.reserve(columns.LogicalColumnCount());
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
	if (pg_type.info == PostgresTypeAnnotation::CAST_TO_VARCHAR || pg_type.oid == irs::pg::kJsonb) {
		return true;
	}
	switch (type.id()) {
	case LogicalTypeId::LIST: {
		if (pg_type.children.empty()) {
			return false;
		}
		auto &child_type = ListType::GetChildType(type);
		if (child_type.id() != LogicalTypeId::LIST &&
		    (pg_type.children[0].oid == 0 ||
		     (child_type.id() == LogicalTypeId::STRUCT && irs::pg::Type2Oid(child_type) == irs::pg::kRecord))) {
			return true;
		}
		return CopyRequiresText(child_type, pg_type.children[0]);
	}
	case LogicalTypeId::STRUCT: {
		if (const auto oid = irs::pg::Type2Oid(type); oid != irs::pg::kRecord) {
			return oid == irs::pg::kText;
		}
		auto &children = StructType::GetChildTypes(type);
		if (pg_type.children.size() != children.size()) {
			return true;
		}
		for (idx_t c = 0; c < children.size(); c++) {
			auto &child_type = children[c].second;
			if (pg_type.children[c].oid == 0 ||
			    (child_type.id() == LogicalTypeId::STRUCT && irs::pg::Type2Oid(child_type) == irs::pg::kRecord) ||
			    CopyRequiresText(child_type, pg_type.children[c])) {
				return true;
			}
		}
		return false;
	}
	default:
		return false;
	}
}

static irs::pg::RemoteType ToRemoteType(const PostgresType &pg_type) {
	irs::pg::RemoteType result {.oid = static_cast<uint32_t>(pg_type.oid)};
	result.children.reserve(pg_type.children.size());
	for (auto &child : pg_type.children) {
		result.children.push_back(ToRemoteType(child));
	}
	return result;
}

std::vector<irs::pg::RemoteType> PostgresTableEntry::GetRemoteTypes(std::span<const PhysicalIndex> written) const {
	std::vector<irs::pg::RemoteType> result;
	result.reserve(written.size());
	for (const auto column : written) {
		result.push_back(ToRemoteType(postgres_types[column.index]));
	}
	return result;
}

std::string PostgresTableEntry::SelectColumns(std::span<const PhysicalIndex> written) const {
	return absl::StrCat("SELECT ", written.empty() ? "*" : "",
	                    absl::StrJoin(written, ", ",
	                                  [&](std::string *out, const PhysicalIndex &column) {
		                                  absl::StrAppend(out, PostgresUtils::WriteIdentifier(postgres_names[column.index]));
	                                  }),
	                    " FROM ", PostgresUtils::WriteIdentifier(ParentSchemaName().GetIdentifierName()), ".",
	                    PostgresUtils::WriteIdentifier(name.GetIdentifierName()));
}

[[noreturn]] static void ThrowColumnsChanged(ClientContext &context, const PostgresTableEntry &table,
                                             std::string_view changed_type) {
	PostgresClearCacheFunction::ClearPostgresCaches(context);
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
	                ERR_MSG(changed_type.empty() ? "the columns" : "the type of column \"", changed_type,
	                        changed_type.empty() ? "" : "\"", " of \"", table.name.GetIdentifierName(), "\" changed"),
	                ERR_HINT("Repeat the query."));
}

void PostgresTableEntry::CheckColumns(ClientContext &context, const irs::pg::Result &described,
                                      std::span<const PhysicalIndex> written) const {
	const auto fields = described.Fields();
	if (fields.empty()) {
		return;
	}
	const auto count = written.empty() ? postgres_names.size() : written.size();
	if (fields.size() != count) [[unlikely]] {
		ThrowColumnsChanged(context, *this, {});
	}
	for (idx_t i = 0; i < count; i++) {
		const auto column = written.empty() ? i : written[i].index;
		if (fields[i].name != postgres_names[column]) [[unlikely]] {
			ThrowColumnsChanged(context, *this, {});
		}
		if (!PostgresUtils::KeepsType(columns.GetColumn(LogicalIndex(column)).GetType(), postgres_types[column],
		                              fields[i])) [[unlikely]] {
			ThrowColumnsChanged(context, *this, postgres_names[column]);
		}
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
