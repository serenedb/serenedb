#include "iresearch/postgres/storage/postgres_type_set.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

#include <ranges>

#include "iresearch/main/client_context.hpp"

#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parser.hpp"

#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_schema_entry.hpp"
#include "iresearch/postgres/storage/postgres_type_entry.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"

namespace duckdb {
namespace {

template <typename Create>
void LoadGroupedByOid(PostgresResult &result, idx_t start, idx_t end, Create create) {
	idx_t group_start = start;
	idx_t current_oid = idx_t(-1);
	for (idx_t row = start; row < end; row++) {
		auto oid = result.GetInt64(row, 1);
		if (oid != current_oid) {
			if (row > group_start) {
				create(group_start, row);
			}
			group_start = row;
			current_oid = oid;
		}
	}
	if (end > group_start) {
		create(group_start, end);
	}
}

} // namespace

struct PGTypeInfo {
	idx_t oid;
	idx_t typrelid;
	std::string name;
};

PostgresTypeSet::PostgresTypeSet(PostgresSchemaEntry &schema, std::unique_ptr<PostgresResultSlice> enum_result_p,
                                 std::unique_ptr<PostgresResultSlice> composite_type_result_p)
    : PostgresInSchemaSet(schema, !enum_result_p && !composite_type_result_p), enum_result(std::move(enum_result_p)),
      composite_type_result(std::move(composite_type_result_p)) {
}

std::string PostgresTypeSet::GetInitializeEnumsQuery(PostgresVersion version, const std::vector<std::string> &schemas,
                                                std::string_view type_name) {
	if (version.major_v < 8 || (version.major_v == 8 && version.minor_v < 3)) {
		// pg_enum support has been present since v8.3 - https://www.postgresql.org/docs/8.3/catalog-pg-enum.html
		// for older postgres versions we don't support enums instead
		return R"(
SELECT 0 AS oid, 0 AS enumtypid, '' AS typname, '' AS enumlabel
LIMIT 0;
)";
	}
	constexpr std::string_view base_query = R"(
SELECT n.oid, enumtypid, typname, enumlabel
FROM pg_enum e
JOIN pg_type t ON e.enumtypid = t.oid
JOIN pg_namespace AS n ON (typnamespace=n.oid)
${CONDITION}
ORDER BY n.oid, enumtypid, enumsortorder;
)";
	const bool has_schemas = !schemas.empty();
	const bool has_type = has_schemas && !type_name.empty();
	const auto condition =
	    absl::StrCat(has_schemas ? "WHERE n.nspname IN (" : "",
	                 has_schemas ? PostgresUtils::WriteLiteralsCommaSeparated(schemas) : "", has_schemas ? ")" : "",
	                 has_type ? " AND typname=" : "", has_type ? PostgresUtils::WriteLiteral(type_name) : "");
	return absl::StrReplaceAll(base_query, {{"${CONDITION}", condition}});
}

optional_ptr<CatalogEntry> PostgresTypeSet::CreateEnum(PostgresTransaction &transaction, PostgresResult &result,
                                                       idx_t start_row, idx_t end_row) {
	PostgresType postgres_type;
	CreateTypeInfo info;
	postgres_type.oid = result.GetInt64(start_row, 1);
	info.SetTypeName(Identifier(result.GetString(start_row, 2)));
	// construct the enum
	idx_t enum_count = end_row - start_row;
	Vector duckdb_levels(LogicalType::VARCHAR, enum_count);
	for (idx_t enum_idx = 0; enum_idx < enum_count; enum_idx++) {
		duckdb_levels.SetValue(enum_idx, result.GetString(start_row + enum_idx, 3));
	}
	info.type = LogicalType::ENUM(duckdb_levels, enum_count).WithAlias(info.GetTypeName().GetIdentifierName());
	auto type_entry = std::make_shared<PostgresTypeEntry>(catalog, schema, info, postgres_type);
	return CreateEntry(transaction, std::move(type_entry));
}

std::string PostgresTypeSet::GetInitializeCompositesQuery(const std::vector<std::string> &schemas, std::string_view type_name) {
	constexpr std::string_view base_query = R"(
SELECT n.oid, t.typrelid AS id, t.typname as type, pg_attribute.attname, sub_type.typname,
       sub_type_ns.nspname AS sub_type_schema, sub_type.typtype AS sub_type_kind,
       sub_elem_type.typtype AS sub_element_kind, pg_class.relkind
FROM pg_type t
JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
JOIN pg_class ON pg_class.oid = t.typrelid
JOIN pg_attribute ON attrelid=t.typrelid
JOIN pg_type sub_type ON (pg_attribute.atttypid=sub_type.oid)
JOIN pg_catalog.pg_namespace sub_type_ns ON sub_type_ns.oid = sub_type.typnamespace
LEFT JOIN pg_type sub_elem_type ON sub_type.typelem = sub_elem_type.oid
WHERE pg_class.relkind IN ('c', 'r', 'v', 'm', 'f', 'p')
AND t.typtype='c'
AND pg_attribute.attnum > 0
AND NOT pg_attribute.attisdropped
${CONDITION}
ORDER BY n.oid, t.oid, attrelid, attnum;
)";
	const bool has_schemas = !schemas.empty();
	const bool has_type = has_schemas && !type_name.empty();
	const auto condition =
	    absl::StrCat(has_schemas ? "AND n.nspname IN (" : "",
	                 has_schemas ? PostgresUtils::WriteLiteralsCommaSeparated(schemas) : "", has_schemas ? ")" : "",
	                 has_type ? " AND t.typname=" : "", has_type ? PostgresUtils::WriteLiteral(type_name) : "");
	return absl::StrReplaceAll(base_query, {{"${CONDITION}", condition}});
}

optional_ptr<CatalogEntry> PostgresTypeSet::CreateCompositeType(PostgresTransaction &transaction,
                                                                PostgresResult &result, idx_t start_row,
                                                                idx_t end_row) {
	PostgresType postgres_type;
	CreateTypeInfo info;
	postgres_type.oid = result.GetInt64(start_row, 1);
	info.SetTypeName(Identifier(result.GetString(start_row, 2)));

	child_list_t<LogicalType> child_types;
	child_types.reserve(end_row - start_row);
	postgres_type.children.reserve(end_row - start_row);
	for (idx_t row = start_row; row < end_row; row++) {
		auto type_name = result.GetString(row, 3);
		PostgresTypeData type_data;
		type_data.type_name = result.GetString(row, 4);
		type_data.type_schema = result.GetString(row, 5);
		const auto sub_type_kind = result.GetStringRef(row, 6);
		type_data.type_kind = sub_type_kind.GetSize() == 0 ? 0 : sub_type_kind.GetData()[0];
		if (!result.IsNull(row, 7)) {
			const auto sub_element_kind = result.GetStringRef(row, 7);
			type_data.element_kind = sub_element_kind.GetSize() == 0 ? 0 : sub_element_kind.GetData()[0];
		}
		PostgresType child_type;
		child_types.push_back(
		    std::make_pair(Identifier(type_name),
		              PostgresUtils::TypeToLogicalType(&transaction, &schema, type_data, child_type)));
		postgres_type.children.push_back(std::move(child_type));
	}
	info.type = LogicalType::STRUCT(std::move(child_types)).WithAlias(info.GetTypeName().GetIdentifierName());
	auto type_entry = std::make_shared<PostgresTypeEntry>(catalog, schema, info, postgres_type);
	type_entry->internal = result.GetStringRef(start_row, 8) != string_t("c");
	return CreateEntry(transaction, std::move(type_entry));
}

void PostgresTypeSet::LoadEntries(ClientContext &context, PostgresTransaction &transaction) {
	if (enum_result && composite_type_result) {
		auto &enum_r = enum_result->GetResult();
		LoadGroupedByOid(enum_r, enum_result->start, enum_result->end,
		                 [&](idx_t s, idx_t e) { CreateEnum(transaction, enum_r, s, e); });
		auto &comp_r = composite_type_result->GetResult();
		LoadGroupedByOid(comp_r, composite_type_result->start, composite_type_result->end,
		                 [&](idx_t s, idx_t e) { CreateCompositeType(transaction, comp_r, s, e); });
		enum_result.reset();
		composite_type_result.reset();
		return;
	}
	if (PostgresUtils::UseInformationSchemaIntrospection(context)) {
		return;
	}
	auto pg_version = catalog.Cast<PostgresCatalog>().GetPostgresVersion();
	std::vector<std::string> schemas {schema.name.GetIdentifierName()};
	if (auto enum_res = transaction.Query(GetInitializeEnumsQuery(pg_version, schemas))) {
		LoadGroupedByOid(*enum_res, 0, enum_res->Count(),
		                 [&](idx_t s, idx_t e) { CreateEnum(transaction, *enum_res, s, e); });
	}
	if (auto comp_res = transaction.Query(GetInitializeCompositesQuery(schemas))) {
		LoadGroupedByOid(*comp_res, 0, comp_res->Count(),
		                 [&](idx_t s, idx_t e) { CreateCompositeType(transaction, *comp_res, s, e); });
	}
}

optional_ptr<CatalogEntry> PostgresTypeSet::ReloadEntry(PostgresTransaction &transaction, const std::string &type_name) {
	if (PostgresUtils::UseInformationSchemaIntrospection(*transaction.GetContext())) {
		return nullptr;
	}
	auto pg_version = catalog.Cast<PostgresCatalog>().GetPostgresVersion();
	std::vector<std::string> schemas {schema.name.GetIdentifierName()};
	auto enum_res = transaction.Query(GetInitializeEnumsQuery(pg_version, schemas, type_name));
	if (enum_res && enum_res->Count() > 0) {
		return CreateEnum(transaction, *enum_res, 0, enum_res->Count());
	}
	auto comp_res = transaction.Query(GetInitializeCompositesQuery(schemas, type_name));
	if (comp_res && comp_res->Count() > 0) {
		return CreateCompositeType(transaction, *comp_res, 0, comp_res->Count());
	}
	return nullptr;
}

std::string GetCreateTypeSQL(CreateTypeInfo &info) {
	const auto type_name = PostgresUtils::WriteIdentifier(info.GetTypeName().GetIdentifierName());
	switch (info.type.id()) {
	case LogicalTypeId::ENUM:
		return absl::StrCat("CREATE TYPE ", type_name, " AS ENUM(",
		                    absl::StrJoin(std::views::iota(idx_t {0}, EnumType::GetSize(info.type)), ", ",
		                                  [&](std::string *out, idx_t i) {
			                                  absl::StrAppend(out, PostgresUtils::WriteLiteral(
			                                                           EnumType::GetString(info.type, i).AsView()));
		                                  }),
		                    ")");
	case LogicalTypeId::STRUCT:
		return absl::StrCat(
		    "CREATE TYPE ", type_name, " AS (",
		    absl::StrJoin(StructType::GetChildTypes(info.type), ", ",
		                  [](std::string *out, const std::pair<Identifier, LogicalType> &child) {
			                  absl::StrAppend(out, PostgresUtils::WriteIdentifier(child.first.GetIdentifierName()), " ",
			                                  PostgresUtils::TypeToString(child.second));
		                  }),
		    ")");
	default:
		throw BinderException("Unsupported type for CREATE TYPE in Postgres");
	}
}

optional_ptr<CatalogEntry> PostgresTypeSet::CreateType(PostgresTransaction &transaction, CreateTypeInfo &info) {
	auto &conn = transaction.GetConnection();

	info.type = PostgresUtils::ToPostgresType(info.type);
	auto create_sql = GetCreateTypeSQL(info);
	conn.Execute(transaction.GetContext(), create_sql);
	info.type = info.type.WithAlias(info.GetTypeName().GetIdentifierName());
	auto pg_type = PostgresUtils::CreateEmptyPostgresType(info.type);
	auto type_entry = std::make_shared<PostgresTypeEntry>(catalog, schema, info, pg_type);
	transaction.StageCatalogChange(*this);
	return CreateEntry(transaction, std::move(type_entry));
}

} // namespace duckdb
