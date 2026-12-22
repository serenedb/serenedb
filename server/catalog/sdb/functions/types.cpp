#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

#include <magic_enum/magic_enum.hpp>
#include <span>

namespace duckdb {
namespace {

struct ListedType {
	SchemaCatalogEntry &schema;
	TypeCatalogEntry &entry;
	const FunctionSignature &constructor;
	std::optional<int64_t> oid;
};

std::optional<std::string_view> ListTypeCategory(LogicalTypeId type) {
	switch (type) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
		return "NUMERIC";
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return "DATETIME";
	case LogicalTypeId::CHAR:
	case LogicalTypeId::VARCHAR:
		return "STRING";
	case LogicalTypeId::BOOLEAN:
		return "BOOLEAN";
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY:
	case LogicalTypeId::MAP:
	case LogicalTypeId::UNION:
		return "COMPOSITE";
	case LogicalTypeId::VARIANT:
		return "VARIANT";
	default:
		return std::nullopt;
	}
}

std::optional<std::span<const string_t>> ListEnumLabels(const LogicalType &type) {
	if (type.id() != LogicalTypeId::ENUM || !type.HasParameters()) {
		return std::nullopt;
	}
	return std::span {FlatVector::GetData<string_t>(EnumType::GetValuesInsertOrder(type)), EnumType::GetSize(type)};
}

constexpr std::tuple TYPE_COLUMNS {
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", listed::DATABASE_OID},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"schema_oid", listed::SCHEMA_OID},
    Col {"type_oid", &ListedType::oid},
    Col {"type_name", listed::NAME},
    Col {"type_size",
         [](auto &row) {
	         const auto type = row.entry.user_type.InternalType();
	         return type == PhysicalType::INVALID ? std::nullopt : std::optional {GetTypeIdSize(type)};
         }},
    Col {"logical_type", [](auto &row) { return magic_enum::enum_name(row.entry.user_type.id()); }},
    Col {"type_category", [](auto &row) { return ListTypeCategory(row.entry.user_type.id()); }},
    Col {"comment", listed::COMMENT},
    Col {"tags", listed::TAGS},
    Col {"internal", listed::INTERNAL},
    Col {"labels", [](auto &row) { return ListEnumLabels(row.entry.user_type); }},
    Col {"parameters", [](auto &row) { return ListedParameters(row.constructor, &FunctionParameter::GetName); }},
    Col {"parameter_types",
         [](auto &row) {
	         return ListedParameters(row.constructor, [](auto &parameter) { return parameter.GetType().ToString(); });
         }},
    Col {"varargs", [](auto &row) { return ListedVariadicType(row.constructor); }},
};

ListedRows<ListedType> ListTypes(ClientContext &context, TableFunctionInitInput &input) {
	irs::containers::FlatHashSet<int64_t> oids;
	std::vector<ListedType> rows;
	for (SchemaCatalogEntry &schema : ListedSchemas(context, input, {CatalogType::TYPE_ENTRY})) {
		ScanListed<TypeCatalogEntry>(context, schema, [&](TypeCatalogEntry &type) {
			const auto oid = type.internal ? static_cast<int64_t>(type.user_type.id()) : NumericCast<int64_t>(type.oid);
			for (auto &constructor : type.constructors.functions) {
				rows.emplace_back(schema, type, constructor->GetSignature(),
				                  oids.insert(oid).second ? std::optional {oid} : std::nullopt);
			}
		});
	}
	return rows;
}

} // namespace

void DuckDBTypesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(CatalogListing<TYPE_COLUMNS, ListTypes>("sdb_types"));
}

} // namespace duckdb
