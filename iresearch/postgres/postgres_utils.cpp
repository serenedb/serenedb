#include "iresearch/postgres/postgres_utils.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <fast_float/fast_float.h>

#include <cstring>
#include <limits>

#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/default/default_types.hpp"
#include "iresearch/pg/catalog/builtin_types.hpp"
#include "iresearch/pg/types/mapping.hpp"
#include "iresearch/pg/types/typmod.hpp"

#include "iresearch/database_connector/query/query_writer.hpp"

#include "iresearch/postgres/storage/postgres_schema_entry.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/postgres/postgres_oauth.hpp"
#include "iresearch/postgres/postgres_type_oids.hpp"
#include "iresearch/common/types/geometry_crs.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/pg/sql_exception.hpp"

namespace duckdb {

void PostgresUtils::PGConnect(irs::pg::Connection &connection, const std::string &dsn, const std::string &attach_path) {
	irs::pg::ConnInfo conninfo;
	try {
		conninfo = irs::pg::ParseConnInfo(dsn, true);
	} catch (const irs::SqlException &ex) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
		                ERR_MSG("Unable to connect to Postgres at \"", attach_path, "\": ", ex.Message()));
	}
	irs::pg::StartupOptions options;
	options.oauth_token = PostgresOAuthToken();
	TaskScheduler::BlockingScope blocking;
	if (!connection.Connect(conninfo, options)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
		                ERR_MSG("Unable to connect to Postgres at \"", attach_path, "\": ", connection.ErrorText()));
	}
}

std::string PostgresUtils::TypeToString(const LogicalType &input) {
	// Handle GEOMETRY('EPSG:N') first: the CRS-bearing GEOMETRY type can have
	// an alias of "GEOMETRY", which would otherwise short-circuit the alias
	// branch below and emit an untyped `geometry` column (typmod -1).  When
	// CRS is present, emit a typmod-bearing PostGIS column type so the SRID
	// survives a CREATE TABLE round trip; otherwise fall through.
	if (input.id() == LogicalTypeId::GEOMETRY && GeoType::HasCRS(input)) {
		auto &crs = GeoType::GetCRS(input);
		const std::string_view id = crs.GetIdentifier();
		auto colon = id.find(':');
		if (colon != std::string::npos) {
			int32_t srid;
			const auto srid_text = id.substr(colon + 1);
			const auto parsed = fast_float::from_chars(srid_text.data(), srid_text.data() + srid_text.size(), srid);
			if (parsed.ec == std::errc() && srid > 0) {
				return absl::StrCat("geometry(Geometry, ", srid, ")");
			}
		}
	}
	if (input.HasAlias()) {
		return input.GetAlias();
	}
	switch (input.id()) {
	case LogicalTypeId::GEOMETRY:
		return "GEOMETRY";
	case LogicalTypeId::FLOAT:
		return "REAL";
	case LogicalTypeId::DOUBLE:
		return "FLOAT";
	case LogicalTypeId::BLOB:
		return "BYTEA";
	case LogicalTypeId::LIST:
		return absl::StrCat(PostgresUtils::TypeToString(ListType::GetChildType(input)), "[]");
	case LogicalTypeId::ENUM:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Enums in Postgres must be named - unnamed enums are not supported. Use CREATE "
		                        "TYPE to create a named enum."));
	case LogicalTypeId::STRUCT:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Composite types in Postgres must be named - unnamed composite types are not "
		                        "supported. Use CREATE TYPE to create a named composite type."));
	case LogicalTypeId::MAP:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("MAP type not supported in Postgres"));
	case LogicalTypeId::UNION:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("UNION type not supported in Postgres"));
	default:
		return input.ToString();
	}
}

LogicalType PostgresUtils::RemoveAlias(const LogicalType &type) {
	if (!type.HasAlias()) {
		return type;
	}
	if (absl::EqualsIgnoreCase(type.GetAlias(), "json")) {
		return type;
	}
	switch (type.id()) {
	case LogicalTypeId::STRUCT: {
		auto child_types = StructType::GetChildTypes(type);
		return LogicalType::STRUCT(std::move(child_types));
	}
	case LogicalTypeId::ENUM: {
		auto &enum_vector = EnumType::GetValuesInsertOrder(type);
		Vector new_vector(LogicalType::VARCHAR);
		new_vector.Reference(enum_vector);
		return LogicalType::ENUM(new_vector, EnumType::GetSize(type));
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported logical type for RemoveAlias"));
	}
}

bool PostgresUtils::UseInformationSchemaIntrospection(optional_ptr<ClientContext> context) {
	if (!context) {
		return false;
	}
	Value value;
	if (context->TryGetCurrentSetting("pg_use_information_schema_introspection", value)) {
		return BooleanValue::Get(value);
	}
	return false;
}

bool PostgresUtils::StalenessQueryEnabled(ClientContext &context) {
	Value value;
	if (context.TryGetCurrentSetting("pg_staleness_query_enabled", value) && !value.IsNull()) {
		return BooleanValue::Get(value);
	}
	return !UseInformationSchemaIntrospection(&context);
}

std::string PostgresUtils::GetCustomStalenessQuery(ClientContext &context) {
	Value value;
	if (context.TryGetCurrentSetting("pg_staleness_query", value) && !value.IsNull()) {
		return StringValue::Get(value);
	}
	return {};
}

std::string PostgresUtils::DataTypeToTypeName(const std::string &data_type) {
	// Map SQL-standard information_schema.columns.data_type values to the
	// pg_type.typname
	auto type_name = absl::AsciiStrToLower(data_type);
	if (type_name == "boolean") {
		return "bool";
	} else if (type_name == "smallint") {
		return "int2";
	} else if (type_name == "integer") {
		return "int4";
	} else if (type_name == "bigint") {
		return "int8";
	} else if (type_name == "real") {
		return "float4";
	} else if (type_name == "double precision") {
		return "float8";
	} else if (type_name == "character varying") {
		return "varchar";
	} else if (type_name == "character") {
		return "bpchar";
	} else if (type_name == "\"char\"") {
		return "char";
	} else if (type_name == "time without time zone") {
		return "time";
	} else if (type_name == "time with time zone") {
		return "timetz";
	} else if (type_name == "timestamp without time zone") {
		return "timestamp";
	} else if (type_name == "timestamp with time zone") {
		return "timestamptz";
	} else if (type_name == "bit varying") {
		return "varbit";
	}
	return data_type;
}

uint32_t PostgresUtils::TypeNameToPostgresOid(std::string_view type_name) {
	if (type_name == "bool") {
		return BOOLOID;
	} else if (type_name == "int2") {
		return INT2OID;
	} else if (type_name == "int4") {
		return INT4OID;
	} else if (type_name == "int8") {
		return INT8OID;
	} else if (type_name == "float4") {
		return FLOAT4OID;
	} else if (type_name == "float8") {
		return FLOAT8OID;
	} else if (type_name == "varchar") {
		return VARCHAROID;
	} else if (type_name == "text") {
		return TEXTOID;
	} else if (type_name == "bytea") {
		return BYTEAOID;
	} else if (type_name == "date") {
		return DATEOID;
	} else if (type_name == "time") {
		return TIMEOID;
	} else if (type_name == "timestamp") {
		return TIMESTAMPOID;
	} else if (type_name == "timestamptz") {
		return TIMESTAMPTZOID;
	} else if (type_name == "interval") {
		return INTERVALOID;
	} else if (type_name == "timetz") {
		return TIMETZOID;
	} else if (type_name == "bit") {
		return BITOID;
	} else if (type_name == "uuid") {
		return UUIDOID;
	}
	return 0;
}

PostgresTypeConfig PostgresTypeConfig::FromContext(optional_ptr<ClientContext> context) {
	PostgresTypeConfig result;
	if (!context) {
		return result;
	}
	Value setting;
	if (context->TryGetCurrentSetting("pg_numeric_nan_as_null", setting)) {
		result.numeric_nan_as_null = BooleanValue::Get(setting);
	}
	return result;
}

namespace {

const irs::pg::BuiltinType *FindBuiltin(const PostgresTypeData &type_info) {
	const irs::pg::BuiltinType *builtin = nullptr;
	if (type_info.type_oid != 0) {
		builtin = irs::pg::FindBaseType(type_info.type_oid);
	} else if (type_info.type_schema.empty() || type_info.type_schema == "pg_catalog") {
		builtin = irs::pg::FindBaseType(irs::pg::kPgCatalogSchema, type_info.type_name);
	}
	return builtin && static_cast<Oid>(builtin->oid) < PostgresUtils::FIRST_GENBKI_OBJECT_ID ? builtin : nullptr;
}

bool ReadsAsText(int32_t oid) {
	switch (oid) {
	case irs::pg::kRegproc:
	case irs::pg::kRegprocedure:
	case irs::pg::kRegoper:
	case irs::pg::kRegoperator:
	case irs::pg::kRegclass:
	case irs::pg::kRegtype:
	case irs::pg::kRegconfig:
	case irs::pg::kRegdictionary:
	case irs::pg::kRegnamespace:
	case irs::pg::kRegrole:
	case irs::pg::kRegcollation:
	case irs::pg::kAclitem:
	case irs::pg::kAnyarray:
	case irs::pg::kUnknown:
	case irs::pg::kPgNodeTree:
	case irs::pg::kPgNdistinct:
	case irs::pg::kPgDependencies:
	case irs::pg::kPgMcvList:
		return true;
	default:
		return false;
	}
}

LogicalType NumericType(int64_t type_modifier) {
	if (type_modifier < irs::pg::kVarHdrSz) {
		return DefaultTypeGenerator::PostgresNumericType();
	}
	const auto typmod = static_cast<int32_t>(type_modifier);
	const auto precision = irs::pg::NumericTypmodPrecision(typmod);
	const auto scale = irs::pg::NumericTypmodScale(typmod);
	const int64_t fraction = MaxValue<int32_t>(scale, 0);
	const int64_t width = MaxValue<int64_t>(precision - scale, 0) + fraction;
	const auto capped = MinValue<int64_t>(width, Decimal::MAX_WIDTH_DECIMAL);
	return LogicalType::DECIMAL(static_cast<uint8_t>(capped), static_cast<uint8_t>(MinValue<int64_t>(fraction, capped)));
}

} // namespace

LogicalType PostgresUtils::TypeToLogicalType(optional_ptr<PostgresTransaction> transaction,
                                             optional_ptr<PostgresSchemaEntry> schema,
                                             const PostgresTypeData &type_info, PostgresType &postgres_type) {
	auto &pgtypename = type_info.type_name;
	const auto *builtin = FindBuiltin(type_info);

	if ((builtin && builtin->IsArray()) || (!builtin && absl::StartsWith(pgtypename, "_"))) {
		idx_t dimensions = MaxValue<idx_t>(type_info.array_dimensions, 1);
		PostgresTypeData child_type_info;
		child_type_info.type_oid = builtin ? builtin->elem : 0;
		child_type_info.type_name = pgtypename.empty() ? std::string() : pgtypename.substr(1);
		child_type_info.type_modifier = type_info.type_modifier;
		child_type_info.type_schema = type_info.type_schema;
		child_type_info.type_kind = type_info.element_kind;
		PostgresType child_pg_type;
		auto child_type = PostgresUtils::TypeToLogicalType(transaction, schema, child_type_info, child_pg_type);
		if (child_pg_type.oid == 0) {
			child_pg_type.oid = TypeNameToPostgresOid(child_type_info.type_name);
		}
		for (idx_t i = 1; i < dimensions; i++) {
			PostgresType new_pg_type;
			new_pg_type.children.push_back(std::move(child_pg_type));
			child_pg_type = std::move(new_pg_type);
			child_type = LogicalType::LIST(child_type);
		}
		postgres_type.oid = builtin ? static_cast<idx_t>(builtin->oid) : 0;
		postgres_type.children.push_back(std::move(child_pg_type));
		return LogicalType::LIST(child_type);
	}

	if (builtin) {
		postgres_type.oid = static_cast<idx_t>(builtin->oid);
		if (builtin->oid == irs::pg::kNumeric) {
			return NumericType(type_info.type_modifier);
		}
		if (builtin->oid == irs::pg::kBpchar) {
			postgres_type.info = PostgresTypeAnnotation::FIXED_LENGTH_CHAR;
			return LogicalType::VARCHAR;
		}
		if (!ReadsAsText(builtin->oid)) {
			auto type = irs::pg::BuiltinLogicalType(*builtin);
			if (type.id() != LogicalTypeId::INVALID) {
				return type;
			}
		}
		postgres_type.info = PostgresTypeAnnotation::CAST_TO_VARCHAR;
		return LogicalType::VARCHAR;
	}

	if (pgtypename == "geometry") {
		// PostGIS encodes the column-level SRID in the type modifier of
		// `geometry(TYPE, SRID)` columns. The bit layout is:
		//   bits  0    : has-M
		//   bits  1    : has-Z
		//   bits  2-7  : geometry type code (POINT=1, LINESTRING=2, ...)
		//   bits  8-29 : SRID
		// Untyped `geometry` columns carry typmod -1 and we fall back to
		// plain GEOMETRY (no CRS), matching the previous behavior.
		if (type_info.type_modifier > 0) {
			int32_t srid = static_cast<int32_t>((static_cast<uint32_t>(type_info.type_modifier) & 0x0FFFFF00u) >> 8);
			if (srid > 0) {
				return LogicalType::GEOMETRY(absl::StrCat("EPSG:", srid));
			}
		}
		return LogicalType::GEOMETRY();
	}

	if (!transaction || !schema || type_info.type_schema.empty()) {
		// unsupported, or no type schema to resolve custom types in
		// (information_schema introspection) - fallback to varchar
		postgres_type.info = PostgresTypeAnnotation::CAST_TO_VARCHAR;
		return LogicalType::VARCHAR;
	}
	if (type_info.type_kind != 0 && type_info.type_kind != 'e' && type_info.type_kind != 'c') {
		// PostgresTypeSet holds enums and composites only, so pg_type already tells us this lookup cannot
		// find anything - and a miss costs a round trip for every column of that type
		postgres_type.info = PostgresTypeAnnotation::CAST_TO_VARCHAR;
		return LogicalType::VARCHAR;
	}

	auto context = transaction->GetContext();
	if (!context) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Context is destroyed!?"));
	}

	Identifier type_schema = Identifier(type_info.type_schema);
	optional_ptr<SchemaCatalogEntry> lookup_schema;
	if (type_schema == schema->name) {
		lookup_schema = schema.get();
	} else {
		Catalog &parent_catalog = schema->ParentCatalog();
		lookup_schema = parent_catalog.GetSchema(*context, type_schema, OnEntryNotFound::RETURN_NULL);
	}

	if (lookup_schema) {
		auto entry = lookup_schema->GetEntry(CatalogTransaction(lookup_schema->ParentCatalog(), *context),
		                                     CatalogType::TYPE_ENTRY, Identifier(pgtypename));
		if (entry) {
			// custom type (e.g. composite or enum)
			auto &type_entry = entry->Cast<PostgresTypeEntry>();
			auto result_type = RemoveAlias(type_entry.user_type);
			postgres_type = type_entry.postgres_type;
			return result_type;
		}
	}

	// either schema or type is not available so fallback to varchar
	postgres_type.info = PostgresTypeAnnotation::CAST_TO_VARCHAR;
	return LogicalType::VARCHAR;
}

bool PostgresUtils::IsBuiltinType(const LogicalType &type) {
	const auto *builtin = irs::pg::FindBaseType(irs::pg::CatalogTypeOid(type));
	return builtin && static_cast<Oid>(builtin->oid) < FIRST_GENBKI_OBJECT_ID &&
	       irs::pg::BuiltinLogicalType(*builtin) == type;
}

LogicalType PostgresUtils::ToPostgresType(const LogicalType &input) {
	if (IsBuiltinType(input)) {
		return input;
	}
	switch (input.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::ENUM:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::DATE:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::UUID:
	case LogicalTypeId::VARCHAR:
		return input;
	case LogicalTypeId::LIST:
		return LogicalType::LIST(ToPostgresType(ListType::GetChildType(input)));
	case LogicalTypeId::STRUCT: {
		child_list_t<LogicalType> new_types;
		for (idx_t c = 0; c < StructType::GetChildCount(input); c++) {
			auto &name = StructType::GetChildName(input, c);
			auto &type = StructType::GetChildType(input, c);
			new_types.push_back(std::make_pair(name, ToPostgresType(type)));
		}
		return LogicalType::STRUCT(std::move(new_types)).WithAlias(input.GetAlias());
	}
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
		return LogicalType::TIMESTAMP;
	case LogicalTypeId::TINYINT:
		return LogicalType::SMALLINT;
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
		return LogicalType::BIGINT;
	case LogicalTypeId::UBIGINT:
		return LogicalType::DECIMAL(20, 0);
	case LogicalTypeId::HUGEINT:
		return LogicalType::DOUBLE;
	case LogicalTypeId::GEOMETRY:
		// Preserve CRS metadata so downstream TypeToString can emit a typmod-
		// bearing PostGIS column type and the SRID survives a CREATE TABLE
		// AS round trip.  Returning a CRS-less GEOMETRY here strips the CRS
		// before it ever reaches the schema-emission path.
		return input;
	default:
		return LogicalType::VARCHAR;
	}
}

PostgresType PostgresUtils::CreateEmptyPostgresType(const LogicalType &type) {
	PostgresType result;
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
		for (auto &child_type : StructType::GetChildTypes(type)) {
			result.children.push_back(CreateEmptyPostgresType(child_type.second));
		}
		break;
	case LogicalTypeId::LIST: {
		auto child_pg_type = CreateEmptyPostgresType(ListType::GetChildType(type));
		auto &child_type = ListType::GetChildType(type);
		if (child_type.id() != LogicalTypeId::LIST && SupportedPostgresOid(child_type)) {
			child_pg_type.oid = ToPostgresOid(child_type);
		} else if (child_type.id() != LogicalTypeId::LIST && IsBuiltinType(child_type)) {
			child_pg_type.oid = irs::pg::CatalogTypeOid(child_type);
		}
		result.children.push_back(std::move(child_pg_type));
		break;
	}
	default:
		break;
	}
	return result;
}

bool PostgresUtils::SupportedPostgresOid(const LogicalType &input) {
	switch (input.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::BIT:
	case LogicalTypeId::UUID:
		return true;
	default:
		return false;
	}
}

static bool ContainsCastToVarchar(const PostgresType &type) {
	if (type.info == PostgresTypeAnnotation::CAST_TO_VARCHAR) {
		return true;
	}
	for (auto &child : type.children) {
		if (ContainsCastToVarchar(child)) {
			return true;
		}
	}
	return false;
}

static const PostgresType &InnermostArrayElement(const LogicalType &type, const PostgresType &postgres_type) {
	auto *element_type = &type;
	auto *element = &postgres_type;
	while (element_type->id() == LogicalTypeId::LIST && element->info == PostgresTypeAnnotation::STANDARD &&
	       !element->children.empty()) {
		element_type = &ListType::GetChildType(*element_type);
		element = &element->children[0];
	}
	return *element;
}

std::string_view PostgresUtils::VarcharCast(const LogicalType &type, const PostgresType &postgres_type,
                                            const std::string &table, const std::string &column) {
	if (postgres_type.info == PostgresTypeAnnotation::CAST_TO_VARCHAR) {
		return "::VARCHAR";
	}
	if (InnermostArrayElement(type, postgres_type).info == PostgresTypeAnnotation::CAST_TO_VARCHAR) {
		return "::VARCHAR[]";
	}
	if (ContainsCastToVarchar(postgres_type)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Error reading table \"", table,
		                        "\" - cast to varchar not implemented for composite column \"", column, "\" (type ",
		                        type.ToString(), ")"));
	}
	return {};
}

uint32_t PostgresUtils::ToPostgresOid(const LogicalType &input) {
	switch (input.id()) {
	case LogicalTypeId::BOOLEAN:
		return BOOLOID;
	case LogicalTypeId::SMALLINT:
		return INT2OID;
	case LogicalTypeId::INTEGER:
		return INT4OID;
	case LogicalTypeId::BIGINT:
		return INT8OID;
	case LogicalTypeId::FLOAT:
		return FLOAT4OID;
	case LogicalTypeId::DOUBLE:
		return FLOAT8OID;
	case LogicalTypeId::VARCHAR:
		return VARCHAROID;
	case LogicalTypeId::BLOB:
		return BYTEAOID;
	case LogicalTypeId::DATE:
		return DATEOID;
	case LogicalTypeId::TIME:
		return TIMEOID;
	case LogicalTypeId::TIMESTAMP:
		return TIMESTAMPOID;
	case LogicalTypeId::INTERVAL:
		return INTERVALOID;
	case LogicalTypeId::TIME_TZ:
		return TIMETZOID;
	case LogicalTypeId::TIMESTAMP_TZ:
		return TIMESTAMPTZOID;
	case LogicalTypeId::BIT:
		return BITOID;
	case LogicalTypeId::UUID:
		return UUIDOID;
	case LogicalTypeId::LIST:
		return PostgresUtils::ToPostgresOid(ListType::GetChildType(input));
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Unsupported type for Postgres array copy: ", input.ToString()));
	}
}

PostgresVersion PostgresUtils::ExtractPostgresVersion(const std::string &version_str) {
	PostgresVersion result;
	idx_t pos = 0;
	if (!absl::StrContains(version_str, "PostgreSQL")) {
		result.type_v = PostgresInstanceType::UNKNOWN;
	}
	// scan for the first digit
	while (pos < version_str.size() && !absl::ascii_isdigit(version_str[pos])) {
		pos++;
	}
	for (idx_t version_idx = 0; version_idx < 3; version_idx++) {
		idx_t digit_start = pos;
		while (pos < version_str.size() && absl::ascii_isdigit(version_str[pos])) {
			pos++;
		}
		if (digit_start == pos) {
			// no digits
			break;
		}
		// our version is at [digit_start..pos)
		int64_t digit;
		if (fast_float::from_chars(version_str.data() + digit_start, version_str.data() + pos, digit).ec !=
		    std::errc()) {
			digit = std::numeric_limits<int64_t>::max();
		}
		switch (version_idx) {
		case 0:
			result.major_v = digit;
			break;
		case 1:
			result.minor_v = digit;
			break;
		default:
			result.patch_v = digit;
			break;
		}

		// check if the next character is a dot, if not we stop
		if (pos >= version_str.size() || version_str[pos] != '.') {
			break;
		}
		pos++;
	}
	return result;
}

std::string PostgresUtils::QuotePostgresIdentifier(std::string_view text) {
	if (!KeywordHelper::RequiresQuotes(text, false)) {
		return std::string(text);
	}
	return PostgresUtils::WriteIdentifier(text);
}

std::string PostgresUtils::EscapeConnectionString(std::string_view input) {
	using namespace dbconnector::query;
	auto config = QueryWriter::CreateConfig('\'', QuoteEscapeStyle::BACKSLASH);
	return QueryWriter::WriteQuotedAndEscaped(config, input);
}

std::string PostgresUtils::ExtractConnectionOption(const KeyValueSecret &kv_secret, std::string_view name) {
	Value input_val = kv_secret.TryGetValue(Identifier(name));
	if (input_val.IsNull()) {
		// not provided
		return {};
	}
	return absl::StrCat(name, "=", EscapeConnectionString(input_val.ToString()), " ");
}

void PostgresUtils::AppendLiteral(std::string &out, std::string_view literal) {
	namespace query = dbconnector::query;
	query::QueryWriter::AppendQuotedAndEscaped(
	    out, query::QueryWriter::CreateConfig('\'', query::QuoteEscapeStyle::DOUBLE_QUOTE), literal);
}

std::string PostgresUtils::WriteLiteral(std::string_view literal) {
	std::string result;
	AppendLiteral(result, literal);
	return result;
}

std::string PostgresUtils::WriteLiteralsCommaSeparated(const std::vector<std::string> &literals) {
	return absl::StrJoin(literals, ", ",
	                     [](std::string *out, const std::string &literal) { absl::StrAppend(out, WriteLiteral(literal)); });
}

std::string PostgresUtils::WriteIdentifier(std::string_view identifier) {
	using namespace dbconnector::query;
	auto config = QueryWriter::CreateConfig('"', QuoteEscapeStyle::DOUBLE_QUOTE);
	return QueryWriter::WriteQuotedAndEscaped(config, identifier);
}

} // namespace duckdb
