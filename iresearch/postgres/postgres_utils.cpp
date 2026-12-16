#include "iresearch/postgres/postgres_utils.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <fast_float/fast_float.h>

#include <cstring>
#include <limits>

#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"

#include "iresearch/database_connector/query/query_writer.hpp"

#include "iresearch/postgres/storage/postgres_schema_entry.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/postgres/postgres_type_oids.hpp"
#include "iresearch/common/types/geometry_crs.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

absl::Mutex PostgresUtils::libpq_init_lock;
bool PostgresUtils::libpq_connect_succeeded_at_least_once = false;

static void PGNoticeProcessor(void *arg, const char *message) {
}

int PostgresUtils::RemoteSqlState(const PGresult *result) {
	const char *sqlstate = result ? PQresultErrorField(result, PG_DIAG_SQLSTATE) : nullptr;
	if (!sqlstate || std::strlen(sqlstate) != 5) {
		return ERRCODE_CONNECTION_FAILURE;
	}
	return MAKE_SQLSTATE(sqlstate[0], sqlstate[1], sqlstate[2], sqlstate[3], sqlstate[4]);
}

PGconn *PostgresUtils::PGConnect(const std::string &dsn, const std::string &attach_path) {
	bool lock_needed = true;
	{
		absl::MutexLock guard(libpq_init_lock);
		if (libpq_connect_succeeded_at_least_once) {
			lock_needed = false;
		}
	}

	if (lock_needed) {
		absl::MutexLock guard(libpq_init_lock);
		idx_t max_attempts = 2;
		for (idx_t i = 0; i < max_attempts; i++) { // observed sporadic OpenSSL failures on the first connection
			PostgresConnectCheck check = i < max_attempts - 1 ? PostgresConnectCheck::RETURN_ON_CONNECTION_BAD
			                                                  : PostgresConnectCheck::THROW_ON_CONNECTION_BAD;
			PGconn *conn = PGConnectInternal(dsn, attach_path, check);
			if (PQstatus(conn) == CONNECTION_BAD) {
				PQfinish(conn);
				continue;
			}
			libpq_connect_succeeded_at_least_once = true;
			return conn;
		}
	}

	return PGConnectInternal(dsn, attach_path, PostgresConnectCheck::THROW_ON_CONNECTION_BAD);
}

PGconn *PostgresUtils::PGConnectInternal(const std::string &dsn, const std::string &attach_path,
                                         PostgresConnectCheck check_behaviour) {
	PGconn *conn;
	{
		TaskScheduler::BlockingScope blocking;
		conn = PQconnectdb(dsn.c_str());
	}

	// both PQStatus and PQerrorMessage check for nullptr
	if (PQstatus(conn) == CONNECTION_BAD) {
		if (check_behaviour == PostgresConnectCheck::THROW_ON_CONNECTION_BAD) {
			char *msg_cstr = PQerrorMessage(conn);
			std::string msg = msg_cstr != nullptr ? std::string(msg_cstr) : std::string();
			PQfinish(conn);
			throw IOException("Unable to connect to Postgres at \"%s\": %s", attach_path, msg);
		} else {
			return conn;
		}
	}
	PQsetNoticeProcessor(conn, PGNoticeProcessor, nullptr);
	return conn;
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
	if (context->TryGetCurrentSetting("pg_array_as_varchar", setting)) {
		result.array_as_varchar = BooleanValue::Get(setting);
	}
	if (context->TryGetCurrentSetting("pg_numeric_as_varchar", setting)) {
		result.numeric_as_varchar = BooleanValue::Get(setting);
	}
	if (context->TryGetCurrentSetting("pg_numeric_nan_as_null", setting)) {
		result.numeric_nan_as_null = BooleanValue::Get(setting);
	}
	return result;
}

LogicalType PostgresUtils::TypeToLogicalType(optional_ptr<PostgresTransaction> transaction,
                                             optional_ptr<PostgresSchemaEntry> schema,
                                             const PostgresTypeConfig &type_config, const PostgresTypeData &type_info,
                                             PostgresType &postgres_type) {
	auto &pgtypename = type_info.type_name;

	// postgres array types start with an _
	if (absl::StartsWith(pgtypename, "_")) {
		if (type_config.array_as_varchar) {
			postgres_type.info = PostgresTypeAnnotation::CAST_TO_VARCHAR;
			return LogicalType::VARCHAR;
		}
		// get the array dimension information
		idx_t dimensions = type_info.array_dimensions;
		if (dimensions == 0) {
			dimensions = 1;
		}
		// fetch the child type of the array
		PostgresTypeData child_type_info;
		child_type_info.type_name = pgtypename.substr(1);
		child_type_info.type_modifier = type_info.type_modifier;
		child_type_info.type_schema = type_info.type_schema;
		child_type_info.type_kind = type_info.element_kind;
		PostgresType child_pg_type;
		auto child_type =
		    PostgresUtils::TypeToLogicalType(transaction, schema, type_config, child_type_info, child_pg_type);
		// populate the child OID from the actual Postgres type name
		if (child_pg_type.oid == 0) {
			child_pg_type.oid = TypeNameToPostgresOid(child_type_info.type_name);
		}
		// construct the child type based on the number of dimensions
		for (idx_t i = 1; i < dimensions; i++) {
			PostgresType new_pg_type;
			new_pg_type.children.push_back(std::move(child_pg_type));
			child_pg_type = std::move(new_pg_type);
			child_type = LogicalType::LIST(child_type);
		}
		auto result = LogicalType::LIST(child_type);
		postgres_type.children.push_back(std::move(child_pg_type));
		return result;
	}

	if (pgtypename == "bool") {
		return LogicalType::BOOLEAN;
	} else if (pgtypename == "int2") {
		return LogicalType::SMALLINT;
	} else if (pgtypename == "int4") {
		return LogicalType::INTEGER;
	} else if (pgtypename == "int8") {
		return LogicalType::BIGINT;
	} else if (pgtypename == "oid") { // "The oid type is currently implemented as an unsigned four-byte integer."
		return LogicalType::UINTEGER;
	} else if (pgtypename == "float4") {
		return LogicalType::FLOAT;
	} else if (pgtypename == "float8") {
		return LogicalType::DOUBLE;
	} else if (pgtypename == "numeric") {
		auto width = ((type_info.type_modifier - sizeof(int32_t)) >> 16) & 0xffff;
		auto scale = (((type_info.type_modifier - sizeof(int32_t)) & 0x7ff) ^ 1024) - 1024;
		if (type_info.type_modifier == -1 || width < 0 || scale < 0 || width > 38) {
			if (type_config.numeric_as_varchar) {
				postgres_type.info = PostgresTypeAnnotation::CAST_TO_VARCHAR;
				return LogicalType::VARCHAR;
			}
			postgres_type.info = PostgresTypeAnnotation::NUMERIC_AS_DOUBLE;
			return LogicalType::DOUBLE;
		}
		return LogicalType::DECIMAL(width, scale);
	} else if (pgtypename == "char" || pgtypename == "bpchar") {
		postgres_type.info = PostgresTypeAnnotation::FIXED_LENGTH_CHAR;
		return LogicalType::VARCHAR;
	} else if (pgtypename == "varchar" || pgtypename == "text" || pgtypename == "json") {
		return LogicalType::VARCHAR;
	} else if (pgtypename == "jsonb") {
		postgres_type.info = PostgresTypeAnnotation::JSONB;
		return LogicalType::VARCHAR;
	} else if (pgtypename == "geometry") {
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
	} else if (pgtypename == "date") {
		return LogicalType::DATE;
	} else if (pgtypename == "bytea") {
		return LogicalType::BLOB;
	} else if (pgtypename == "time") {
		return LogicalType::TIME;
	} else if (pgtypename == "timetz") {
		return LogicalType::TIME_TZ;
	} else if (pgtypename == "timestamp") {
		return LogicalType::TIMESTAMP;
	} else if (pgtypename == "timestamptz") {
		return LogicalType::TIMESTAMP_TZ;
	} else if (pgtypename == "interval") {
		return LogicalType::INTERVAL;
	} else if (pgtypename == "uuid") {
		return LogicalType::UUID;
	} else if (pgtypename == "point") {
		postgres_type.info = PostgresTypeAnnotation::GEOM_POINT;
		child_list_t<LogicalType> point_struct;
		point_struct.emplace_back(std::make_pair("x", LogicalType::DOUBLE));
		point_struct.emplace_back(std::make_pair("y", LogicalType::DOUBLE));
		return LogicalType::STRUCT(point_struct);
	} else if (pgtypename == "line") {
		postgres_type.info = PostgresTypeAnnotation::GEOM_LINE;
		return LogicalType::LIST(LogicalType::DOUBLE);
	} else if (pgtypename == "lseg") {
		postgres_type.info = PostgresTypeAnnotation::GEOM_LINE_SEGMENT;
		return LogicalType::LIST(LogicalType::DOUBLE);
	} else if (pgtypename == "box") {
		postgres_type.info = PostgresTypeAnnotation::GEOM_BOX;
		return LogicalType::LIST(LogicalType::DOUBLE);
	} else if (pgtypename == "path") {
		postgres_type.info = PostgresTypeAnnotation::GEOM_PATH;
		return LogicalType::LIST(LogicalType::DOUBLE);
	} else if (pgtypename == "polygon") {
		postgres_type.info = PostgresTypeAnnotation::GEOM_POLYGON;
		return LogicalType::LIST(LogicalType::DOUBLE);
	} else if (pgtypename == "circle") {
		postgres_type.info = PostgresTypeAnnotation::GEOM_CIRCLE;
		return LogicalType::LIST(LogicalType::DOUBLE);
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

LogicalType PostgresUtils::ToPostgresType(const LogicalType &input) {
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
	while (element_type->id() == LogicalTypeId::LIST && element->info == PostgresTypeAnnotation::STANDARD) {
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

std::string_view PostgresUtils::PostgresOidToName(uint32_t oid) {
	switch (oid) {
	case BOOLOID:
		return "bool";
	case INT2OID:
		return "int2";
	case INT4OID:
		return "int4";
	case INT8OID:
		return "int8";
	case FLOAT4OID:
		return "float4";
	case FLOAT8OID:
		return "float8";
	case CHAROID:
	case BPCHAROID:
		return "char";
	case TEXTOID:
	case VARCHAROID:
		return "varchar";
	case JSONOID:
		return "json";
	case BYTEAOID:
		return "bytea";
	case DATEOID:
		return "date";
	case TIMEOID:
		return "time";
	case TIMESTAMPOID:
		return "timestamp";
	case INTERVALOID:
		return "interval";
	case TIMETZOID:
		return "timetz";
	case TIMESTAMPTZOID:
		return "timestamptz";
	case BITOID:
		return "bit";
	case UUIDOID:
		return "uuid";
	case NUMERICOID:
		return "numeric";
	case JSONBOID:
		return "jsonb";
	case BOOLARRAYOID:
		return "_bool";
	case CHARARRAYOID:
	case BPCHARARRAYOID:
		return "_char";
	case INT8ARRAYOID:
		return "_int8";
	case INT2ARRAYOID:
		return "_int2";
	case INT4ARRAYOID:
		return "_int4";
	case FLOAT4ARRAYOID:
		return "_float4";
	case FLOAT8ARRAYOID:
		return "_float8";
	case TEXTARRAYOID:
	case VARCHARARRAYOID:
		return "_varchar";
	case JSONARRAYOID:
		return "_json";
	case JSONBARRAYOID:
		return "_jsonb";
	case NUMERICARRAYOID:
		return "_numeric";
	case UUIDARRAYOID:
		return "_uuid";
	case DATEARRAYOID:
		return "_date";
	case TIMEARRAYOID:
		return "_time";
	case TIMESTAMPARRAYOID:
		return "_timestamp";
	case TIMESTAMPTZARRAYOID:
		return "_timestamptz";
	case INTERVALARRAYOID:
		return "_interval";
	case TIMETZARRAYOID:
		return "_timetz";
	case BITARRAYOID:
		return "_bit";
	default:
		return "unsupported_type";
	}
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
