//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/pg/client.hpp"
#include "iresearch/postgres/postgres_version.hpp"
#include "iresearch/main/secret/secret_manager.hpp"

namespace irs::pg {
struct BuiltinType;
struct RemoteType;
struct SerializationContext;
class ChunkSerializer;
} // namespace irs::pg

namespace duckdb {
class PostgresSchemaEntry;
class PostgresTransaction;

using Oid = uint32_t;

struct PostgresTypeData {
	Oid type_oid = 0;
	int64_t type_modifier = 0;
	std::string type_name;
	std::string type_schema;
	idx_t array_dimensions = 0;
	//! pg_type.typtype: 'b' base, 'e' enum, 'c' composite, 'd' domain, 'r'/'m' range, 'p' pseudo. Only an enum
	//! or a composite has a catalog entry here, so every other kind can skip the type lookup. 0 = the caller
	//! did not select it, and the lookup decides
	char type_kind = 0;
	//! typtype of the array element, for an array type - its own kind says nothing about what it holds
	char element_kind = 0;
};

struct PostgresTypeConfig {
	bool numeric_nan_as_null = true;

	static PostgresTypeConfig FromContext(optional_ptr<ClientContext> context);
};

enum class PostgresTypeAnnotation { STANDARD, CAST_TO_VARCHAR, FIXED_LENGTH_CHAR };

struct PostgresType {
	idx_t oid = 0;
	PostgresTypeAnnotation info = PostgresTypeAnnotation::STANDARD;
	std::vector<PostgresType> children;
};

enum class PostgresCopyFormat { AUTO = 0, BINARY = 1, TEXT = 2 };

struct PostgresCopyState {
	PostgresCopyState();
	~PostgresCopyState();

	PostgresCopyFormat format = PostgresCopyFormat::AUTO;
	bool has_null_byte_replacement = false;
	std::string null_byte_replacement;
	std::unique_ptr<irs::pg::SerializationContext> context;
	std::unique_ptr<irs::pg::ChunkSerializer> serializer;
	std::vector<irs::pg::RemoteType> remote_types;
	std::vector<int32_t> srids;
	DataChunk wire;
	bool header = false;

	void Initialize(ClientContext &context);
};

enum class PostgresIsolationLevel { READ_COMMITTED, REPEATABLE_READ, SERIALIZABLE };

class PostgresUtils {
public:
	static constexpr Oid FIRST_GENBKI_OBJECT_ID = 10000;

	static void PGConnect(irs::pg::Connection &connection, const std::string &dsn, const std::string &attach_path);
	static void FillContext(ClientContext &context, irs::pg::SerializationContext &serialization);

	static bool UseInformationSchemaIntrospection(optional_ptr<ClientContext> context);
	static bool StalenessQueryEnabled(ClientContext &context);
	static std::string GetCustomStalenessQuery(ClientContext &context);
	static std::string DataTypeToTypeName(const std::string &data_type);
	static LogicalType ToPostgresType(const LogicalType &input);
	static bool IsBuiltinType(const LogicalType &type);
	static LogicalType TypeToLogicalType(optional_ptr<PostgresTransaction> transaction,
	                                     optional_ptr<PostgresSchemaEntry> schema, const PostgresTypeData &input,
	                                     PostgresType &postgres_type);
	static std::string BuiltinTypeName(const irs::pg::BuiltinType &type);
	static std::string TypeToString(const LogicalType &input);
	static uint32_t ToPostgresOid(const LogicalType &input);
	static bool SupportedPostgresOid(const LogicalType &input);
	static std::string_view VarcharCast(const LogicalType &type, const PostgresType &postgres_type,
	                                    const std::string &table, const std::string &column);
	static LogicalType RemoveAlias(const LogicalType &type);
	static PostgresType CreateEmptyPostgresType(const LogicalType &type);
	static std::string QuotePostgresIdentifier(std::string_view text);

	static PostgresVersion ExtractPostgresVersion(const std::string &version);

	static std::string EscapeConnectionString(std::string_view input);
	static std::string ExtractConnectionOption(const KeyValueSecret &kv_secret, std::string_view name);
	static void AppendLiteral(std::string &out, std::string_view literal);
	static std::string WriteLiteral(std::string_view identifier);
	static std::string WriteLiteralsCommaSeparated(const std::vector<std::string> &literals);
	static std::string WriteIdentifier(std::string_view identifier);

private:
	static std::string EscapeQuotes(const std::string &text, char quote);
	static std::string WriteQuoted(const std::string &text, char quote);
};

} // namespace duckdb
