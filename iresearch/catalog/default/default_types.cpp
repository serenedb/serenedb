#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/catalog/default/default_types.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/common/types/decimal.hpp"
#include "iresearch/common/exception.hpp"
#include <array>
#include "iresearch/common/types/geometry_crs.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/function/type_constructor.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

namespace {

//----------------------------------------------------------------------------------------------------------------------
// FLOAT Type
//----------------------------------------------------------------------------------------------------------------------
void RegisterFloatConstructors(TypeConstructorSet &set) {
	set.AddFunction(TypeConstructor::Identity(Identifier("float")));

	auto signature = TypeConstructor::Signature();
	signature.AddParameter("precision", LogicalType::BIGINT);
	set.AddFunction(TypeConstructor(std::move(signature), [](BindLogicalTypeInput &input) -> LogicalType {
		auto precision = input.modifiers[0].GetValue().GetValue<int64_t>();
		if (precision < 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("precision for type float must be at least 1 bit"),
			                CURSOR_POS(input.GetLocation(0)));
		} else if (precision <= 24) {
			return LogicalType::FLOAT;
		} else if (precision <= 53) {
			return LogicalType::DOUBLE;
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("precision for type float must be less than 54 bits"),
			                CURSOR_POS(input.GetLocation(0)));
		}
	}));
}

//----------------------------------------------------------------------------------------------------------------------
// DECIMAL Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindDefaultDecimalType(BindLogicalTypeInput &input) {
	if (input.context && Catalog::DefaultCompatibility(*input.context) == SqlCompatibility::POSTGRES) {
		return DefaultTypeGenerator::PostgresNumericType();
	}
	return LogicalType::DECIMAL(18, 3);
}

LogicalType BindDecimalType(BindLogicalTypeInput &input) {
	auto width = input.modifiers[0].GetValue().GetValue<uint8_t>();
	auto scale = input.modifiers[1].GetValue().GetValue<uint8_t>();

	if (width < 1 || width > Decimal::MAX_WIDTH_DECIMAL) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("DECIMAL type width must be between 1 and ", static_cast<int>(Decimal::MAX_WIDTH_DECIMAL)),
		                CURSOR_POS(input.GetLocation(0)));
	}
	if (scale > width) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("DECIMAL type scale cannot be greater than width"), CURSOR_POS(input.GetLocation(1)));
	}
	return LogicalType::DECIMAL(width, scale);
}

void RegisterDecimalConstructors(TypeConstructorSet &set) {
	set.AddFunction(TypeConstructor(TypeConstructor::Signature(), BindDefaultDecimalType));

	auto signature = TypeConstructor::Signature();
	signature.AddParameter("width", LogicalType::UTINYINT);
	signature.AddParameter("scale", LogicalType::UTINYINT, Value::UTINYINT(0));
	set.AddFunction(TypeConstructor(std::move(signature), BindDecimalType));
}

//----------------------------------------------------------------------------------------------------------------------
// TIMESTAMP Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindDefaultTimestampType(BindLogicalTypeInput &input) {
	return LogicalType::TIMESTAMP;
}

LogicalType BindTimestampType(BindLogicalTypeInput &input) {
	auto precision = input.modifiers[0].GetValue().GetValue<uint8_t>();

	if (precision > 9) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("TIMESTAMP only supports until nano-second precision (9)"),
		                CURSOR_POS(input.GetLocation(0)));
	}
	if (precision == 0) {
		return LogicalType::TIMESTAMP_S;
	}
	if (precision <= 3) {
		return LogicalType::TIMESTAMP_MS;
	}
	if (precision <= 6) {
		return LogicalType::TIMESTAMP;
	}
	return LogicalType::TIMESTAMP_NS;
}

void RegisterTimestampConstructors(TypeConstructorSet &set) {
	set.AddFunction(TypeConstructor(TypeConstructor::Signature(), BindDefaultTimestampType));

	auto signature = TypeConstructor::Signature();
	signature.AddParameter("precision", LogicalType::UTINYINT);
	set.AddFunction(TypeConstructor(std::move(signature), BindTimestampType));
}

LogicalType BindDefaultTimestampTzType(BindLogicalTypeInput &input) {
	return LogicalType::TIMESTAMP_TZ;
}

LogicalType BindTimestampTzType(BindLogicalTypeInput &input) {
	if (input.modifiers[0].GetValue().GetValue<uint8_t>() > 9) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("TIMESTAMP only supports until nano-second precision (9)"),
		                CURSOR_POS(input.GetLocation(0)));
	}
	return LogicalType::TIMESTAMP_TZ;
}

void RegisterTimestampTzConstructors(TypeConstructorSet &set) {
	set.AddFunction(TypeConstructor(TypeConstructor::Signature(), BindDefaultTimestampTzType));

	auto signature = TypeConstructor::Signature();
	signature.AddParameter("precision", LogicalType::UTINYINT);
	set.AddFunction(TypeConstructor(std::move(signature), BindTimestampTzType));
}

//----------------------------------------------------------------------------------------------------------------------
// VARCHAR Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindVarcharType(BindLogicalTypeInput &input) {
	if (!input.modifiers.empty() && input.modifiers[0].GetValue().GetValue<int64_t>() < 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("length for type varchar must be at least 1"), CURSOR_POS(input.GetLocation(0)));
	}
	return LogicalType::VARCHAR;
}

LogicalType BindCollatedVarcharType(BindLogicalTypeInput &input) {
	auto &collation = StringValue::Get(input.modifiers[0].GetValue());

	// The collation can only be checked against the catalog when there is a connection. Without one this is a
	// type that was bound before - re-binding it, for instance to serialize it, must not lose the collation.
	if (input.context) {
		// Ensure this is a valid collation
		ExpressionBinder::TestCollation(*input.context, collation);
	}

	return LogicalType::VARCHAR_COLLATION(collation);
}

void RegisterVarcharConstructors(TypeConstructorSet &set) {
	set.AddFunction(TypeConstructor(TypeConstructor::Signature(), BindVarcharType));

	// The length is accepted for compatibility, but VARCHAR is not length-limited so it is ignored
	auto length_signature = TypeConstructor::Signature();
	length_signature.AddParameter("length", LogicalType::BIGINT);
	set.AddFunction(TypeConstructor(std::move(length_signature), BindVarcharType));

	auto collation_signature = TypeConstructor::Signature();
	collation_signature.AddParameter("collation", LogicalType::VARCHAR);
	set.AddFunction(TypeConstructor(std::move(collation_signature), BindCollatedVarcharType));
}

//----------------------------------------------------------------------------------------------------------------------
// BIT Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindBitType(BindLogicalTypeInput &input) {
	if (!input.modifiers.empty() && input.modifiers[0].GetValue().GetValue<int64_t>() < 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("length for type bit must be at least 1"),
		                CURSOR_POS(input.GetLocation(0)));
	}
	return LogicalType::BIT;
}

void RegisterBitConstructors(TypeConstructorSet &set) {
	set.AddFunction(TypeConstructor(TypeConstructor::Signature(), BindBitType));

	// The length is accepted for compatibility, but BIT is not length-limited so it is ignored
	auto signature = TypeConstructor::Signature();
	signature.AddParameter("length", LogicalType::BIGINT);
	set.AddFunction(TypeConstructor(std::move(signature), BindBitType));
}

//----------------------------------------------------------------------------------------------------------------------
// INTERVAL Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindIntervalType(BindLogicalTypeInput &input) {
	return LogicalType::INTERVAL;
}

void RegisterIntervalConstructors(TypeConstructorSet &set) {
	set.AddFunction(TypeConstructor(TypeConstructor::Signature(), BindIntervalType));

	// The leading field is accepted for compatibility, but is ignored
	auto signature = TypeConstructor::Signature();
	signature.AddParameter("precision", LogicalType::UTINYINT);
	set.AddFunction(TypeConstructor(std::move(signature), BindIntervalType));
}

//----------------------------------------------------------------------------------------------------------------------
// ENUM Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindEnumType(BindLogicalTypeInput &input) {
	auto &arguments = input.modifiers;

	if (arguments.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("ENUM type requires at least one argument"),
		                CURSOR_POS(input.query_location));
	}

	Vector enum_vector(LogicalType::VARCHAR, NumericCast<idx_t>(arguments.size()));
	auto string_data = FlatVector::Writer<string_t>(enum_vector, arguments.size());

	for (auto &arg : arguments) {
		string_data.WriteValue(string_t(StringValue::Get(arg.GetValue())));
	}

	return LogicalType::ENUM(enum_vector, NumericCast<idx_t>(arguments.size()));
}

void RegisterEnumConstructors(TypeConstructorSet &set) {
	auto signature = TypeConstructor::Signature();
	signature.AddArgs("args", LogicalType::VARCHAR);
	set.AddFunction(TypeConstructor(std::move(signature), BindEnumType));
}

//----------------------------------------------------------------------------------------------------------------------
// LIST Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindListType(BindLogicalTypeInput &input) {
	return LogicalType::LIST(input.modifiers[0].GetTypeArgument());
}

void RegisterListConstructors(TypeConstructorSet &set) {
	auto signature = TypeConstructor::Signature();
	signature.AddParameter("child", LogicalType::TYPE());
	set.AddFunction(TypeConstructor(std::move(signature), BindListType));
}

//----------------------------------------------------------------------------------------------------------------------
// ARRAY Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindArrayType(BindLogicalTypeInput &input) {
	auto child_type = input.modifiers[0].GetTypeArgument();
	auto array_size = input.modifiers[1].GetValue().GetValue<int64_t>();

	if (array_size < 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("ARRAY type size must be at least 1"),
		                CURSOR_POS(input.GetLocation(1)));
	}
	if (array_size > static_cast<int64_t>(ArrayType::MAX_ARRAY_SIZE)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
		                ERR_MSG("ARRAY type size must be at most ", ArrayType::MAX_ARRAY_SIZE),
		                CURSOR_POS(input.GetLocation(1)));
	}

	return LogicalType::ARRAY(child_type, UnsafeNumericCast<idx_t>(array_size));
}

void RegisterArrayConstructors(TypeConstructorSet &set) {
	auto signature = TypeConstructor::Signature();
	signature.AddParameter("child", LogicalType::TYPE());
	signature.AddParameter("size", LogicalType::BIGINT);
	set.AddFunction(TypeConstructor(std::move(signature), BindArrayType));
}

//----------------------------------------------------------------------------------------------------------------------
// STRUCT Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindStructType(BindLogicalTypeInput &input) {
	auto &arguments = input.modifiers;

	child_list_t<LogicalType> children;
	children.reserve(arguments.size());

	for (auto &arg : arguments) {
		children.emplace_back(Identifier(arg.GetName()), arg.GetTypeArgument());
	}

	return LogicalType::STRUCT(std::move(children));
}

void RegisterStructConstructors(TypeConstructorSet &set) {
	auto signature = TypeConstructor::Signature();
	signature.AddKwargs("kwargs", LogicalType::TYPE());
	set.AddFunction(TypeConstructor(std::move(signature), BindStructType));
}

//----------------------------------------------------------------------------------------------------------------------
// TUPLE Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindTupleType(BindLogicalTypeInput &input) {
	std::vector<LogicalType> children;
	children.reserve(input.modifiers.size());
	for (auto &arg : input.modifiers) {
		children.push_back(arg.GetTypeArgument());
	}
	return LogicalType::TUPLE(std::move(children));
}

void RegisterTupleConstructors(TypeConstructorSet &set) {
	auto signature = TypeConstructor::Signature();
	signature.AddArgs("args", LogicalType::TYPE());
	set.AddFunction(TypeConstructor(std::move(signature), BindTupleType));
}

//----------------------------------------------------------------------------------------------------------------------
// MAP Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindMapType(BindLogicalTypeInput &input) {
	auto key_type = input.modifiers[0].GetTypeArgument();
	auto val_type = input.modifiers[1].GetTypeArgument();
	return LogicalType::MAP(std::move(key_type), std::move(val_type));
}

void RegisterMapConstructors(TypeConstructorSet &set) {
	auto signature = TypeConstructor::Signature();
	signature.AddParameter("key", LogicalType::TYPE());
	signature.AddParameter("value", LogicalType::TYPE());
	set.AddFunction(TypeConstructor(std::move(signature), BindMapType));
}

//----------------------------------------------------------------------------------------------------------------------
// UNION Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindUnionType(BindLogicalTypeInput &input) {
	auto &arguments = input.modifiers;

	if (arguments.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("UNION type requires at least one type modifier"), CURSOR_POS(input.query_location));
	}
	if (arguments.size() > UnionType::MAX_UNION_MEMBERS) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
		                ERR_MSG("UNION type supports at most ", UnionType::MAX_UNION_MEMBERS, " type modifiers"),
		                CURSOR_POS(input.query_location));
	}

	child_list_t<LogicalType> children;
	for (auto &arg : arguments) {
		children.emplace_back(arg.GetName(), arg.GetTypeArgument());
	}

	return LogicalType::UNION(std::move(children));
}

void RegisterUnionConstructors(TypeConstructorSet &set) {
	auto signature = TypeConstructor::Signature();
	signature.AddKwargs("kwargs", LogicalType::TYPE());
	set.AddFunction(TypeConstructor(std::move(signature), BindUnionType));
}

//----------------------------------------------------------------------------------------------------------------------
// VARIANT Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindVariantType(BindLogicalTypeInput &input) {
	// We need this function to make sure we always create a VARIANT type with LogicalTypeInfo
	return LogicalType::VARIANT();
}

void RegisterVariantConstructors(TypeConstructorSet &set) {
	set.AddFunction(TypeConstructor(TypeConstructor::Signature(), BindVariantType));
}

//----------------------------------------------------------------------------------------------------------------------
// GEOMETRY Type
//----------------------------------------------------------------------------------------------------------------------
LogicalType BindDefaultGeometryType(BindLogicalTypeInput &input) {
	return LogicalType::GEOMETRY();
}

LogicalType BindGeometryType(BindLogicalTypeInput &input) {
	// FIXME: Use extension/ClientContext to expand incomplete/shorthand CRS definitions
	auto &crs = StringValue::Get(input.modifiers[0].GetValue());

	if (!input.context) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Cannot create GEOMETRY type with coordinate system without a connection"),
		                CURSOR_POS(input.query_location));
	}

	const auto crs_result = CoordinateReferenceSystem::TryIdentify(*input.context, crs);
	if (!crs_result) {
		if (Settings::Get<IgnoreUnknownCrsSetting>(*input.context)) {
			// Ignored by user configuration - return generic GEOMETRY type
			return LogicalType::GEOMETRY();
		}

		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		    ERR_MSG("Encountered unrecognized coordinate system '", crs,
		            "' when trying to create GEOMETRY type\nThe coordinate system definition may be incomplete or "
		            "invalid. Your options are as follows:\n* Provide a full coordinate system definition in e.g. "
		            "\"PROJJSON\" or \"WKT2\" format\n* Set the 'ignore_unknown_crs' configuration option to drop the "
		            "coordinate system from the resulting geometry type and make this error go away"),
		    CURSOR_POS(input.GetLocation(0)));
	}

	return LogicalType::GEOMETRY(crs_result->GetDefinition());
}

void RegisterGeometryConstructors(TypeConstructorSet &set) {
	set.AddFunction(TypeConstructor(TypeConstructor::Signature(), BindDefaultGeometryType));

	auto signature = TypeConstructor::Signature();
	signature.AddParameter("crs", LogicalType::VARCHAR);
	set.AddFunction(TypeConstructor(std::move(signature), BindGeometryType));
}

//----------------------------------------------------------------------------------------------------------------------
// All Types
//----------------------------------------------------------------------------------------------------------------------

} // namespace

extern "C" __attribute__((weak)) const duckdb::DefaultType *duckdb_external_types(duckdb::idx_t *count) {
	*count = 0;
	return nullptr;
}

namespace {

using builtin_type_array = std::array<DefaultType, 83>;

// Lazy-initialized to avoid static initialization order issues with LogicalType.
static const builtin_type_array &GetBuiltinTypes() {
	static const builtin_type_array BUILTIN_TYPES = {
	    {{"decimal", LogicalTypeId::DECIMAL, RegisterDecimalConstructors},
	     {"dec", LogicalTypeId::DECIMAL, RegisterDecimalConstructors},
	     {"numeric", LogicalTypeId::DECIMAL, RegisterDecimalConstructors},
	     {"time", LogicalTypeId::TIME, nullptr},
	     {"time_ns", LogicalTypeId::TIME_NS, nullptr},
	     {"date", LogicalTypeId::DATE, nullptr},
	     {"timestamp", LogicalTypeId::TIMESTAMP, RegisterTimestampConstructors},
	     {"datetime", LogicalTypeId::TIMESTAMP, RegisterTimestampConstructors},
	     {"timestamp_us", LogicalTypeId::TIMESTAMP, nullptr},
	     {"timestamp_ms", LogicalTypeId::TIMESTAMP_MS, nullptr},
	     {"timestamp_ns", LogicalTypeId::TIMESTAMP_NS, nullptr},
	     {"timestamp_s", LogicalTypeId::TIMESTAMP_SEC, nullptr},
	     {"timestamptz", LogicalTypeId::TIMESTAMP_TZ, RegisterTimestampTzConstructors},
	     {"timestamp with time zone", LogicalTypeId::TIMESTAMP_TZ, RegisterTimestampTzConstructors},
	     {"timestamptz_ns", LogicalTypeId::TIMESTAMP_TZ_NS, nullptr},
	     {"timetz", LogicalTypeId::TIME_TZ, nullptr},
	     {"time with time zone", LogicalTypeId::TIME_TZ, nullptr},
	     {"interval", LogicalTypeId::INTERVAL, RegisterIntervalConstructors},
	     {"varchar", LogicalTypeId::VARCHAR, RegisterVarcharConstructors},
	     {"bpchar", LogicalTypeId::VARCHAR, RegisterVarcharConstructors},
	     {"string", LogicalTypeId::VARCHAR, RegisterVarcharConstructors},
	     {"char", LogicalTypeId::VARCHAR, RegisterVarcharConstructors},
	     {"nvarchar", LogicalTypeId::VARCHAR, RegisterVarcharConstructors},
	     {"text", LogicalTypeId::VARCHAR, RegisterVarcharConstructors},
	     {"blob", LogicalTypeId::BLOB, nullptr},
	     {"bytea", LogicalTypeId::BLOB, nullptr},
	     {"varbinary", LogicalTypeId::BLOB, nullptr},
	     {"binary", LogicalTypeId::BLOB, nullptr},
	     {"hugeint", LogicalTypeId::HUGEINT, nullptr},
	     {"int128", LogicalTypeId::HUGEINT, nullptr},
	     {"uhugeint", LogicalTypeId::UHUGEINT, nullptr},
	     {"uint128", LogicalTypeId::UHUGEINT, nullptr},
	     {"bigint", LogicalTypeId::BIGINT, nullptr},
	     {"oid", LogicalTypeId::BIGINT, nullptr},
	     {"long", LogicalTypeId::BIGINT, nullptr},
	     {"int8", LogicalTypeId::BIGINT, nullptr},
	     {"int64", LogicalTypeId::BIGINT, nullptr},
	     {"ubigint", LogicalTypeId::UBIGINT, nullptr},
	     {"uint64", LogicalTypeId::UBIGINT, nullptr},
	     {"integer", LogicalTypeId::INTEGER, nullptr},
	     {"int", LogicalTypeId::INTEGER, nullptr},
	     {"int4", LogicalTypeId::INTEGER, nullptr},
	     {"signed", LogicalTypeId::INTEGER, nullptr},
	     {"integral", LogicalTypeId::INTEGER, nullptr},
	     {"int32", LogicalTypeId::INTEGER, nullptr},
	     {"uinteger", LogicalTypeId::UINTEGER, nullptr},
	     {"uint32", LogicalTypeId::UINTEGER, nullptr},
	     {"smallint", LogicalTypeId::SMALLINT, nullptr},
	     {"int2", LogicalTypeId::SMALLINT, nullptr},
	     {"short", LogicalTypeId::SMALLINT, nullptr},
	     {"int16", LogicalTypeId::SMALLINT, nullptr},
	     {"usmallint", LogicalTypeId::USMALLINT, nullptr},
	     {"uint16", LogicalTypeId::USMALLINT, nullptr},
	     {"tinyint", LogicalTypeId::TINYINT, nullptr},
	     {"int1", LogicalTypeId::TINYINT, nullptr},
	     {"utinyint", LogicalTypeId::UTINYINT, nullptr},
	     {"uint8", LogicalTypeId::UTINYINT, nullptr},
	     {"struct", LogicalTypeId::STRUCT, RegisterStructConstructors},
	     {"row", LogicalTypeId::STRUCT, RegisterStructConstructors},
	     {"tuple", LogicalTypeId::TUPLE, RegisterTupleConstructors},
	     {"list", LogicalTypeId::LIST, RegisterListConstructors},
	     {"array", LogicalTypeId::ARRAY, RegisterArrayConstructors},
	     {"map", LogicalTypeId::MAP, RegisterMapConstructors},
	     {"union", LogicalTypeId::UNION, RegisterUnionConstructors},
	     {"bit", LogicalTypeId::BIT, RegisterBitConstructors},
	     {"bitstring", LogicalTypeId::BIT, RegisterBitConstructors},
	     {"variant", LogicalTypeId::VARIANT, RegisterVariantConstructors},
	     {"bignum", LogicalTypeId::BIGNUM, nullptr},
	     {"varint", LogicalTypeId::BIGNUM, nullptr},
	     {"boolean", LogicalTypeId::BOOLEAN, nullptr},
	     {"bool", LogicalTypeId::BOOLEAN, nullptr},
	     {"logical", LogicalTypeId::BOOLEAN, nullptr},
	     {"uuid", LogicalTypeId::UUID, nullptr},
	     {"guid", LogicalTypeId::UUID, nullptr},
	     {"enum", LogicalTypeId::ENUM, RegisterEnumConstructors},
	     {"null", LogicalTypeId::SQLNULL, nullptr},
	     {"float", LogicalTypeId::FLOAT, RegisterFloatConstructors},
	     {"real", LogicalTypeId::FLOAT, nullptr},
	     {"float4", LogicalTypeId::FLOAT, nullptr},
	     {"double", LogicalTypeId::DOUBLE, nullptr},
	     {"float8", LogicalTypeId::DOUBLE, nullptr},
	     {"geometry", LogicalTypeId::GEOMETRY, RegisterGeometryConstructors},
	     {"type", LogicalTypeId::TYPE, nullptr}}};
	return BUILTIN_TYPES;
}

TypeConstructorSet GetConstructors(const DefaultType &entry, const Identifier &name) {
	TypeConstructorSet result(name);
	if (entry.register_constructors) {
		entry.register_constructors(result);
	} else {
		result.AddFunction(TypeConstructor::Identity(name));
	}
	return result;
}

optional_ptr<const DefaultType> TryGetDefaultTypeEntry(const Identifier &name) {
	// Check external types first so they can override builtins (e.g. oid with alias).
	static const auto type_index = [] {
		case_insensitive_map_view_t<const DefaultType *> m;
		auto &internal_types = GetBuiltinTypes();
		idx_t count = 0;
		const auto *external_types = duckdb_external_types(&count);
		m.reserve(internal_types.size() + count);
		for (idx_t i = 0; i < count; i++) {
			m.try_emplace(external_types[i].name, &external_types[i]);
		}
		for (auto &type : internal_types) {
			m.try_emplace(type.name, &type);
		}
		return m;
	}();
	if (auto it = type_index.find(name.GetIdentifierName()); it != type_index.end()) {
		return it->second;
	}
	return nullptr;
}

} // namespace

//----------------------------------------------------------------------------------------------------------------------
// Default Type Generator
//----------------------------------------------------------------------------------------------------------------------
LogicalType DefaultTypeGenerator::PostgresNumericType() {
	return LogicalType::DECIMAL(Decimal::MAX_WIDTH_DECIMAL, 10);
}

LogicalType DefaultTypeGenerator::GetDefaultType(const Identifier &name) {
	auto entry = TryGetDefaultTypeEntry(name);
	if (entry) {
		return entry->type;
	}
	return LogicalType::INVALID;
}

LogicalType DefaultTypeGenerator::TryDefaultBind(const std::string &name, const std::vector<std::pair<std::string, Value>> &params,
                                                 optional_ptr<ClientContext> context) {
	auto entry = TryGetDefaultTypeEntry(Identifier(name));
	if (!entry) {
		return LogicalTypeId::INVALID;
	}

	std::vector<TypeArgument> args;
	for (auto &param : params) {
		args.emplace_back(param.first, param.second);
	}

	return GetConstructors(*entry, Identifier(name)).Bind(context, entry->type, args);
}

DefaultTypeGenerator::DefaultTypeGenerator(Catalog &catalog, SchemaCatalogEntry &schema)
    : DefaultGenerator(catalog), schema(schema) {
}

std::unique_ptr<CatalogEntry> DefaultTypeGenerator::CreateDefaultEntry(ClientContext &context,
                                                                  const Identifier &entry_name) {
	if (!ServesDefaults(schema.name, DEFAULT_SCHEMA)) {
		return nullptr;
	}
	auto entry = TryGetDefaultTypeEntry(entry_name);
	if (!entry || entry->type.id() == LogicalTypeId::INVALID) {
		return nullptr;
	}
	const Identifier name(entry->name);
	CreateTypeInfo info;
	info.SetTypeName(name);
	info.type = LogicalType(entry->type);
	info.internal = true;
	info.temporary = true;
	info.constructors = GetConstructors(*entry, name);
	return std::make_unique<TypeCatalogEntry>(catalog, schema, info);
}

std::vector<Identifier> DefaultTypeGenerator::GetDefaultEntries() {
	std::vector<Identifier> result;
	if (!ServesDefaults(schema.name, DEFAULT_SCHEMA)) {
		return result;
	}
	auto &internal_types = GetBuiltinTypes();
	for (auto &type : internal_types) {
		result.emplace_back(absl::AsciiStrToLower(type.name));
	}
	idx_t count = 0;
	const auto *external_types = duckdb_external_types(&count);
	for (idx_t i = 0; i < count; i++) {
		result.emplace_back(absl::AsciiStrToLower(external_types[i].name));
	}
	return result;
}

} // namespace duckdb
