#include "iresearch/iceberg/core/metadata/schema/iceberg_column_definition.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/types/decimal.hpp"
#include "iresearch/iceberg/common/iceberg_constants.hpp"
#include "iresearch/common/value_operations/value_operations.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/iceberg/common/iceberg_default.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <utility>

namespace duckdb {

// https://iceberg.apache.org/spec/#schemas

//! Hexadecimal values are given without the proper escape sequences, so we add them, for simplicity of conversion
static std::string AddEscapesToBlob(std::string_view hexadecimal_string) {
	std::string result;
	D_ASSERT(hexadecimal_string.size() % 2 == 0);
	for (idx_t i = 0; i < hexadecimal_string.size() / 2; i++) {
		absl::StrAppend(&result, "\\x", hexadecimal_string.substr(i * 2, 2));
	}
	return result;
}

Value IcebergColumnDefinition::ParsePrimitiveValue(const LogicalType &type,
                                                   const rest_api_objects::PrimitiveTypeValue &default_value,
                                                   std::string_view field_name) {
	if (default_value.null_type_value) {
		return Value(type);
	}
	if (type.IsNested() && type.id() != LogicalTypeId::STRUCT) {
		throw InvalidConfigurationException("Can't parse default value for nested type (%s)", type.ToString());
	}

	switch (type.id()) {
	case LogicalTypeId::BOOLEAN: {
		if (!default_value.boolean_type_value) {
			break;
		}
		return Value::BOOLEAN(default_value.boolean_type_value->value);
	}
	case LogicalTypeId::INTEGER: {
		auto &number = default_value.integer_type_value;
		if (!number || (default_value.long_type_value && default_value.long_type_value->value != number->value)) {
			break;
		}
		return Value::INTEGER(number->value);
	}
	case LogicalTypeId::BIGINT: {
		if (!default_value.long_type_value) {
			break;
		}
		return Value::BIGINT(default_value.long_type_value->value);
	}
	case LogicalTypeId::FLOAT: {
		float number;
		if (!default_value.float_type_value || !TryCast::Operation(default_value.float_type_value->value, number)) {
			break;
		}
		return Value::FLOAT(number);
	}
	case LogicalTypeId::DOUBLE: {
		if (!default_value.double_type_value) {
			break;
		}
		return Value::DOUBLE(default_value.double_type_value->value);
	}
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::UUID: {
		if (!default_value.string_type_value) {
			break;
		}
		return Value(default_value.string_type_value->value).DefaultCastAs(type);
	}
	case LogicalTypeId::BLOB: {
		if (!default_value.binary_type_value || default_value.binary_type_value->value.size() % 2 != 0) {
			break;
		}
		return Value::BLOB(AddEscapesToBlob(default_value.binary_type_value->value));
	}
	default:
		throw NotImplementedException("ParsePrimitiveValue not implemented for type: %s", type.ToString());
	}
	throw InvalidConfigurationException("Invalid JSON value for field '%s' of type %s", field_name, type.ToString());
}

LogicalType IcebergColumnDefinition::ParsePrimitiveType(const rest_api_objects::PrimitiveType &type) {
	auto &type_str = type.value;
	return ParsePrimitiveTypeString(type_str);
}

LogicalType IcebergColumnDefinition::ParseDecimalType(std::string_view type_str) {
	const auto start = type_str.find('(');
	const auto end = type_str.rfind(')');
	const std::pair<std::string_view, std::string_view> digits =
	    absl::StrSplit(type_str.substr(start + 1, end - start), absl::MaxSplits(',', 1));
	constexpr fast_float::parse_options syntax {fast_float::chars_format::allow_leading_plus |
	                                            fast_float::chars_format::skip_white_space};
	int32_t width = 0;
	int32_t scale = 0;
	if (!absl::StartsWith(type_str, "decimal(") || !absl::EndsWith(type_str, ")") ||
	    fast_float::from_chars_advanced(digits.first.data(), digits.first.data() + digits.first.size(), width, syntax)
	            .ec != std::errc {} ||
	    fast_float::from_chars_advanced(digits.second.data(), digits.second.data() + digits.second.size(), scale,
	                                    syntax)
	            .ec != std::errc {}) {
		throw InvalidConfigurationException("Invalid decimal type \"%s\" - expected decimal(precision, scale)",
		                                    type_str);
	}
	if (width < 1 || width > Decimal::MAX_WIDTH_DECIMAL || scale < 0 || scale > width) {
		throw InvalidConfigurationException(
		    "Invalid decimal type \"%s\" - precision must be between 1 and %d and scale between 0 and the precision",
		    type_str, Decimal::MAX_WIDTH_DECIMAL);
	}
	return LogicalType::DECIMAL(width, scale);
}

LogicalType IcebergColumnDefinition::ParsePrimitiveTypeString(const std::string &type_str) {
	if (type_str == "boolean") {
		return LogicalType::BOOLEAN;
	}
	if (type_str == "int") {
		return LogicalType::INTEGER;
	}
	if (type_str == "long") {
		return LogicalType::BIGINT;
	}
	if (type_str == "float") {
		return LogicalType::FLOAT;
	}
	if (type_str == "double") {
		return LogicalType::DOUBLE;
	}
	if (type_str == "date") {
		return LogicalType::DATE;
	}
	if (type_str == "time") {
		return LogicalType::TIME;
	}
	if (type_str == "timestamp") {
		return LogicalType::TIMESTAMP;
	}
	if (type_str == "timestamptz") {
		return LogicalType::TIMESTAMP_TZ;
	}
	if (type_str == "timestamp_ns") {
		return LogicalType::TIMESTAMP_NS;
	}
	if (type_str == "timestamptz_ns") {
		return LogicalType::TIMESTAMP_TZ_NS;
	}
	if (type_str == "string") {
		return LogicalType::VARCHAR;
	}
	if (type_str == "uuid") {
		return LogicalType::UUID;
	}
	if (absl::StartsWith(type_str, "fixed")) {
		// FIXME: use fixed size type in DuckDB
		return LogicalType::BLOB;
	}
	if (type_str == "binary") {
		return LogicalType::BLOB;
	}
	if (absl::StartsWith(type_str, "decimal")) {
		return ParseDecimalType(type_str);
	}
	if (type_str == "variant") {
		return LogicalType::VARIANT();
	}
	if (type_str == "unknown") {
		return LogicalType::SQLNULL;
	}
	if (absl::StartsWith(type_str, "geometry")) {
		// Geometry is an Iceberg v3 type stored as WKB binary in parquet.
		// The type string may include a CRS parameter: geometry(<crs>)
		if (type_str == "geometry") {
			// An omitted Iceberg CRS means OGC:CRS84, not DuckDB's unspecified CRS.
			return LogicalType::GEOMETRY(IcebergConstants::DefaultGeometryCRS);
		}
		if (type_str.size() > 9 && type_str[8] == '(' && type_str.back() == ')') {
			auto crs_str = type_str.substr(9, type_str.size() - 10);
			// Catalogs can serialize the default CRS as either geometry or geometry(ogc:crs84).
			if (absl::EqualsIgnoreCase(crs_str, IcebergConstants::DefaultGeometryCRS)) {
				return LogicalType::GEOMETRY(IcebergConstants::DefaultGeometryCRS);
			}
			return LogicalType::GEOMETRY(crs_str);
		}
		throw InvalidConfigurationException("Invalid geometry type format: %s", type_str);
	}
	if (absl::StartsWith(type_str, "geography")) {
		throw NotImplementedException("Geography support");
	}
	throw InvalidConfigurationException("Unrecognized primitive type: %s", type_str);
}

static rest_api_objects::StructField
CreateStructField(const std::string &name, int32_t field_id, bool required, const rest_api_objects::Type &iceberg_type,
                  const std::optional<std::string> &doc = std::nullopt,
                  const std::optional<rest_api_objects::PrimitiveTypeValue> &initial_default = std::nullopt,
                  const std::optional<rest_api_objects::PrimitiveTypeValue> &write_default = std::nullopt) {
	rest_api_objects::StructField result;
	result.id = field_id;
	result.name = name;
	result.type = std::make_unique<rest_api_objects::Type>(iceberg_type.Copy());
	result.required = required;
	result._doc = doc;
	if (initial_default) {
		result.initial_default = initial_default->Copy();
	}
	if (write_default) {
		result.write_default = write_default->Copy();
	}
	return result;
}

std::unique_ptr<IcebergColumnDefinition>
IcebergColumnDefinition::ParseStructField(const rest_api_objects::StructField &field) {
	auto res = std::make_unique<IcebergColumnDefinition>();
	res->id = field.id;
	res->required = field.required;
	res->name = field.name;
	if (field._doc) {
		res->doc = *field._doc;
	}

	auto &type = *field.type;
	if (type.primitive_type) {
		res->type = ParsePrimitiveType(*type.primitive_type);
	} else if (type.struct_type) {
		auto &struct_type = *type.struct_type;
		child_list_t<LogicalType> struct_children;
		struct_children.reserve(struct_type.fields.size());
		for (auto &field_p : struct_type.fields) {
			auto &child_field = *field_p;
			auto child = ParseStructField(child_field);
			struct_children.emplace_back(child->name, child->type);
			res->AddChild(std::move(child));
		}
		res->type = LogicalType::STRUCT(std::move(struct_children));
	} else if (type.list_type) {
		auto &list_type = *type.list_type;
		auto child_field =
		    CreateStructField("element", list_type.element_id, list_type.element_required, *list_type.element);
		auto child = ParseStructField(child_field);
		res->type = LogicalType::LIST(child->type);
		res->AddChild(std::move(child));
	} else if (type.map_type) {
		auto &map_type = *type.map_type;
		auto key_field = CreateStructField("key", map_type.key_id, true, *map_type.key);
		auto value_field = CreateStructField("value", map_type.value_id, map_type.value_required, *map_type.value);

		auto key = ParseStructField(key_field);
		auto value = ParseStructField(value_field);
		res->type = LogicalType::MAP(key->type, value->type);
		res->AddChild(std::move(key));
		res->AddChild(std::move(value));
	} else {
		throw InvalidConfigurationException("Encountered an invalid type in JSON schema");
	}

	if (field.initial_default) {
		res->initial_default =
		    std::make_unique<Value>(ParsePrimitiveValue(res->type, *field.initial_default, field.name));
	}
	if (field.write_default) {
		res->write_default = std::make_unique<Value>(ParsePrimitiveValue(res->type, *field.write_default, field.name));
	}

	return res;
}

bool IcebergColumnDefinition::IsIcebergPrimitiveType() const {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::DATE:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::UUID:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::VARIANT:
	case LogicalTypeId::GEOMETRY:
	case LogicalTypeId::SQLNULL:
		return true;
	default:
		return false;
	}
}

std::unique_ptr<IcebergColumnDefinition> IcebergColumnDefinition::Copy() const {
	auto res = std::make_unique<IcebergColumnDefinition>();
	res->id = id;
	res->name = name;
	res->doc = doc;
	res->type = type;
	// TODO: initial default and write default need more support here
	if (initial_default) {
		res->initial_default = std::make_unique<Value>(initial_default->Copy());
	}
	if (write_default) {
		res->write_default = std::make_unique<Value>(write_default->Copy());
	}
	res->required = required;
	for (auto &child : children) {
		res->AddChild(child->Copy());
	}
	return res;
}

MultiFileColumnDefinition IcebergColumnDefinition::GetMultiFileColumnDefinition() const {
	MultiFileColumnDefinition column(name, type);
	column.default_expression = ConstantExpression::FromValue(GetInitialDefault());
	column.identifier = Value::INTEGER(id);
	irs::containers::ReserveMore(column.children, children.size());
	for (auto &child : children) {
		column.children.push_back(child->GetMultiFileColumnDefinition());
	}
	if (type.id() == LogicalTypeId::MAP) {
		column.children[0].default_expression.reset();
	}
	return column;
}

Value IcebergColumnDefinition::GetInitialDefault() const {
	Value result = initial_default ? *initial_default : Value(type);
	if (type.id() != LogicalTypeId::STRUCT || !result.IsNull() || !IcebergDefault::InterpretStructNullAsEmpty()) {
		return result;
	}
	std::vector<Value> child_defaults;
	child_defaults.reserve(children.size());
	for (auto &child : children) {
		child_defaults.push_back(child->GetInitialDefault());
	}
	return Value::STRUCT(type, std::move(child_defaults));
}

Value IcebergColumnDefinition::GetWriteDefault() const {
	optional_ptr<Value> default_to_use;
	if (write_default) {
		//! Use write-default if it's set
		default_to_use = write_default.get();
	} else if (initial_default) {
		//! If it's not set, use the initial-default (if that *is* set)
		default_to_use = initial_default.get();
	}
	Value result = default_to_use ? *default_to_use : Value(type);
	if (type.id() != LogicalTypeId::STRUCT || !result.IsNull() || !IcebergDefault::InterpretStructNullAsEmpty()) {
		return result;
	}
	std::vector<Value> child_defaults;
	child_defaults.reserve(children.size());
	for (auto &child : children) {
		child_defaults.push_back(child->GetWriteDefault());
	}
	return Value::STRUCT(type, std::move(child_defaults));
}

Value IcebergColumnDefinition::GetWriteDefaultDescriptor() const {
	D_ASSERT(type.id() == LogicalTypeId::STRUCT);

	// Keep the default for every direct child. For nested STRUCT children, keep another descriptor instead of
	// eagerly materializing their children. The projection resolver can then distinguish:
	//   * an omitted nested STRUCT, which uses that child's `struct_default`; and
	//   * a supplied, non-NULL nested STRUCT, which recursively uses that child's `field_defaults`.
	child_list_t<Value> field_defaults;
	for (auto &child : children) {
		if (child->type.id() == LogicalTypeId::STRUCT) {
			field_defaults.emplace_back(child->name, child->GetWriteDefaultDescriptor());
		} else {
			field_defaults.emplace_back(child->name, child->GetWriteDefault());
		}
	}
	child_list_t<Value> descriptor;
	descriptor.emplace_back("struct_default", GetWriteDefault());
	descriptor.emplace_back("field_defaults", Value::STRUCT(std::move(field_defaults)));
	return Value::STRUCT(std::move(descriptor));
}

ColumnDefinition IcebergColumnDefinition::GetColumnDefinition() const {
	auto res = ColumnDefinition(Identifier(name), type);

	auto write_default = GetWriteDefault();
	if (type.id() == LogicalTypeId::STRUCT) {
		// DuckDB's default projection hook receives the bound default expression, but not the Iceberg column
		// metadata from which it originated. Carry the recursive field defaults through that existing interface in
		// a real `constant_or_null` expression:
		//
		//   constant_or_null(<whole-STRUCT default>, <non-NULL recursive descriptor>)
		//
		// The second argument is deliberately non-NULL, so ordinary evaluation of the expression returns the first
		// argument unchanged. Consequently an omitted/DEFAULT whole STRUCT still observes `write_default`: normally
		// typed NULL, or a materialized STRUCT under the test-only compatibility setting.
		//
		// The expression is parsed here, where no ClientContext is available. DuckDB binds the registered scalar
		// function later. The Iceberg projection resolver recognizes that bound function through
		// ConstantOrNull::IsConstantOrNull and extracts the second argument only when it needs to remap a supplied
		// non-NULL STRUCT. This envelope is internal and is not serialized into Iceberg metadata.
		std::vector<std::unique_ptr<ParsedExpression>> arguments;
		arguments.push_back(ConstantExpression::FromValue(write_default));
		arguments.push_back(ConstantExpression::FromValue(GetWriteDefaultDescriptor()));
		res.SetDefaultValue(std::make_unique<FunctionExpression>(Identifier(ConstantOrNullFun::Name), std::move(arguments)));
	} else if (!write_default.IsNull()) {
		if (type.IsNested()) {
			throw NotImplementedException("DEFAULT values for nested types are not supported yet");
		}
		res.SetDefaultValue(ConstantExpression::FromValue(write_default));
	}

	if (doc) {
		//! Surface the Iceberg field `doc` as the DuckDB column comment
		res.SetComment(Value(*doc));
	}
	return res;
}

void IcebergColumnDefinition::SetWriteDefault(const Value &default_value, idx_t iceberg_version) {
	if (iceberg_version < 3) {
		if (!default_value.IsNull()) {
			throw InvalidInputException("non-null DEFAULT values are not supported for <V3 tables");
		}
		return;
	}

	if (type.id() != LogicalTypeId::STRUCT || default_value.IsNull()) {
		write_default = std::make_unique<Value>(default_value);
		return;
	}

	auto &default_children = StructValue::GetChildren(default_value);
	D_ASSERT(default_children.size() == children.size());
	write_default = std::make_unique<Value>(Value(type));
	for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
		children[child_idx]->SetWriteDefault(default_children[child_idx], iceberg_version);
	}
}

static bool DefaultsAreEqual(const std::unique_ptr<Value> &a, const std::unique_ptr<Value> &b) {
	const bool a_is_null = !a || a->IsNull();
	const bool b_is_null = !b || b->IsNull();

	if (a_is_null && b_is_null) {
		return true;
	}
	if (a_is_null != b_is_null) {
		return false;
	}
	return ValueOperations::NotDistinctFrom(*a, *b);
}

void IcebergColumnDefinition::RemoveChild(const std::string &name) {
	auto it = absl::c_find_if(children, [&name](const std::unique_ptr<IcebergColumnDefinition> &child) {
		return absl::EqualsIgnoreCase(child->name, name);
	});
	if (it == children.end()) {
		throw InternalException("Can't delete child by name '%s', no child by that name exists", name);
	}
	children.erase(it);
	RewriteType();
}

void IcebergColumnDefinition::AddChild(std::unique_ptr<IcebergColumnDefinition> &&child) {
	child->parent = this;
	children.emplace_back(std::move(child));
	RewriteType();
}

idx_t IcebergColumnDefinition::GetChildCount() const {
	return children.size();
}

void IcebergColumnDefinition::RewriteType() {
	switch (type.id()) {
	case LogicalTypeId::STRUCT: {
		child_list_t<LogicalType> struct_children;
		struct_children.reserve(children.size());
		for (auto &child : children) {
			struct_children.emplace_back(child->name, child->type);
		}
		type = LogicalType::STRUCT(std::move(struct_children));
		break;
	}
	case LogicalTypeId::LIST: {
		if (children.size() != 1) {
			return;
		}
		type = LogicalType::LIST(children[0]->type);
		break;
	}
	case LogicalTypeId::MAP: {
		if (children.size() != 2) {
			return;
		}
		type = LogicalType::MAP(children[0]->type, children[1]->type);
		break;
	}
	default:
		if (parent) {
			parent->RewriteType();
		}
		return;
	}
	if (parent) {
		parent->RewriteType();
	}
}

optional_ptr<const IcebergColumnDefinition> IcebergColumnDefinition::GetChild(const std::string &name) const {
	auto it = absl::c_find_if(children, [&name](const std::unique_ptr<IcebergColumnDefinition> &child) {
		return absl::EqualsIgnoreCase(child->name, name);
	});
	if (it == children.end()) {
		return nullptr;
	}
	return (*it).get();
}

optional_ptr<const IcebergColumnDefinition> IcebergColumnDefinition::GetChild(idx_t index) const {
	if (index >= children.size()) {
		return nullptr;
	}
	return children[index].get();
}

const std::vector<std::unique_ptr<IcebergColumnDefinition>> &IcebergColumnDefinition::GetChildren() const {
	return children;
}

bool IcebergColumnDefinition::Equals(const IcebergColumnDefinition &other) const {
	if (id != other.id) {
		return false;
	}
	if (name != other.name) {
		return false;
	}
	if (type != other.type) {
		return false;
	}
	if (required != other.required) {
		return false;
	}
	if (doc != other.doc) {
		return false;
	}
	if (children.size() != other.children.size()) {
		return false;
	}
	for (idx_t i = 0; i < children.size(); i++) {
		auto &a_child = children[i];
		auto &b_child = other.children[i];
		if (!a_child->Equals(*b_child)) {
			return false;
		}
	}

	if (!DefaultsAreEqual(initial_default, other.initial_default)) {
		return false;
	}
	if (!DefaultsAreEqual(write_default, other.write_default)) {
		return false;
	}
	return true;
}

} // namespace duckdb
