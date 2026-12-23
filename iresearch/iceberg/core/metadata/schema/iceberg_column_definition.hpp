#pragma once

#include <string>
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"

#include "iresearch/iceberg/rest_catalog/objects/struct_field.hpp"
#include "iresearch/iceberg/rest_catalog/objects/primitive_type.hpp"
#include "iresearch/iceberg/rest_catalog/objects/type.hpp"
#include "iresearch/iceberg/rest_catalog/objects/primitive_type_value.hpp"

namespace duckdb {

struct IcebergColumnDefinition {
public:
	static std::unique_ptr<IcebergColumnDefinition> ParseStructField(const rest_api_objects::StructField &field);

public:
	static LogicalType ParsePrimitiveType(const rest_api_objects::PrimitiveType &type);
	static LogicalType ParsePrimitiveTypeString(const std::string &type_str);
	static LogicalType ParseDecimalType(std::string_view type_str);
	static Value ParsePrimitiveValue(const LogicalType &type,
	                                 const rest_api_objects::PrimitiveTypeValue &primitive_value,
	                                 std::string_view field_name);
	bool IsIcebergPrimitiveType() const;

	ColumnDefinition GetColumnDefinition() const;
	MultiFileColumnDefinition GetMultiFileColumnDefinition() const;
	std::unique_ptr<IcebergColumnDefinition> Copy() const;
	bool Equals(const IcebergColumnDefinition &other) const;
	void SetWriteDefault(const Value &default_value, idx_t iceberg_version);

public:
	void AddChild(std::unique_ptr<IcebergColumnDefinition> &&child);
	void RemoveChild(const std::string &name);
	optional_ptr<const IcebergColumnDefinition> GetChild(const std::string &name) const;
	optional_ptr<const IcebergColumnDefinition> GetChild(idx_t index) const;
	const std::vector<std::unique_ptr<IcebergColumnDefinition>> &GetChildren() const;
	idx_t GetChildCount() const;
	void RewriteType();

private:
	Value GetInitialDefault() const;
	Value GetWriteDefault() const;
	//! Returns an internal, recursive description of a STRUCT write default.
	//!
	//! `struct_default` is the default for the whole STRUCT. `field_defaults` contains the defaults used only after
	//! a non-NULL STRUCT value has been supplied. Keeping these values separate is required by Iceberg: a missing
	//! nested STRUCT field uses its whole-STRUCT default, while a present nested STRUCT has its omitted children
	//! filled recursively.
	//!
	//! This descriptor is carried through DuckDB's default-expression plumbing as the second argument of a
	//! `constant_or_null` envelope. It is internal metadata and is never serialized to Iceberg.
	Value GetWriteDefaultDescriptor() const;

public:
	int32_t id;
	std::optional<std::string> doc;
	std::string name;
	LogicalType type;
	std::unique_ptr<Value> initial_default;
	std::unique_ptr<Value> write_default;
	bool required;

private:
	optional_ptr<IcebergColumnDefinition> parent;
	std::vector<std::unique_ptr<IcebergColumnDefinition>> children;
};

} // namespace duckdb
