#include "iresearch/catalog/catalog_entry/struct_field_remap.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"

namespace duckdb {

namespace {

struct StructMappingInfo {
	LogicalType new_type;
	std::unique_ptr<ParsedExpression> default_value;
	ErrorData error;
};

struct DroppedFieldMapping {
	Value mapping;
	LogicalType new_type;
	ErrorData error;
};

std::unique_ptr<ParsedExpression> PackExpression(std::unique_ptr<ParsedExpression> expr, Identifier name) {
	std::vector<FunctionArgument> children;
	children.emplace_back(std::move(name), std::move(expr));
	return std::make_unique<FunctionExpression>("struct_pack", std::move(children));
}

child_list_t<LogicalType> GetChildList(const LogicalType &type) {
	child_list_t<LogicalType> child_types;
	switch (type.id()) {
	case LogicalTypeId::LIST: {
		child_types.emplace_back("list", ListType::GetChildType(type));
		break;
	}
	case LogicalTypeId::MAP: {
		child_types.emplace_back("key", MapType::KeyType(type));
		child_types.emplace_back("value", MapType::ValueType(type));
		break;
	}
	case LogicalTypeId::STRUCT: {
		child_types = StructType::GetChildTypes(type);
		break;
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
		                ERR_MSG("Can't ConstructMapping for type '", type.ToString(), "'"));
	}
	return child_types;
}

Value ConstructMapping(const Identifier &name, const LogicalType &type) {
	if (!type.IsNested()) {
		return Value(name);
	}
	child_list_t<Value> child_mapping;
	auto child_types = GetChildList(type);
	for (auto &entry : child_types) {
		auto mapping_value = ConstructMapping(entry.first, entry.second);
		if (entry.second.IsNested()) {
			std::vector<Value> child_values;
			child_values.push_back(Value(entry.first));
			child_values.push_back(std::move(mapping_value));
			mapping_value = Value::TUPLE(std::move(child_values));
		}
		child_mapping.emplace_back(entry.first, std::move(mapping_value));
	}
	return Value::STRUCT(std::move(child_mapping));
}

StructMappingInfo AddFieldToStruct(const LogicalType &type, const std::vector<Identifier> &column_path,
                                   const ColumnDefinition &new_field, idx_t depth = 0) {
	if (!type.IsNested()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
		                ERR_MSG("Column ", SQLQuotedIdentifier::ToString(column_path[depth]),
		                        " is not a nested type, ADD COLUMN can only be used on nested types"));
	}

	StructMappingInfo result;
	auto child_list = GetChildList(type);
	auto &current_component = column_path[depth];
	bool last_entry = depth + 1 == column_path.size();

	if (last_entry) {
		if (type.id() != LogicalTypeId::STRUCT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
			                ERR_MSG("Column ", SQLQuotedIdentifier::ToString(current_component),
			                        " is not a struct - ALTER TABLE can only add fields to structs"));
		}
		// root path - we are adding at this level
		// check if a field with this name already exists
		for (auto &entry : child_list) {
			if (entry.first == new_field.Name()) {
				// already exists!
				result.error = ERROR_DATA(
				    ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
				    ERR_MSG("Duplicate field ", SQLQuotedIdentifier::ToString(new_field.Name()),
				            " - field already exists in struct ", SQLQuotedIdentifier::ToString(current_component)));
				return result;
			}
		}
		// add the new type
		child_list.emplace_back(new_field.Name(), new_field.Type());
		result.new_type = LogicalType::STRUCT(std::move(child_list));
		// set the default value
		std::unique_ptr<ParsedExpression> default_value;
		if (new_field.HasDefaultValue()) {
			default_value = new_field.DefaultValue().Copy();
		} else {
			default_value = ConstantExpression::FromValue(Value(new_field.Type()));
		}
		result.default_value = PackExpression(std::move(default_value), new_field.Name());
		return result;
	}

	// not the root path - we need to recurse
	auto &next_component = column_path[depth + 1];
	bool found = false;
	for (auto &entry : child_list) {
		if ((type.id() == LogicalTypeId::LIST && next_component == "element") || entry.first == next_component) {
			// found the entry - recurse
			auto child_res = AddFieldToStruct(entry.second, column_path, new_field, depth + 1);
			if (child_res.error.HasError()) {
				return child_res;
			}
			entry.second = std::move(child_res.new_type);
			if (type.id() == LogicalTypeId::LIST) {
				result.default_value = PackExpression(std::move(child_res.default_value), "list");
			} else {
				result.default_value = PackExpression(std::move(child_res.default_value), entry.first);
			}
			found = true;
			break;
		}
	}
	if (!found) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
		                ERR_MSG("Sub-field ", SQLQuotedIdentifier::ToString(next_component), " does not exist in column ",
		                        SQLQuotedIdentifier::ToString(column_path[depth])));
	}
	result.new_type = LogicalType::ConstructNestedType(type, std::move(child_list));
	return result;
}

DroppedFieldMapping DropFieldFromStruct(const LogicalType &type, const std::vector<Identifier> &column_path, idx_t depth) {
	if (!type.IsNested()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
		                ERR_MSG("Cannot drop field from column ", SQLQuotedIdentifier::ToString(column_path[0]),
		                        " - not a nested type"));
	}
	auto &dropped_entry = column_path[depth];
	bool last_entry = depth + 1 == column_path.size();
	bool found = false;
	DroppedFieldMapping result;
	child_list_t<Value> child_mapping;
	child_list_t<LogicalType> new_type_children;
	auto child_types = GetChildList(type);

	for (auto &entry : child_types) {
		Value mapping_value;
		LogicalType type_value;
		if ((type.id() == LogicalTypeId::LIST && dropped_entry == "element") || entry.first == dropped_entry) {
			// this is the entry we are dropping
			found = true;
			if (last_entry) {
				if (type.id() != LogicalTypeId::STRUCT) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
					                ERR_MSG("Cannot drop field ", SQLQuotedIdentifier::ToString(column_path.back()),
					                        " from column ", SQLQuotedIdentifier::ToString(column_path.front()),
					                        " - it's not a struct"));
				}
				// we are dropping this entry in its entirety - just skip
				if (child_types.size() == 1) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("Cannot drop field ", column_path.back().GetIdentifierName(), " from column ",
					                        column_path.front().GetIdentifierName(),
					                        " - it is the last field of the struct"));
				}
				continue;
			} else {
				// we are dropping a field in this entry - recurse
				auto child_result = DropFieldFromStruct(entry.second, column_path, depth + 1);
				if (child_result.error.HasError()) {
					// bubble up error
					return child_result;
				}
				mapping_value = std::move(child_result.mapping);
				type_value = std::move(child_result.new_type);
			}
		} else {
			// we are not adjusting this entry - copy the type and create a straightforward mapping
			mapping_value = ConstructMapping(entry.first, entry.second);
			type_value = entry.second;
		}

		if (entry.second.IsNested()) {
			std::vector<Value> child_values;
			child_values.push_back(Value(entry.first));
			child_values.push_back(std::move(mapping_value));
			mapping_value = Value::TUPLE(std::move(child_values));
		}
		child_mapping.emplace_back(entry.first, std::move(mapping_value));
		new_type_children.emplace_back(entry.first, type_value);
	}

	if (!found) {
		result.error = ERROR_DATA(
		    ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
		    ERR_MSG("Cannot drop field ", SQLQuotedIdentifier::ToString(dropped_entry), " - it does not exist"));
	} else {
		result.mapping = Value::STRUCT(std::move(child_mapping));
		result.new_type = LogicalType::ConstructNestedType(type, std::move(new_type_children));
	}
	return result;
}

DroppedFieldMapping RenameFieldFromStruct(const LogicalType &type, const std::vector<Identifier> &column_path,
                                          const std::string &new_name, idx_t depth) {
	if (!type.IsNested()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
		                ERR_MSG("Cannot rename field from column ", SQLQuotedIdentifier::ToString(column_path[0]),
		                        " - not a nested type"));
	}
	auto &rename_entry = column_path[depth];
	bool last_entry = depth + 1 == column_path.size();
	bool found = false;
	DroppedFieldMapping result;
	child_list_t<Value> child_mapping;
	child_list_t<LogicalType> new_type_children;
	auto child_types = GetChildList(type);
	for (auto &entry : child_types) {
		auto field_name = entry.first;
		Value mapping_value;
		LogicalType type_value;
		if ((type.id() == LogicalTypeId::LIST && rename_entry == "element") || field_name == rename_entry) {
			// this is the entry we are renaming
			found = true;
			if (last_entry) {
				if (type.id() != LogicalTypeId::STRUCT) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
					                ERR_MSG("Cannot rename field ", SQLQuotedIdentifier::ToString(column_path.back()),
					                        " from column ", SQLQuotedIdentifier::ToString(column_path.front()),
					                        " - can only rename fields inside a struct"));
				}
				// we are renaming this entry
				for (auto &sub_entry : child_types) {
					if (sub_entry.first == new_name) {
						THROW_SQL_ERROR(
						    ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
						    ERR_MSG("Cannot rename field ", SQLQuotedIdentifier::ToString(column_path.back()), " from column ",
						            SQLQuotedIdentifier::ToString(column_path.front()), " to ", new_name,
						            " - a field with this name already exists"));
					}
				}
				field_name = Identifier(new_name);
				mapping_value = ConstructMapping(entry.first, entry.second);
				type_value = entry.second;
			} else {
				// we are renaming a field in this entry - recurse
				auto child_result = RenameFieldFromStruct(entry.second, column_path, new_name, depth + 1);
				if (child_result.error.HasError()) {
					// bubble up error
					return child_result;
				}
				mapping_value = std::move(child_result.mapping);
				type_value = std::move(child_result.new_type);
			}
		} else {
			// we are not adjusting this entry - copy the type and create a straightforward mapping
			mapping_value = ConstructMapping(entry.first, entry.second);
			type_value = entry.second;
		}
		if (entry.second.IsNested()) {
			std::vector<Value> child_values;
			child_values.push_back(Value(entry.first));
			child_values.push_back(std::move(mapping_value));
			mapping_value = Value::TUPLE(std::move(child_values));
		}
		child_mapping.emplace_back(field_name, std::move(mapping_value));
		new_type_children.emplace_back(field_name, type_value);
	}
	if (!found) {
		result.error = ERROR_DATA(
		    ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
		    ERR_MSG("Cannot rename field \"", rename_entry.GetIdentifierName(), "\" - it does not exist"));
	} else {
		result.mapping = Value::STRUCT(std::move(child_mapping));
		result.new_type = LogicalType::ConstructNestedType(type, std::move(new_type_children));
	}
	return result;
}

} // namespace

StructFieldRemap BuildAddFieldRemap(const LogicalType &column_type, const Identifier &column_name,
                                    const std::vector<Identifier> &column_path, const ColumnDefinition &new_field) {
	auto res = AddFieldToStruct(column_type, column_path, new_field);
	StructFieldRemap result;
	if (res.error.HasError()) {
		result.error = std::move(res.error);
		return result;
	}
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(std::make_unique<ColumnRefExpression>(column_path[0]));
	children.push_back(ConstantExpression::FromValue(Value(res.new_type)));
	children.push_back(ConstantExpression::FromValue(ConstructMapping(column_name, column_type)));
	D_ASSERT(res.default_value);
	children.push_back(std::move(res.default_value));
	result.new_type = std::move(res.new_type);
	result.remap_expression = std::make_unique<FunctionExpression>("remap_struct", std::move(children));
	return result;
}

StructFieldRemap BuildRemoveFieldRemap(const LogicalType &column_type, const std::vector<Identifier> &column_path) {
	auto res = DropFieldFromStruct(column_type, column_path, 1);
	StructFieldRemap result;
	if (res.error.HasError()) {
		result.error = std::move(res.error);
		return result;
	}
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(std::make_unique<ColumnRefExpression>(column_path[0]));
	children.push_back(ConstantExpression::FromValue(Value(res.new_type)));
	children.push_back(ConstantExpression::FromValue(res.mapping));
	children.push_back(ConstantExpression::Null());
	result.new_type = std::move(res.new_type);
	result.remap_expression = std::make_unique<FunctionExpression>("remap_struct", std::move(children));
	return result;
}

StructFieldRemap BuildRenameFieldRemap(const LogicalType &column_type, const std::vector<Identifier> &column_path,
                                       const std::string &new_name) {
	auto res = RenameFieldFromStruct(column_type, column_path, new_name, 1);
	StructFieldRemap result;
	if (res.error.HasError()) {
		result.error = std::move(res.error);
		return result;
	}
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(std::make_unique<ColumnRefExpression>(column_path[0]));
	children.push_back(ConstantExpression::FromValue(Value(res.new_type)));
	children.push_back(ConstantExpression::FromValue(res.mapping));
	children.push_back(ConstantExpression::Null());
	result.new_type = std::move(res.new_type);
	result.remap_expression = std::make_unique<FunctionExpression>("remap_struct", std::move(children));
	return result;
}

} // namespace duckdb
