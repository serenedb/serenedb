#include "iresearch/formats/field_ids.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_join.h>

namespace duckdb {

constexpr const char *FieldID::DUCKDB_FIELD_ID;
constexpr const char *FieldID::DUCKDB_NULLABLE;

ChildFieldIDs::ChildFieldIDs() : ids(std::make_unique<identifier_map_t<FieldID>>()) {
}

ChildFieldIDs ChildFieldIDs::Copy() const {
	ChildFieldIDs result;
	for (const auto &id : *ids) {
		result.ids->emplace(id.first, id.second.Copy());
	}
	return result;
}

optional_ptr<const FieldID> ChildFieldIDs::Find(const Identifier &name) const {
	auto it = ids->find(name);
	if (it == ids->end()) {
		return nullptr;
	}
	return &it->second;
}

FieldID::FieldID() : set(false) {
}

FieldID::FieldID(int32_t field_id_p, bool nullable_p) : set(true), field_id(field_id_p), nullable(nullable_p) {
}

FieldID FieldID::Copy() const {
	FieldID result;
	result.set = set;
	result.field_id = field_id;
	result.nullable = nullable;
	result.child_field_ids = child_field_ids.Copy();
	return result;
}

namespace {

bool HasNamedChildren(const LogicalType &type) {
	return type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY || type.id() == LogicalTypeId::MAP ||
	       StructType::IsStruct(type.id());
}

void CheckReservedName(const std::string &name) {
	if (absl::EqualsIgnoreCase(name, FieldID::DUCKDB_FIELD_ID) ||
	    absl::EqualsIgnoreCase(name, FieldID::DUCKDB_NULLABLE)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
		                ERR_MSG("Cannot have a column named \"", name, "\" when writing FIELD_IDS"));
	}
}

case_insensitive_map_t<LogicalType> NameToTypeMap(const std::vector<Identifier> &names, const std::vector<LogicalType> &types) {
	D_ASSERT(names.size() == types.size());
	case_insensitive_map_t<LogicalType> result;
	result.reserve(names.size());
	for (idx_t i = 0; i < names.size(); i++) {
		CheckReservedName(names[i].GetIdentifierName());
		result.emplace(names[i].GetIdentifierName(), types[i]);
	}
	return result;
}

child_list_t<LogicalType> NamedChildTypes(const LogicalType &type, const char *element) {
	auto children = LogicalType::GetNamedChildTypes(type);
	if (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY) {
		children[0].first = Identifier(element);
	}
	return children;
}

case_insensitive_map_t<LogicalType> ChildNameToTypeMap(const LogicalType &type, const char *element) {
	auto children = NamedChildTypes(type, element);
	case_insensitive_map_t<LogicalType> result;
	result.reserve(children.size());
	for (auto &[name, child_type] : children) {
		CheckReservedName(name.GetIdentifierName());
		result.emplace(name.GetIdentifierName(), std::move(child_type));
	}
	return result;
}

void GenerateFieldID(ChildFieldIDs &field_ids, idx_t &field_id, const Identifier &name, const LogicalType &type,
                     const char *element) {
	auto inserted = field_ids.ids->emplace(name, FieldID(UnsafeNumericCast<int32_t>(field_id++)));
	D_ASSERT(inserted.second);
	if (!HasNamedChildren(type)) {
		return;
	}
	for (const auto &[child_name, child_type] : NamedChildTypes(type, element)) {
		GenerateFieldID(inserted.first->second.child_field_ids, field_id, child_name, child_type, element);
	}
}

void ParseFieldIDs(const Value &field_ids_value, ChildFieldIDs &field_ids, irs::containers::NodeHashSet<uint32_t> &unique_field_ids,
                   const case_insensitive_map_t<LogicalType> &name_to_type_map, const char *element) {
	const auto &struct_type = field_ids_value.type();
	if (struct_type.id() != LogicalTypeId::STRUCT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Expected FIELD_IDS to be a STRUCT, e.g., {col1: 42, col2: {", FieldID::DUCKDB_FIELD_ID,
		                        ": 43, nested_col: 44}, col3: 44}"));
	}
	const auto &struct_children = StructValue::GetChildren(field_ids_value);
	D_ASSERT(StructType::GetChildTypes(struct_type).size() == struct_children.size());
	for (idx_t i = 0; i < struct_children.size(); i++) {
		const auto &col_name = StructType::GetChildName(struct_type, i);
		if (col_name == FieldID::DUCKDB_FIELD_ID || col_name == FieldID::DUCKDB_NULLABLE) {
			continue;
		}

		auto it = name_to_type_map.find(col_name.GetIdentifierName());
		if (it == name_to_type_map.end()) {
			const auto first_named =
			    absl::c_find_if(name_to_type_map, [](const auto &entry) { return !entry.first.empty(); });
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("Column name \"", col_name.GetIdentifierName(),
			                        "\" specified in FIELD_IDS not found. Consider using WRITE_PARTITION_COLUMNS if this "
			                        "column is a partition column. Available column names: [",
			                        absl::StrJoin(first_named, name_to_type_map.end(), ", ",
			                                      [](std::string *out, const auto &entry) { out->append(entry.first); }),
			                        "]"));
		}
		D_ASSERT(field_ids.ids->find(col_name) == field_ids.ids->end());

		const auto &child_value = struct_children[i];
		const auto &child_type = child_value.type();
		optional_ptr<const Value> field_id_value;
		optional_ptr<const Value> nullable_value;
		optional_ptr<const Value> child_field_ids_value;
		if (child_type.id() == LogicalTypeId::STRUCT) {
			const auto &nested_children = StructValue::GetChildren(child_value);
			D_ASSERT(StructType::GetChildTypes(child_type).size() == nested_children.size());
			for (idx_t nested_i = 0; nested_i < nested_children.size(); nested_i++) {
				const auto &nested_name = StructType::GetChildName(child_type, nested_i);
				if (nested_name == FieldID::DUCKDB_FIELD_ID) {
					field_id_value = &nested_children[nested_i];
				} else if (nested_name == FieldID::DUCKDB_NULLABLE) {
					nullable_value = &nested_children[nested_i];
				} else {
					child_field_ids_value = &child_value;
				}
			}
		} else {
			field_id_value = &child_value;
		}

		FieldID field_id;
		if (field_id_value) {
			const auto integer_value = field_id_value->DefaultCastAs(LogicalType::INTEGER);
			const uint32_t field_id_int = IntegerValue::Get(integer_value);
			if (!unique_field_ids.insert(field_id_int).second) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("Duplicate field_id ", integer_value.ToString(), " found in FIELD_IDS"));
			}
			field_id = FieldID(UnsafeNumericCast<int32_t>(field_id_int));
		}
		if (nullable_value) {
			field_id.nullable = BooleanValue::Get(nullable_value->DefaultCastAs(LogicalType::BOOLEAN));
		}
		auto inserted = field_ids.ids->emplace(col_name, std::move(field_id));
		D_ASSERT(inserted.second);

		if (child_field_ids_value) {
			const auto &col_type = it->second;
			if (!HasNamedChildren(col_type)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("Column \"", col_name.GetIdentifierName(), "\" with type \"",
				                        magic_enum::enum_name(col_type.id()),
				                        "\" cannot have a nested FIELD_IDS specification"));
			}
			ParseFieldIDs(*child_field_ids_value, inserted.first->second.child_field_ids, unique_field_ids,
			              ChildNameToTypeMap(col_type, element), element);
		}
	}
}

} // namespace

ChildFieldIDs FieldID::Parse(const Value &input, const std::vector<Identifier> &names, const std::vector<LogicalType> &types,
                             const char *element) {
	ChildFieldIDs result;
	if (input.type().id() == LogicalTypeId::VARCHAR && absl::EqualsIgnoreCase(StringValue::Get(input), "auto")) {
		D_ASSERT(names.size() == types.size());
		result.ids->reserve(names.size());
		idx_t field_id = 0;
		for (idx_t i = 0; i < names.size(); i++) {
			GenerateFieldID(result, field_id, names[i], types[i], element);
		}
		return result;
	}
	irs::containers::NodeHashSet<uint32_t> unique_field_ids;
	ParseFieldIDs(input, result, unique_field_ids, NameToTypeMap(names, types), element);
	return result;
}

} // namespace duckdb
