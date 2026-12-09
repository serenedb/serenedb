
#include "iresearch/iceberg/rest_catalog/objects/table_requirement.hpp"

#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/json_utils.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list.hpp"

namespace duckdb {
namespace rest_api_objects {

TableRequirement::TableRequirement() {
}

TableRequirement TableRequirement::FromJSON(JSONValue obj) {
	TableRequirement res;
	auto error = res.TryFromJSON(obj);
	if (!error.empty()) {
		throw InvalidInputException(error);
	}
	return res;
}

TableRequirement TableRequirement::Copy() const {
	TableRequirement res;
	if (assert_create.has_value()) {
		res.assert_create.emplace();
		(*res.assert_create) = (*assert_create).Copy();
	}
	if (assert_table_uuid.has_value()) {
		res.assert_table_uuid.emplace();
		(*res.assert_table_uuid) = (*assert_table_uuid).Copy();
	}
	if (assert_ref_snapshot_id.has_value()) {
		res.assert_ref_snapshot_id.emplace();
		(*res.assert_ref_snapshot_id) = (*assert_ref_snapshot_id).Copy();
	}
	if (assert_last_assigned_field_id.has_value()) {
		res.assert_last_assigned_field_id.emplace();
		(*res.assert_last_assigned_field_id) = (*assert_last_assigned_field_id).Copy();
	}
	if (assert_current_schema_id.has_value()) {
		res.assert_current_schema_id.emplace();
		(*res.assert_current_schema_id) = (*assert_current_schema_id).Copy();
	}
	if (assert_last_assigned_partition_id.has_value()) {
		res.assert_last_assigned_partition_id.emplace();
		(*res.assert_last_assigned_partition_id) = (*assert_last_assigned_partition_id).Copy();
	}
	if (assert_default_spec_id.has_value()) {
		res.assert_default_spec_id.emplace();
		(*res.assert_default_spec_id) = (*assert_default_spec_id).Copy();
	}
	if (assert_default_sort_order_id.has_value()) {
		res.assert_default_sort_order_id.emplace();
		(*res.assert_default_sort_order_id) = (*assert_default_sort_order_id).Copy();
	}
	return res;
}

string TableRequirement::TryFromJSON(JSONValue obj) {
	string error;
	auto discriminator_val = obj.GetMember("type");
	if (!discriminator_val.IsValid() || !discriminator_val.IsString()) {
		return "TableRequirement discriminator 'type' is missing or is not a string";
	}
	string discriminator = discriminator_val.GetString();
	if (discriminator == "assert-create") {
		assert_create.emplace();
		error = assert_create->TryFromJSON(obj);
		if (!error.empty()) {
			return error;
		}
	} else if (discriminator == "assert-table-uuid") {
		assert_table_uuid.emplace();
		error = assert_table_uuid->TryFromJSON(obj);
		if (!error.empty()) {
			return error;
		}
	} else if (discriminator == "assert-ref-snapshot-id") {
		assert_ref_snapshot_id.emplace();
		error = assert_ref_snapshot_id->TryFromJSON(obj);
		if (!error.empty()) {
			return error;
		}
	} else if (discriminator == "assert-last-assigned-field-id") {
		assert_last_assigned_field_id.emplace();
		error = assert_last_assigned_field_id->TryFromJSON(obj);
		if (!error.empty()) {
			return error;
		}
	} else if (discriminator == "assert-current-schema-id") {
		assert_current_schema_id.emplace();
		error = assert_current_schema_id->TryFromJSON(obj);
		if (!error.empty()) {
			return error;
		}
	} else if (discriminator == "assert-last-assigned-partition-id") {
		assert_last_assigned_partition_id.emplace();
		error = assert_last_assigned_partition_id->TryFromJSON(obj);
		if (!error.empty()) {
			return error;
		}
	} else if (discriminator == "assert-default-spec-id") {
		assert_default_spec_id.emplace();
		error = assert_default_spec_id->TryFromJSON(obj);
		if (!error.empty()) {
			return error;
		}
	} else if (discriminator == "assert-default-sort-order-id") {
		assert_default_sort_order_id.emplace();
		error = assert_default_sort_order_id->TryFromJSON(obj);
		if (!error.empty()) {
			return error;
		}
	} else {
		return StringUtil::Format("TableRequirement has unknown discriminator value '%s'", discriminator.c_str());
	}
	return "";
}

void TableRequirement::PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const {
	if (assert_create.has_value()) {
		assert_create->PopulateJSON(writer, obj);
	} else if (assert_table_uuid.has_value()) {
		assert_table_uuid->PopulateJSON(writer, obj);
	} else if (assert_ref_snapshot_id.has_value()) {
		assert_ref_snapshot_id->PopulateJSON(writer, obj);
	} else if (assert_last_assigned_field_id.has_value()) {
		assert_last_assigned_field_id->PopulateJSON(writer, obj);
	} else if (assert_current_schema_id.has_value()) {
		assert_current_schema_id->PopulateJSON(writer, obj);
	} else if (assert_last_assigned_partition_id.has_value()) {
		assert_last_assigned_partition_id->PopulateJSON(writer, obj);
	} else if (assert_default_spec_id.has_value()) {
		assert_default_spec_id->PopulateJSON(writer, obj);
	} else if (assert_default_sort_order_id.has_value()) {
		assert_default_sort_order_id->PopulateJSON(writer, obj);
	}
}

JSONMutableValue TableRequirement::ToJSON(JSONWriter &writer) const {
	auto obj = writer.CreateObject();
	PopulateJSON(writer, obj);
	return obj;
}

} // namespace rest_api_objects
} // namespace duckdb
