////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/remote/iceberg/metadata/field_mapping.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

void IcebergFieldMapping::ParseFieldMappings(
  const JSONNode& fields, std::vector<IcebergFieldMapping>& mappings,
  idx_t& mapping_index, idx_t parent_mapping_index) {
  if (fields.type != JSONValueType::ARRAY) {
    return;
  }
  for (const auto& field : fields.Elements()) {
    //! Create a new mapping entry
    mappings.emplace_back();
    auto& mapping = mappings.back();

    const auto* names = field.Get("names");
    if (!names) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Corrupt metadata.json file, field-mapping is missing names!"));
    }
    auto current_mapping_index = mapping_index;

    auto& name_to_mapping_index =
      mappings[parent_mapping_index].field_mapping_indexes;
    //! Map every entry in the 'names' list to the entry we created above
    if (names->type == JSONValueType::ARRAY) {
      for (const auto& name : names->Elements()) {
        if (name.type == JSONValueType::STRING) {
          name_to_mapping_index[name.GetString()] = current_mapping_index;
        }
      }
    }
    mapping_index++;

    if (const auto* field_id = field.Get("field-id");
        field_id && field_id->IsInteger()) {
      mapping.field_id = static_cast<int32_t>(field_id->GetInteger());
    }
    //! Create mappings for the the nested fields
    if (const auto* nested = field.Get("fields")) {
      ParseFieldMappings(*nested, mappings, mapping_index,
                         current_mapping_index);
    }
  }
}

}  // namespace duckdb
