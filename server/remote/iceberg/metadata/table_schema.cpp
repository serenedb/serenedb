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

#include "server/remote/iceberg/metadata/table_schema.hpp"

#include <absl/strings/str_join.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/rest/list.hpp"

namespace duckdb {
namespace {

void ValidateIdentifierField(const IcebergTableSchema& schema,
                             int32_t field_id) {
  const auto index =
    schema.TryGetColumnIndexByFieldId(static_cast<idx_t>(field_id));
  if (!index) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Iceberg identifier field ", field_id,
                            " does not exist in schema ", schema.schema_id));
  }
  const auto* field = schema.columns[index->GetPrimaryIndex()].get();
  for (const auto& child : index->GetChildIndexes()) {
    if (!field->required || field->type.id() != LogicalTypeId::STRUCT) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Iceberg identifier field ", field_id,
                              " has ancestor '", field->name, "' (field ",
                              field->id, "), which must be a required struct"));
    }
    field = field->GetChild(child.GetPrimaryIndex()).get();
  }
  if (!field->required) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Iceberg identifier field ", field_id, " ('",
                            field->name, "') must be required"));
  }
  const auto& type = field->type;
  if (type.IsNested() || type.id() == LogicalTypeId::FLOAT ||
      type.id() == LogicalTypeId::DOUBLE ||
      type.id() == LogicalTypeId::SQLNULL) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Iceberg identifier field ", field_id, " ('", field->name,
              "') cannot have type ", type.ToString()));
  }
}

}  // namespace

std::shared_ptr<IcebergTableSchema> IcebergTableSchema::ParseSchema(
  const rest_api_objects::Schema& schema,
  const std::optional<IcebergProperties>& properties) {
  static const IcebergProperties kNoProperties;
  auto res = std::make_shared<IcebergTableSchema>();
  D_ASSERT(schema.object_1.schema_id);
  res->schema_id = *schema.object_1.schema_id;
  irs::containers::ReserveMore(res->columns, schema.struct_type.fields.size());
  for (auto& field : schema.struct_type.fields) {
    res->columns.push_back(IcebergColumnDefinition::ParseStructField(
      *field, properties ? *properties : kNoProperties));
  }
  if (auto& identifier_field_ids = schema.object_1.identifier_field_ids) {
    res->identifier_field_ids = *identifier_field_ids;
  }
  for (const auto field_id : res->identifier_field_ids) {
    ValidateIdentifierField(*res, field_id);
  }
  return res;
}

rest_api_objects::Schema IcebergTableSchema::ToRESTObject() const {
  rest_api_objects::Schema result;
  result.struct_type.type = "struct";
  result.struct_type.fields.reserve(columns.size());
  for (const auto& column : columns) {
    result.struct_type.fields.push_back(
      std::make_unique<rest_api_objects::StructField>(column->ToRESTObject()));
  }
  result.object_1.schema_id = schema_id;
  if (!identifier_field_ids.empty()) {
    result.object_1.identifier_field_ids = identifier_field_ids;
  }
  return result;
}

void IcebergTableSchema::PopulateSourceIdMap(
  irs::containers::FlatHashMap<uint64_t, ColumnIndex>& source_to_column_id,
  std::span<const std::unique_ptr<IcebergColumnDefinition>> columns,
  optional_ptr<ColumnIndex> parent) {
  for (idx_t i = 0; i < columns.size(); i++) {
    auto& column = columns[i];

    ColumnIndex new_index;
    if (parent) {
      auto primary = parent->GetPrimaryIndex();
      auto child_indexes = parent->GetChildIndexes();
      child_indexes.emplace_back(i);
      new_index = ColumnIndex(primary, child_indexes);
    } else {
      new_index = ColumnIndex(i);
    }

    PopulateSourceIdMap(source_to_column_id, column->GetChildren(), new_index);
    source_to_column_id.emplace(static_cast<uint64_t>(column->id),
                                std::move(new_index));
  }
}

const IcebergColumnDefinition& IcebergTableSchema::GetFromColumnIndex(
  std::span<const std::unique_ptr<IcebergColumnDefinition>> columns,
  const ColumnIndex& column_index, idx_t depth) {
  auto& child_indexes = column_index.GetChildIndexes();
  auto& selected_index = depth ? child_indexes[depth - 1] : column_index;

  auto index = selected_index.GetPrimaryIndex();
  if (index >= columns.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("ColumnIndex out of bounds for columns (index ",
                            index, ", 'columns' size: ", columns.size(), ")"));
  }
  auto& column = columns[index];
  if (depth == child_indexes.size()) {
    return *column;
  }
  if (!column->GetChildCount()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Expected column to have children, ColumnIndex has a depth of ",
              column_index.ChildIndexCount(), ", we reached only ", depth));
  }
  return GetFromColumnIndex(column->GetChildren(), column_index, depth + 1);
}

const irs::containers::FlatHashMap<uint64_t, ColumnIndex>&
IcebergTableSchema::GetSourceIdMap() const {
  absl::MutexLock guard(source_id_map_lock);
  if (!source_id_map_populated) {
    PopulateSourceIdMap(source_to_column_id, columns, nullptr);
    source_id_map_populated = true;
  }
  return source_to_column_id;
}

std::optional<ColumnIndex> IcebergTableSchema::TryGetColumnIndexByFieldId(
  idx_t field_id) const {
  auto& source_to_column_id = GetSourceIdMap();
  auto it = source_to_column_id.find(field_id);
  if (it == source_to_column_id.end()) {
    return std::nullopt;
  }
  return it->second;
}

optional_ptr<const IcebergColumnDefinition>
IcebergTableSchema::TryGetColumnByFieldId(idx_t field_id) const {
  auto column_index = TryGetColumnIndexByFieldId(field_id);
  if (!column_index) {
    return nullptr;
  }
  return GetFromColumnIndex(columns, *column_index, 0);
}

const IcebergColumnDefinition& IcebergTableSchema::GetColumnByFieldId(
  idx_t field_id) const {
  auto column = TryGetColumnByFieldId(field_id);
  if (!column) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Field id ", field_id,
                            " does not exist in schema with id ", schema_id));
  }
  return *column;
}

optional_ptr<const IcebergColumnDefinition> IcebergTableSchema::GetFromPath(
  std::span<const Identifier> path,
  optional_ptr<optional_idx> name_offset) const {
  D_ASSERT(!path.empty());

  optional_ptr<const IcebergColumnDefinition> result;
  for (const auto& entry : columns) {
    auto& column = *entry;
    if (column.name != path[0]) {
      continue;
    }
    result = column;
  }
  if (!result) {
    return nullptr;
  }
  std::reference_wrapper<const IcebergColumnDefinition> res(*result);
  for (idx_t i = 1; i < path.size(); i++) {
    auto& column = res.get();
    if (column.type.id() == LogicalTypeId::VARIANT) {
      if (name_offset) {
        *name_offset = i;
        return column;
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Column path ",
                absl::StrJoin(path, ".", IdentifierNameFormatter()),
                " points to child of variant column ", res.get().name,
                " - but no name_offset is provided"));
    }
    auto next_child = column.GetChild(path[i].GetIdentifierName());
    if (!next_child) {
      return nullptr;
    }
    res = *next_child;
  }
  return res.get();
}

optional_ptr<IcebergColumnDefinition> IcebergTableSchema::GetMutableFromPath(
  std::span<const Identifier> path, optional_ptr<optional_idx> names_offset) {
  auto res = GetFromPath(path, names_offset);
  if (!res) {
    return nullptr;
  }
  InvalidateSourceIdMap();
  auto& col = *res;
  return const_cast<IcebergColumnDefinition&>(col);
}

void IcebergTableSchema::InvalidateSourceIdMap() {
  absl::MutexLock guard(source_id_map_lock);
  source_to_column_id.clear();
  source_id_map_populated = false;
}

std::shared_ptr<IcebergTableSchema> IcebergTableSchema::Copy() const {
  auto res = std::make_shared<IcebergTableSchema>();
  res->schema_id = schema_id;
  res->last_column_id = last_column_id;
  res->identifier_field_ids = identifier_field_ids;
  irs::containers::ReserveMore(res->columns, columns.size());
  for (auto& column : columns) {
    res->columns.push_back(column->Copy());
  }
  return res;
}

std::shared_ptr<IcebergTableSchema> IcebergTableSchema::RemoveColumn(
  const std::string& name, optional_idx& column_id) const {
  auto res = std::make_shared<IcebergTableSchema>();
  res->schema_id = schema_id;
  res->last_column_id = last_column_id;
  res->identifier_field_ids = identifier_field_ids;
  for (auto& column : columns) {
    if (column->name == name) {
      column_id = column->id;
      continue;
    }
    res->columns.push_back(column->Copy());
  }
  return res;
}

bool IcebergTableSchema::Equals(const IcebergTableSchema& other) const {
  if (columns.size() != other.columns.size()) {
    return false;
  }
  for (idx_t i = 0; i < columns.size(); i++) {
    auto& a = *columns[i];
    auto& b = *other.columns[i];

    if (!a.Equals(b)) {
      return false;
    }
  }
  if (identifier_field_ids.size() != other.identifier_field_ids.size()) {
    return false;
  }
  for (idx_t i = 0; i < identifier_field_ids.size(); i++) {
    if (identifier_field_ids[i] != other.identifier_field_ids[i]) {
      return false;
    }
  }

  return true;
}

}  // namespace duckdb
