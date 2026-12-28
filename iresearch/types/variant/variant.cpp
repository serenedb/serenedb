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

#include "iresearch/types/variant/variant.hpp"

#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/variant.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

VariantVectorData::VariantVectorData(Vector& variant)
  : variant(variant),
    keys_index_validity(FlatVector::ValidityMutable(
      VariantVector::GetChildrenKeysIndex(variant))),
    keys(VariantVector::GetKeys(variant)) {
  blob_data =
    FlatVector::GetDataMutable<string_t>(VariantVector::GetData(variant));
  type_ids_data = FlatVector::GetDataMutable<uint8_t>(
    VariantVector::GetValuesTypeId(variant));
  byte_offset_data = FlatVector::GetDataMutable<uint32_t>(
    VariantVector::GetValuesByteOffset(variant));
  keys_index_data = FlatVector::GetDataMutable<uint32_t>(
    VariantVector::GetChildrenKeysIndex(variant));
  values_index_data = FlatVector::GetDataMutable<uint32_t>(
    VariantVector::GetChildrenValuesIndex(variant));
  values_data =
    FlatVector::GetDataMutable<list_entry_t>(VariantVector::GetValues(variant));
  children_data = FlatVector::GetDataMutable<list_entry_t>(
    VariantVector::GetChildren(variant));
  keys_data = FlatVector::GetDataMutable<list_entry_t>(keys);
}

UnifiedVariantVectorData::UnifiedVariantVectorData(
  const RecursiveUnifiedVectorFormat& variant)
  : variant(variant),
    keys(UnifiedVariantVector::GetKeys(variant)),
    keys_entry(UnifiedVariantVector::GetKeysEntry(variant)),
    children(UnifiedVariantVector::GetChildren(variant)),
    keys_index(UnifiedVariantVector::GetChildrenKeysIndex(variant)),
    values_index(UnifiedVariantVector::GetChildrenValuesIndex(variant)),
    values(UnifiedVariantVector::GetValues(variant)),
    type_id(UnifiedVariantVector::GetValuesTypeId(variant)),
    byte_offset(UnifiedVariantVector::GetValuesByteOffset(variant)),
    data(UnifiedVariantVector::GetData(variant)),
    keys_index_validity(keys_index.validity) {
  blob_data = data.GetData<string_t>();
  type_id_data = type_id.GetData<uint8_t>();
  byte_offset_data = byte_offset.GetData<uint32_t>();
  keys_index_data = keys_index.GetData<uint32_t>();
  values_index_data = values_index.GetData<uint32_t>();
  values_data = values.GetData<list_entry_t>();
  children_data = children.GetData<list_entry_t>();
  keys_data = keys.GetData<list_entry_t>();
  keys_entry_data = keys_entry.GetData<string_t>();
}

}  // namespace duckdb
