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

#pragma once

#include <vector>

#include "iresearch/types/cast/variant/to_variant_fwd.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb::variant {

//! A TUPLE is an unnamed struct - it is serialized as a variant ARRAY (no
//! keys), matching the JSON-array representation produced for tuples.
template<bool WRITE_DATA, bool IGNORE_NULLS, bool HAS_KEYS>
bool ConvertFieldsToVariant(
  ToVariantSourceData& source, ToVariantGlobalResultData& result, idx_t count,
  optional_ptr<const SelectionVector> selvec,
  optional_ptr<const SelectionVector> values_index_selvec, const bool is_root) {
  auto keys_offset_data = OffsetData::GetKeys(result.offsets);
  auto values_offset_data = OffsetData::GetValues(result.offsets);
  auto blob_offset_data = OffsetData::GetBlob(result.offsets);
  auto children_offset_data = OffsetData::GetChildren(result.offsets);

  auto& source_validity = source.source_format.validity;
  auto& children = StructVector::GetEntries(source.vec);

  std::vector<uint32_t> dictionary_indices;
  if constexpr (HAS_KEYS) {
    dictionary_indices.reserve(children.size());
  }

  auto& variant = result.variant;
  ContainerSelectionVectors sel(count);
  for (idx_t i = 0; i < count; i++) {
    auto index = source[i];
    auto result_index = selvec ? selvec->get_index(i) : i;

    auto& blob_offset = blob_offset_data[result_index];

    if (source_validity.RowIsValid(index)) {
      WriteVariantMetadata<WRITE_DATA>(
        result, result_index, values_offset_data, blob_offset,
        values_index_selvec, i,
        HAS_KEYS ? VariantLogicalType::OBJECT : VariantLogicalType::ARRAY);
      WriteContainerData<WRITE_DATA>(result.variant, result_index, blob_offset,
                                     children.size(),
                                     children_offset_data[result_index]);

      if constexpr (WRITE_DATA) {
        idx_t children_index = variant.children_data[result_index].offset +
                               children_offset_data[result_index];
        if constexpr (HAS_KEYS) {
          if (dictionary_indices.empty()) {
            // (the owning dictionary copies the key, so temporary strings are
            // safe)
            for (auto& [name, _] :
                 StructType::GetChildTypes(source.vec.GetType())) {
              dictionary_indices.push_back(VariantUtils::GetOrCreateIndex(
                result.dictionary,
                string_t(name.c_str(), NumericCast<uint32_t>(name.size()))));
            }
          }
          idx_t keys_offset = variant.keys_data[result_index].offset +
                              keys_offset_data[result_index];
          for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
            variant.keys_index_data[children_index + child_idx] =
              NumericCast<uint32_t>(keys_offset_data[result_index] + child_idx);
            result.keys_selvec.set_index(keys_offset + child_idx,
                                         dictionary_indices[child_idx]);
          }
        } else {
          for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
            variant.keys_index_validity.SetInvalid(children_index + child_idx);
          }
        }
        //! Map from index of the child to the children.values_index of the
        //! parent NOTE: this maps to the first index, below we are forwarding
        //! this for each child Vector we process.
        sel.children_selection.set_index(sel.count, children_index);
      }
      sel.non_null_selection.set_index(sel.count, source.GetMappedIndex(i));
      sel.new_selection.set_index(sel.count, result_index);
      if constexpr (HAS_KEYS) {
        keys_offset_data[result_index] += children.size();
      }
      children_offset_data[result_index] += children.size();
      sel.count++;
    } else if constexpr (!IGNORE_NULLS) {
      HandleVariantNull<WRITE_DATA>(result, result_index, values_offset_data,
                                    blob_offset, values_index_selvec, i,
                                    is_root);
    }
  }

  for (auto& child : children) {
    if (!sel.Convert<WRITE_DATA>(child, result)) {
      return false;
    }
    if constexpr (WRITE_DATA) {
      //! Now move the selection forward to write the value_id for the next
      //! child, for each row
      for (idx_t i = 0; i < sel.count; i++) {
        sel.children_selection[i]++;
      }
    }
  }
  return true;
}

template<bool WRITE_DATA, bool IGNORE_NULLS, typename ENTRY>
bool ConvertElementsToVariant(
  ToVariantSourceData& source, ToVariantGlobalResultData& result, idx_t count,
  optional_ptr<const SelectionVector> selvec,
  optional_ptr<const SelectionVector> values_index_selvec, const bool is_root,
  Vector& elements, ENTRY&& entry_of) {
  auto blob_offset_data = OffsetData::GetBlob(result.offsets);
  auto values_offset_data = OffsetData::GetValues(result.offsets);
  auto children_offset_data = OffsetData::GetChildren(result.offsets);

  auto& source_validity = source.source_format.validity;

  idx_t element_count = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto index = source[i];
    if (source_validity.RowIsValid(index)) {
      element_count += entry_of(index).length;
    }
  }

  ContainerSelectionVectors sel(element_count);
  for (idx_t i = 0; i < count; i++) {
    const auto index = source[i];
    const auto result_index = selvec ? selvec->get_index(i) : i;

    auto& blob_offset = blob_offset_data[result_index];

    if (source_validity.RowIsValid(index)) {
      const list_entry_t entry = entry_of(index);
      WriteVariantMetadata<WRITE_DATA>(result, result_index, values_offset_data,
                                       blob_offset, values_index_selvec, i,
                                       VariantLogicalType::ARRAY);
      WriteContainerData<WRITE_DATA>(result.variant, result_index, blob_offset,
                                     entry.length,
                                     children_offset_data[result_index]);
      WriteArrayChildren<WRITE_DATA>(
        result.variant, result.variant.children_data[result_index],
        children_offset_data[result_index], entry, result_index, sel);
    } else if constexpr (!IGNORE_NULLS) {
      HandleVariantNull<WRITE_DATA>(result, result_index, values_offset_data,
                                    blob_offset, values_index_selvec, i,
                                    is_root);
    }
  }
  return sel.Convert<WRITE_DATA>(elements, result);
}

}  // namespace duckdb::variant
