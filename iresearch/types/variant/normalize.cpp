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

#include "iresearch/types/variant/normalize.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <vector>

#include "iresearch/types/cast/variant/to_variant_fwd.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/visitor.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/variant.hpp"

namespace duckdb {

VariantNormalizerState::VariantNormalizerState(
  idx_t result_row, VariantVectorData& source,
  OrderedOwningStringMap<uint32_t>& dictionary, SelectionVector& keys_selvec)
  : source(source),
    dictionary(dictionary),
    keys_selvec(keys_selvec),
    keys_index_validity(source.keys_index_validity) {
  auto keys_list_entry = source.keys_data[result_row];
  auto values_list_entry = source.values_data[result_row];
  auto children_list_entry = source.children_data[result_row];

  keys_offset = keys_list_entry.offset;
  children_offset = children_list_entry.offset;

  blob_data = data_ptr_cast(source.blob_data[result_row].GetDataWriteable());
  type_ids = source.type_ids_data + values_list_entry.offset;
  byte_offsets = source.byte_offset_data + values_list_entry.offset;
  values_indexes = source.values_index_data + children_list_entry.offset;
  keys_indexes = source.keys_index_data + children_list_entry.offset;
}

data_ptr_t VariantNormalizerState::GetDestination() {
  return blob_data + blob_size;
}
uint32_t VariantNormalizerState::GetOrCreateIndex(const string_t& key) {
  auto unsorted_idx = dictionary.size();
  //! This will later be remapped to the sorted idx (see FinalizeVariantKeys in
  //! 'to_variant.cpp')
  return dictionary.emplace(std::make_pair(key, unsorted_idx)).first->second;
}

void VariantNormalizer::VisitMetadata(VariantLogicalType type_id,
                                      VariantNormalizerState& state) {
  state.type_ids[state.values_size] = static_cast<uint8_t>(type_id);
  state.byte_offsets[state.values_size] = state.blob_size;
  state.values_size++;
}

void VariantNormalizer::VisitArray(const UnifiedVariantVectorData& variant,
                                   idx_t row,
                                   const VariantNestedData& nested_data,
                                   idx_t depth, VariantNormalizerState& state) {
  WriteVarint(nested_data.child_count, state);
  if (!nested_data.child_count) {
    return;
  }
  uint32_t result_children_idx = state.children_size;
  WriteVarint(result_children_idx, state);
  state.children_size += nested_data.child_count;

  for (idx_t i = 0; i < nested_data.child_count; i++) {
    auto source_children_idx = nested_data.children_idx + i;
    auto values_index = variant.GetValuesIndex(row, source_children_idx);

    //! Set the 'values_index' for the child, and set the 'keys_index' to NULL
    state.values_indexes[result_children_idx] = state.values_size;
    state.keys_index_validity.SetInvalid(state.children_offset +
                                         result_children_idx);
    result_children_idx++;

    //! Visit the child value
    VariantVisitor<VariantNormalizer>::Visit(variant, row, values_index,
                                             depth + 1, state);
  }
}

template<typename FIELD>
static std::vector<uint32_t> SortedFields(uint32_t count, FIELD&& field,
                                          auto&& key_of) {
  std::vector<uint32_t> fields;
  fields.reserve(count);
  for (uint32_t i = 0; i < count; i++) {
    fields.push_back(field(i));
  }
  absl::c_stable_sort(fields, [&](uint32_t lhs, uint32_t rhs) {
    return key_of(lhs) < key_of(rhs);
  });
  const auto same = std::ranges::unique(fields, {}, key_of);
  fields.erase(same.begin(), same.end());
  return fields;
}

template<typename FIELD>
static void WriteOrderedObject(const UnifiedVariantVectorData& variant,
                               idx_t row, uint32_t children_idx, uint32_t count,
                               FIELD&& field, idx_t depth,
                               VariantNormalizerState& state) {
  VariantNormalizer::WriteVarint(count, state);
  if (!count) {
    return;
  }
  auto child_position = state.children_size;
  auto key_position = state.keys_size;
  VariantNormalizer::WriteVarint(child_position, state);
  state.children_size += count;
  state.keys_size += count;
  for (uint32_t i = 0; i < count; i++) {
    const auto source = children_idx + field(i);
    const auto& key = variant.GetKey(row, variant.GetKeysIndex(row, source));
    state.keys_selvec.set_index(state.keys_offset + key_position,
                                state.GetOrCreateIndex(key));
    state.values_indexes[child_position] = state.values_size;
    state.keys_indexes[child_position] = key_position;
    child_position++;
    key_position++;
    VariantVisitor<VariantNormalizer>::Visit(
      variant, row, variant.GetValuesIndex(row, source), depth + 1, state);
  }
}

template<typename FIELD>
static void WriteObject(const UnifiedVariantVectorData& variant, idx_t row,
                        uint32_t children_idx, uint32_t count, FIELD&& field,
                        idx_t depth, VariantNormalizerState& state) {
  const auto key_of = [&](uint32_t child) {
    return variant.GetKey(row, variant.GetKeysIndex(row, children_idx + child))
      .AsView();
  };
  for (uint32_t i = 1; i < count; i++) {
    if (key_of(field(i - 1)) >= key_of(field(i))) {
      const auto fields = SortedFields(count, field, key_of);
      WriteOrderedObject(
        variant, row, children_idx, static_cast<uint32_t>(fields.size()),
        [&](uint32_t at) { return fields[at]; }, depth, state);
      return;
    }
  }
  WriteOrderedObject(variant, row, children_idx, count, field, depth, state);
}

void VariantNormalizer::VisitObject(const UnifiedVariantVectorData& variant,
                                    idx_t row,
                                    const VariantNestedData& nested_data,
                                    idx_t depth,
                                    VariantNormalizerState& state) {
  WriteObject(
    variant, row, nested_data.children_idx, nested_data.child_count,
    [](uint32_t i) { return i; }, depth, state);
}

void VariantNormalizer::WriteFields(const UnifiedVariantVectorData& variant,
                                    idx_t row,
                                    const VariantNestedData& nested_data,
                                    std::span<const uint32_t> fields,
                                    VariantNormalizerState& state) {
  VisitMetadata(VariantLogicalType::OBJECT, state);
  WriteObject(
    variant, row, nested_data.children_idx,
    static_cast<uint32_t>(fields.size()), [&](uint32_t i) { return fields[i]; },
    0, state);
}

static idx_t MaxBlobSize(const UnifiedVariantVectorData& variant, idx_t row) {
  const auto offset_size =
    EncodingUtil::LEB128Size(variant.GetChildrenListEntry(row).length);
  return variant.GetData(row).GetSize() +
         variant.GetValuesListEntry(row).length * (offset_size - 1);
}

void VariantNormalizer::WriteRows(
  const Vector& input, const UnifiedVariantVectorData& variant, idx_t count,
  absl::FunctionRef<bool(idx_t row)> has_values,
  absl::FunctionRef<void(idx_t row, VariantNormalizerState& state)> write,
  Vector& output) {
  //! Take the original sizes of the lists, the result will be similar size,
  //! never bigger
  const auto prepare = [](const Vector& source, Vector& target) {
    const auto size = ListVector::GetTotalEntryCount(source);
    ListVector::Reserve(target, size);
    ListVector::SetListSize(target, 0);
    return size;
  };
  auto& keys = VariantVector::GetKeys(output);
  auto& children = VariantVector::GetChildren(output);
  auto& values = VariantVector::GetValues(output);
  auto& data = VariantVector::GetData(output);
  SelectionVector keys_selvec(prepare(VariantVector::GetKeys(input), keys));
  prepare(VariantVector::GetChildren(input), children);
  prepare(VariantVector::GetValues(input), values);

  auto& keys_entry = ListVector::GetChildMutable(keys);
  OrderedOwningStringMap<uint32_t> dictionary(
    StringVector::GetStringAllocator(keys_entry));

  const auto grow = [](Vector& list, list_entry_t& entry, uint32_t size) {
    entry.length = size;
    ListVector::SetListSize(list, entry.offset + size);
  };
  VariantVectorData variant_data(output);
  for (idx_t row = 0; row < count; row++) {
    if (!has_values(row)) {
      FlatVector::SetNull(output, row, true);
      continue;
    }
    auto& blob = variant_data.blob_data[row];
    const auto max_size = MaxBlobSize(variant, row);
    blob = StringVector::EmptyString(data, max_size);
    auto& keys_entry = variant_data.keys_data[row];
    auto& children_entry = variant_data.children_data[row];
    auto& values_entry = variant_data.values_data[row];
    keys_entry.offset = ListVector::GetListSize(keys);
    children_entry.offset = ListVector::GetListSize(children);
    values_entry.offset = ListVector::GetListSize(values);

    VariantNormalizerState state(row, variant_data, dictionary, keys_selvec);
    write(row, state);

    blob.SetSizeAndFinalize(state.blob_size, max_size);
    grow(keys, keys_entry, state.keys_size);
    grow(children, children_entry, state.children_size);
    grow(values, values_entry, state.values_size);
  }

  VariantUtils::FinalizeVariantKeys(output, dictionary, keys_selvec,
                                    ListVector::GetListSize(keys));
  keys_entry.Slice(keys_selvec, ListVector::GetListSize(keys));
}

void VariantNormalizer::Normalize(const Vector& input, Vector& output) {
  D_ASSERT(input.GetType() == LogicalType::VARIANT());
  RecursiveUnifiedVectorFormat format;
  Vector::RecursiveToUnifiedFormat(input, format);
  UnifiedVariantVectorData variant(format);
  WriteRows(
    input, variant, input.size(),
    [&](idx_t row) { return variant.RowIsValid(row); },
    [&](idx_t row, VariantNormalizerState& state) {
      VariantVisitor<VariantNormalizer>::Visit(variant, row, 0, 0, state);
    },
    output);
}

}  // namespace duckdb
