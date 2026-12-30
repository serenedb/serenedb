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

#include <compare>
#include <cstdint>
#include <span>
#include <string_view>

#include "iresearch/types/variant/blob_writer.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/variant.hpp"

namespace duckdb {

struct VariantNormalizerState {
 public:
  struct Field {
    std::string_view key;
    uint32_t child;
    auto operator<=>(const Field&) const = default;
  };

  VariantNormalizerState(idx_t result_row, VariantVectorData& source,
                         OrderedOwningStringMap<uint32_t>& dictionary,
                         SelectionVector& keys_selvec,
                         irs::TrackedVector<Field>& fields);

 public:
  data_ptr_t GetDestination() { return blob_data + blob_size; }
  uint32_t GetOrCreateIndex(const string_t& key);

 public:
  uint32_t keys_size = 0;
  uint32_t children_size = 0;
  uint32_t values_size = 0;
  uint32_t blob_size = 0;

  VariantVectorData& source;
  OrderedOwningStringMap<uint32_t>& dictionary;
  SelectionVector& keys_selvec;
  irs::TrackedVector<Field>& fields;

  uint64_t keys_offset;
  uint64_t children_offset;
  ValidityMask& keys_index_validity;

  data_ptr_t blob_data;
  uint8_t* type_ids;
  uint32_t* byte_offsets;
  uint32_t* values_indexes;
  uint32_t* keys_indexes;
};

struct VariantNormalizer : VariantBlobWriter<VariantNormalizerState> {
  static void VisitMetadata(VariantLogicalType type_id,
                            VariantNormalizerState& state);
  static void VisitArray(const UnifiedVariantVectorData& variant, idx_t row,
                         const VariantNestedData& nested_data, idx_t depth,
                         VariantNormalizerState& state);
  static void VisitObject(const UnifiedVariantVectorData& variant, idx_t row,
                          const VariantNestedData& nested_data, idx_t depth,
                          VariantNormalizerState& state);
  static void WriteFields(const UnifiedVariantVectorData& variant, idx_t row,
                          const VariantNestedData& nested_data,
                          std::span<const uint32_t> fields,
                          VariantNormalizerState& state);

 public:
  static void Normalize(const Vector& input, Vector& output);
  template<typename HasValues, typename Write>
  static void WriteRows(const Vector& input,
                        const UnifiedVariantVectorData& variant, idx_t count,
                        HasValues&& has_values, Write&& write, Vector& output);

 private:
  static idx_t MaxBlobSize(const UnifiedVariantVectorData& variant, idx_t row);
};

template<typename HasValues, typename Write>
void VariantNormalizer::WriteRows(const Vector& input,
                                  const UnifiedVariantVectorData& variant,
                                  idx_t count, HasValues&& has_values,
                                  Write&& write, Vector& output) {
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
  irs::TrackedVector<VariantNormalizerState::Field> fields;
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

    VariantNormalizerState state(row, variant_data, dictionary, keys_selvec,
                                 fields);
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

}  // namespace duckdb
