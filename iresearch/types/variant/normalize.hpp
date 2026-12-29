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

#include <absl/functional/function_ref.h>

#include <span>

#include "iresearch/types/variant/blob_writer.hpp"
#include "iresearch/types/variant/utils.hpp"

namespace duckdb {

struct VariantNormalizerState {
 public:
  VariantNormalizerState(idx_t result_row, VariantVectorData& source,
                         OrderedOwningStringMap<uint32_t>& dictionary,
                         SelectionVector& keys_selvec);

 public:
  data_ptr_t GetDestination();
  uint32_t GetOrCreateIndex(const string_t& key);

 public:
  uint32_t keys_size = 0;
  uint32_t children_size = 0;
  uint32_t values_size = 0;
  uint32_t blob_size = 0;

  VariantVectorData& source;
  OrderedOwningStringMap<uint32_t>& dictionary;
  SelectionVector& keys_selvec;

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
  //! Write an OBJECT of some of the fields of an object
  static void WriteFields(const UnifiedVariantVectorData& variant, idx_t row,
                          const VariantNestedData& nested_data,
                          std::span<const uint32_t> fields,
                          VariantNormalizerState& state);

 public:
  static void Normalize(const Vector& input, Vector& output);
  //! Write the values of every row that 'has_values' to an unshredded VARIANT:
  //! 'write' visits them with the state of the row
  static void WriteRows(
    const Vector& input, const UnifiedVariantVectorData& variant, idx_t count,
    absl::FunctionRef<bool(idx_t row)> has_values,
    absl::FunctionRef<void(idx_t row, VariantNormalizerState& state)> write,
    Vector& output);
};

}  // namespace duckdb
