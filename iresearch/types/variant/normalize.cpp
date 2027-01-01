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

#include <span>

#include "iresearch/types/cast/variant/to_variant_fwd.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/variant.hpp"

namespace duckdb {

VariantNormalizerState::VariantNormalizerState(
  idx_t result_row, VariantVectorData& source,
  OrderedOwningStringMap<uint32_t>& dictionary, SelectionVector& keys_selvec,
  VariantKeySorter& key_sorter)
  : source(source),
    dictionary(dictionary),
    keys_selvec(keys_selvec),
    key_sorter(key_sorter),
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

void VariantNormalizer::VisitMetadata(VariantLogicalType type_id,
                                      VariantNormalizerState& state) {
  state.type_ids[state.values_size] = static_cast<uint8_t>(type_id);
  state.byte_offsets[state.values_size] = state.blob_size;
  state.values_size++;
}

void VariantNormalizer::VisitArray(PlainVariantNode array, idx_t depth,
                                   VariantNormalizerState& state) {
  const auto nested_data = array.GetNestedData();
  uint32_t result_children_idx = state.children_size;
  Write(state, VariantNestedData{nested_data.child_count, result_children_idx});
  state.children_size += nested_data.child_count;

  for (idx_t i = 0; i < nested_data.child_count; i++) {
    //! Set the 'values_index' for the child, and set the 'keys_index' to NULL
    state.values_indexes[result_children_idx] = state.values_size;
    state.keys_index_validity.SetInvalid(state.children_offset +
                                         result_children_idx);
    result_children_idx++;

    //! Visit the child value
    VariantVisitor<VariantNormalizer>::Visit(
      array.GetChild(nested_data.children_idx + i), depth + 1, state);
  }
}

namespace {

struct ChosenFields {
  PlainVariantObject object;
  std::span<const uint32_t> chosen;

  idx_t size() const { return chosen.size(); }
  static constexpr bool IsMissing(idx_t) { return false; }
  const string_t& Key(idx_t position) const {
    return object.Key(chosen[position]);
  }
  PlainVariantNode Value(idx_t position) const {
    return object.Value(chosen[position]);
  }
};

template<typename OBJECT>
void WriteObject(const OBJECT& object, idx_t depth,
                 VariantNormalizerState& state) {
  const auto keys = state.key_sorter.Sort(object, depth);
  auto count = static_cast<uint32_t>(keys.size());
  for (idx_t i = 1; i < keys.size(); i++) {
    count -= keys[i].key == keys[i - 1].key;
  }
  auto child_position = state.children_size;
  auto key_position = state.keys_size;
  VariantNormalizer::Write(state, VariantNestedData{count, child_position});
  state.children_size += count;
  state.keys_size += count;
  for (idx_t i = 0; i < keys.size(); i++) {
    const auto& [key, position] = keys[i];
    if (i != 0 && keys[i - 1].key == key) {
      continue;
    }
    state.keys_selvec.set_index(
      state.keys_offset + key_position,
      VariantUtils::GetOrCreateIndex(state.dictionary, key));
    state.values_indexes[child_position] = state.values_size;
    state.keys_indexes[child_position] = key_position;
    child_position++;
    key_position++;
    VariantVisitor<VariantNormalizer>::Visit(object.Value(position), depth + 1,
                                             state);
  }
}

}  // namespace

void VariantNormalizer::VisitObject(PlainVariantNode object, idx_t depth,
                                    VariantNormalizerState& state) {
  WriteObject(object.GetObjectChildren(), depth, state);
}

void VariantNormalizer::WriteFields(PlainVariantNode object,
                                    std::span<const uint32_t> fields,
                                    VariantNormalizerState& state) {
  VisitMetadata(VariantLogicalType::OBJECT, state);
  WriteObject(ChosenFields{object.GetObjectChildren(), fields}, 0, state);
}

idx_t VariantNormalizer::MaxBlobSize(const UnifiedVariantVectorData& variant,
                                     idx_t row) {
  const auto offset_size =
    EncodingUtil::LEB128Size(variant.GetChildrenListEntry(row).length);
  return variant.GetData(row).GetSize() +
         variant.GetValuesListEntry(row).length * (offset_size - 1);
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
      VariantVisitor<VariantNormalizer>::Visit(
        PlainVariantNode(variant, row, 0), 0, state);
    },
    output);
}

}  // namespace duckdb
