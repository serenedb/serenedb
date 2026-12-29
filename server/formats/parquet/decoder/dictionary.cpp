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

#include "server/formats/parquet/decoder/dictionary.hpp"

#include <algorithm>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/state.hpp"

namespace duckdb {

DictionaryDecoder::DictionaryDecoder(ColumnReader& reader)
  : reader(reader),
    offset_buffer(reader.encoding_buffers[0]),
    valid_sel(STANDARD_VECTOR_SIZE),
    dictionary_selection_vector(STANDARD_VECTOR_SIZE),
    dictionary_size(0) {}

void DictionaryDecoder::InitializeDictionary(
  idx_t new_dictionary_size, optional_ptr<TableFilterState> filter_state,
  bool has_defines) {
  dictionary_size = new_dictionary_size;
  filter_cache.reset();
  filter_rejects_null = false;
  can_have_nulls = has_defines;

  // we use the last entry as a NULL, dictionary vectors don't have a separate
  // validity mask
  const auto duckdb_dictionary_size = dictionary_size + can_have_nulls;
  dictionary = DictionaryVector::CreateReusableDictionary(
    reader.Type(), duckdb_dictionary_size);
  auto& dictionary_data = dictionary->data;
  auto& dict_validity = FlatVector::ValidityMutable(dictionary_data);
  dict_validity.Reset(duckdb_dictionary_size);
  if (can_have_nulls) {
    dict_validity.SetInvalid(dictionary_size);
  }

  // now read the non-NULL values from Parquet
  reader.Plain(reader.block, nullptr, dictionary_size, 0, dictionary_data);

  if (filter_state && CanFilter(*filter_state)) {
    CreateFilterCache(*filter_state);
  }
}

void DictionaryDecoder::InitializePage() {
  // where is it otherwise??
  auto& block = reader.block;
  auto dict_width = block->read<uint8_t>();
  dict_decoder =
    std::make_unique<RleBpDecoder>(block->ptr, block->len, dict_width);
  block->inc(block->len);
}

void DictionaryDecoder::ConvertDictToSelVec(uint32_t* offsets,
                                            const SelectionVector& rows,
                                            idx_t count) {
  D_ASSERT(count <= STANDARD_VECTOR_SIZE);
  for (idx_t idx = 0; idx < count; idx++) {
    auto row_idx = rows.get_index(idx);
    auto offset = offsets[idx];
    if (offset >= dictionary_size) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Parquet file is likely corrupted, dictionary "
                              "offset out of range"));
    }
    dictionary_selection_vector.set_index(row_idx, offset);
  }
}

idx_t DictionaryDecoder::GetValidValues(uint8_t* defines, idx_t read_count,
                                        idx_t result_offset) {
  idx_t valid_count = read_count;
  if (defines) {
    D_ASSERT(can_have_nulls);
    valid_count = 0;
    for (idx_t i = 0; i < read_count; i++) {
      valid_sel.set_index(valid_count, i);
      dictionary_selection_vector.set_index(i, dictionary_size);
      valid_count += defines[result_offset + i] == reader.MaxDefine();
    }
  }
  return valid_count;
}

idx_t DictionaryDecoder::Read(uint8_t* defines, idx_t read_count,
                              Vector& result, idx_t result_offset) {
  if (!dictionary) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Parquet file is likely corrupted, missing dictionary"));
  }
  idx_t valid_count = GetValidValues(defines, read_count, result_offset);
  if (valid_count == read_count) {
    // all values are valid - we can directly decompress the offsets into the
    // selection vector
    dict_decoder->GetBatch<uint32_t>(
      data_ptr_cast(dictionary_selection_vector.data()),
      NumericCast<uint32_t>(valid_count));
    // we do still need to verify the offsets though
    uint32_t max_index = 0;
    for (idx_t idx = 0; idx < valid_count; idx++) {
      max_index = std::max(max_index, dictionary_selection_vector[idx]);
    }
    if (max_index >= dictionary_size) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Parquet file is likely corrupted, dictionary "
                              "offset out of range"));
    }
  } else if (valid_count > 0) {
    // for the valid entries - decode the offsets
    offset_buffer.reset();
    offset_buffer.resize(reader.reader.allocator,
                         sizeof(uint32_t) * valid_count);
    dict_decoder->GetBatch<uint32_t>(offset_buffer.ptr,
                                     NumericCast<uint32_t>(valid_count));
    ConvertDictToSelVec(reinterpret_cast<uint32_t*>(offset_buffer.ptr),
                        valid_sel, valid_count);
  }
#ifdef DEBUG
  dictionary_selection_vector.Verify(read_count,
                                     dictionary_size + can_have_nulls);
#endif
  if (result_offset == 0) {
    result.Dictionary(dictionary, dictionary_selection_vector, read_count);
    D_ASSERT(result.GetVectorType() == VectorType::DICTIONARY_VECTOR);
  } else {
    D_ASSERT(result.GetVectorType() == VectorType::FLAT_VECTOR);
    ImmutableStrings::Copy(dictionary->data, result,
                           dictionary_selection_vector, read_count, 0,
                           result_offset);
  }
  return valid_count;
}

void DictionaryDecoder::Skip(uint8_t* defines, idx_t skip_count) {
  if (!dictionary) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Parquet file is likely corrupted, missing dictionary"));
  }
  idx_t valid_count = reader.GetValidCount(defines, skip_count);
  // skip past the valid offsets
  dict_decoder->Skip(NumericCast<uint32_t>(valid_count));
}

bool DictionaryDecoder::CanFilter(const TableFilterState& filter_state) {
  return dictionary_size > 0 && filter_state.can_cache;
}

void DictionaryDecoder::CreateFilterCache(TableFilterState& state) {
  filter_cache =
    state.CreateCache(dictionary->data, dictionary_size + can_have_nulls);
  filter_rejects_null = false;
  if (filter_cache->CanSkipAll()) {
    // Skipped pages materialize NULL placeholders on the ordinary-read path.
    Vector null_value(Value(reader.Type()), count_t(1));
    auto null_cache = state.CreateCache(null_value, 1);
    filter_rejects_null = null_cache->CanSkipAll();
  }
}

void DictionaryDecoder::ResetFilter(const TableFilterState& state) {
  if (filter_cache && !filter_cache->IsValidFor(state.cache_identity)) {
    filter_cache.reset();
    filter_rejects_null = false;
  }
}

bool DictionaryDecoder::HasFilter(TableFilterState& state) {
  if (!dictionary || !CanFilter(state)) {
    return false;
  }
  if (!filter_cache) {
    CreateFilterCache(state);
  }
  return true;
}

void DictionaryDecoder::Filter(uint8_t* defines, const idx_t read_count,
                               Vector& result, SelectionVector& sel,
                               idx_t& approved_tuple_count) {
  if (!dictionary) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Parquet file is likely corrupted, missing dictionary"));
  }
  D_ASSERT(filter_cache);
  Read(defines, read_count, result, 0);
  filter_cache->Filter(dictionary_selection_vector, sel, approved_tuple_count);
}

}  // namespace duckdb
