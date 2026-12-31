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

#include <stdint.h>

#include <memory>
#include <optional>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/formats/parquet/encoding/rle_bp_decoder.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

class ColumnReader;
struct TableFilterState;
class DictionaryEntry;
class ResizeableBuffer;
class Vector;

class DictionaryDecoder {
 public:
  explicit DictionaryDecoder(ColumnReader& reader);

 public:
  void InitializeDictionary(idx_t dictionary_size,
                            optional_ptr<TableFilterState> filter_state,
                            bool has_defines);
  void InitializePage();
  idx_t Read(uint8_t* defines, idx_t read_count, Vector& result,
             idx_t result_offset);
  void Skip(uint8_t* defines, idx_t skip_count);
  bool CanFilter(const TableFilterState& filter_state) {
    return dictionary_size > 0 && filter_state.can_cache;
  }
  void Filter(uint8_t* defines, idx_t read_count, Vector& result,
              SelectionVector& sel, idx_t& approved_tuple_count);
  void ResetFilter(const TableFilterState& state);
  bool HasFilter(TableFilterState& state);
  bool HasFilteredOutAllValues() const {
    return filter_rejects_null && filter_cache && filter_cache->CanSkipAll();
  }

 private:
  void CreateFilterCache(TableFilterState& state);
  idx_t GetValidValues(uint8_t* defines, idx_t read_count, idx_t result_offset);
  void ConvertDictToSelVec(uint32_t* offsets, const SelectionVector& rows,
                           idx_t count);

 private:
  ColumnReader& reader;
  ResizeableBuffer& offset_buffer;
  std::optional<RleBpDecoder> dict_decoder;
  SelectionVector valid_sel;
  SelectionVector dictionary_selection_vector;
  idx_t dictionary_size{0};
  std::shared_ptr<DictionaryEntry> dictionary;
  std::unique_ptr<TableFilterCache> filter_cache;
  bool filter_rejects_null = false;
  bool can_have_nulls;
};

}  // namespace duckdb
