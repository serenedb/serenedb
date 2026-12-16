//===----------------------------------------------------------------------===//
//                         DuckDB
//
// decoder/dictionary_decoder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <stdint.h>

#include "iresearch/duckdb.hpp"
#include "iresearch/parquet/parquet_rle_bp_decoder.hpp"
#include "iresearch/parquet/resizable_buffer.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include <memory>
#include "iresearch/planner/table_filter.hpp"
#include "iresearch/planner/table_filter_state.hpp"

namespace duckdb {
class ColumnReader;
struct TableFilterState;
class DictionaryEntry;
class ResizeableBuffer;
class Vector;

class DictionaryDecoder {
public:
	explicit DictionaryDecoder(ColumnReader &reader);

public:
	void InitializeDictionary(idx_t dictionary_size, optional_ptr<const TableFilter> filter,
	                          optional_ptr<TableFilterState> filter_state, bool has_defines);
	void InitializePage();
	idx_t Read(uint8_t *defines, idx_t read_count, Vector &result, idx_t result_offset);
	void Skip(uint8_t *defines, idx_t skip_count);
	bool CanFilter(const TableFilterState &filter_state);
	void Filter(uint8_t *defines, idx_t read_count, Vector &result, SelectionVector &sel, idx_t &approved_tuple_count);
	void ResetFilter(const TableFilterState &state);
	bool HasFilter(TableFilterState &state);
	bool HasFilteredOutAllValues() const {
		return filter_rejects_null && filter_cache && filter_cache->CanSkipAll();
	}

private:
	void CreateFilterCache(TableFilterState &state);
	idx_t GetValidValues(uint8_t *defines, idx_t read_count, idx_t result_offset);
	void ConvertDictToSelVec(uint32_t *offsets, const SelectionVector &rows, idx_t count);

private:
	ColumnReader &reader;
	ResizeableBuffer &offset_buffer;
	std::unique_ptr<RleBpDecoder> dict_decoder;
	SelectionVector valid_sel;
	SelectionVector dictionary_selection_vector;
	idx_t dictionary_size;
	buffer_ptr<DictionaryEntry> dictionary;
	std::unique_ptr<TableFilterCache> filter_cache;
	bool filter_rejects_null = false;
	bool can_have_nulls;
};

} // namespace duckdb
