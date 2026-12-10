//===----------------------------------------------------------------------===//
//                         DuckDB
//
// decoder/delta_binary_packed_decoder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <stdint.h>

#include "iresearch/duckdb.hpp"
#include "iresearch/parquet/parquet_dbp_decoder.hpp"
#include "iresearch/parquet/resizable_buffer.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/unique_ptr.hpp"

namespace duckdb {
class ColumnReader;
class ResizeableBuffer;
class Vector;

class DeltaBinaryPackedDecoder {
public:
	explicit DeltaBinaryPackedDecoder(ColumnReader &reader);

public:
	void InitializePage();
	void Read(uint8_t *defines, idx_t read_count, Vector &result, idx_t result_offset);
	void Skip(uint8_t *defines, idx_t skip_count);

private:
	ColumnReader &reader;
	ResizeableBuffer &decoded_data_buffer;
	unique_ptr<DbpDecoder> dbp_decoder;
};

} // namespace duckdb
