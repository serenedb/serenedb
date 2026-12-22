//===----------------------------------------------------------------------===//
//                         DuckDB
//
// decoder/rle_decoder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <stdint.h>

#include "server/database/engine.hpp"
#include "server/formats/parquet/encoding/rle_bp_decoder.hpp"
#include "iresearch/utils/typedefs.hpp"
#include <memory>

namespace duckdb {
class ColumnReader;
class ResizeableBuffer;
class Vector;

class RLEDecoder {
public:
	explicit RLEDecoder(ColumnReader &reader);

public:
	void InitializePage();
	void Read(uint8_t *defines, idx_t read_count, Vector &result, idx_t result_offset);
	void Skip(uint8_t *defines, idx_t skip_count);

private:
	ColumnReader &reader;
	ResizeableBuffer &decoded_data_buffer;
	std::unique_ptr<RleBpDecoder> rle_decoder;
};

} // namespace duckdb
