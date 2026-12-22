//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/result_unit.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include <memory>
#include <vector>
#include "iresearch/common/winapi.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//! A piece of query output: what the buffer holds and what the consumer pops. Its concrete type is
//! fixed by the format that produced it, which the consumer checks by name before casting
class ResultUnit : public irs::utils::Castable {
public:
	DUCKDB_API ResultUnit(idx_t row_count, idx_t byte_size);
	DUCKDB_API virtual ~ResultUnit();

public:
	//! The rows in this unit
	const idx_t row_count;
	//! The bytes this unit counts against the buffer's cap
	const idx_t byte_size;

private:
	ResultUnit(const ResultUnit &) = delete;
	ResultUnit &operator=(const ResultUnit &) = delete;
};

//! A unit holding a single buffered chunk.
class ChunkUnit : public ResultUnit {
public:
	DUCKDB_API explicit ChunkUnit(std::unique_ptr<DataChunk> chunk);

public:
	std::unique_ptr<DataChunk> chunk;
};

} // namespace duckdb
