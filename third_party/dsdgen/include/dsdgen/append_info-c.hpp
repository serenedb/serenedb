#pragma once

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/tpch/tpc_tables.hpp"

#include <cstdint>
#include <optional>
#include <vector>

namespace tpcds {

struct tpcds_table_def {
	const char *name;
	int fl_small;
	int fl_child;
	int fl_type_2;
	int first_column;
	int64_t *null_bitmap;
};

#define CALL_CENTER   0
#define DBGEN_VERSION 24

enum class TPCDSAppendType : uint8_t {
	INT32,
	INT64,
	VARCHAR,
	BOOLEAN,
	DATE,
	DECIMAL16,
	DECIMAL32,
	DECIMAL64,
	DECIMAL128
};

struct tpcds_append_information {
	tpcds_append_information(duckdb::ClientContext &context, duckdb::TpcTable &table, int table_id);

	std::optional<duckdb::TpcRows> sink;
	duckdb::DataChunk chunk;
	std::vector<TPCDSAppendType> append_types;
	std::vector<uint8_t> decimal_scales;
	duckdb::idx_t row = 0;
	duckdb::idx_t active_row = duckdb::DConstants::INVALID_INDEX;
	duckdb::idx_t active_col = 0;

	tpcds_table_def table_def;

	bool IsNull(int nColumn);
	void BeginRow();
	void EndRow();
	void FlushChunk();
	void Close();
	void Combine();
	duckdb::Vector &NextColumn();
	TPCDSAppendType ActiveAppendType() const;
	uint8_t ActiveDecimalScale() const;
	void AppendNull();
	void AppendVarchar(const char *value);
	void AppendKey(int64_t value);
	void AppendInteger(int32_t value);
	void AppendIntegerDecimal(int32_t value);
	void AppendDate(duckdb::date_t value);
	void AppendDecimal(int64_t value);
};

} // namespace tpcds
