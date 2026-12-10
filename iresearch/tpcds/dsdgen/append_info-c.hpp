#pragma once

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/main/connection.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/catalog/catalog.hpp"

#include <memory>
#include <cstdint>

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
	tpcds_append_information(duckdb::ClientContext &context_p, duckdb::TableCatalogEntry &table,
	                         duckdb::TableAppend &append);

	duckdb::ClientContext &context;
	duckdb::unique_ptr<duckdb::TableAppendSink> sink;
	duckdb::DataChunk chunk;
	duckdb::vector<duckdb::LogicalType> types;
	duckdb::vector<TPCDSAppendType> append_types;
	duckdb::vector<uint8_t> decimal_scales;
	duckdb::idx_t row = 0;
	duckdb::idx_t active_row = duckdb::DConstants::INVALID_INDEX;
	duckdb::idx_t active_col = 0;

	tpcds_table_def table_def;

	bool IsNull(int nColumn);
	void BeginRow();
	void EndRow();
	void FlushChunk();
	void Close();
	void Combine(duckdb::TableAppend &append);
	duckdb::Vector &NextColumn();
	TPCDSAppendType ActiveAppendType() const;
	uint8_t ActiveDecimalScale() const;
	void AppendNull();
	void AppendVarchar(const char *value);
	void AppendKey(int64_t value);
	void AppendInteger(int32_t value);
	void AppendIntegerDecimal(int32_t value);
	void AppendBoolean(int32_t value);
	void AppendDate(duckdb::date_t value);
	void AppendDecimal(int64_t value);
};

} // namespace tpcds
