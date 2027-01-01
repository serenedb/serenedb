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
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/reader/group.hpp"
#include "server/optimizer/statistics/expression/derived.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb_parquet {

struct ColumnChunk;

}  // namespace duckdb_parquet
namespace duckdb {

class ClientContext;
class ThriftFileTransport;
class Vector;

//! A column reader that executes an expression over a child reader
class ExpressionColumnReader : public GroupColumnReader {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::INVALID;

 public:
  ExpressionColumnReader(
    ClientContext& context_p,
    std::vector<std::unique_ptr<ColumnReader>> child_readers,
    std::unique_ptr<Expression> expr, const ParquetColumnSchema& schema);
  ExpressionColumnReader(
    ClientContext& context_p,
    std::vector<std::unique_ptr<ColumnReader>> child_readers,
    std::unique_ptr<Expression> expr,
    std::unique_ptr<ParquetColumnSchema> owned_schema);

  DataChunk intermediate_chunk;
  std::unique_ptr<Expression> expr;
  ExpressionExecutor executor;

  // If this reader was created on top of a child reader, after-the-fact, the
  // schema needs to live somewhere
  std::unique_ptr<ParquetColumnSchema> owned_schema;

 public:
  idx_t Read(ColumnReaderInput& input, Vector& result) override;
  std::unique_ptr<BaseStatistics> Stats(
    const duckdb_parquet::RowGroup& row_group, idx_t row_group_idx) override;

  void Select(ColumnReaderInput& input, Vector& result,
              const SelectionVector& sel, idx_t approved_tuple_count) override;

  idx_t FileOffset() const override { return child_readers[0]->FileOffset(); }

 private:
  ClientContext& context;
  std::optional<DerivedStatistics> derived;
};

}  // namespace duckdb
