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

#include <memory>
#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/session/connection.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/result/query_result_stream.hpp"

namespace duckdb::plan_test {

inline std::unique_ptr<QueryResult> MaterializeSQLExportStream(
  std::unique_ptr<QueryResult> result) {
  auto statement_type = result->GetStatementType();
  auto properties = result->GetStatementProperties();
  auto names = result->GetNames();

  QueryResultStream<> stream(std::move(result));
  auto collection = std::make_unique<ColumnDataCollection>(
    Allocator::DefaultAllocator(), stream.GetTypes());
  ColumnDataAppendState append_state;
  collection->InitializeAppend(append_state);
  while (auto chunk = stream.Fetch()) {
    collection->Append(append_state, *chunk);
  }
  if (stream.HasError()) {
    return std::make_unique<QueryResult>(stream.GetErrorObject());
  }
  return std::make_unique<QueryResult>(statement_type, properties, names,
                                       std::move(collection));
}

}  // namespace duckdb::plan_test
