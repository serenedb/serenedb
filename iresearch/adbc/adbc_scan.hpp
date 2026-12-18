////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/adbc/adbc_driver.hpp"
#include "iresearch/function/table/arrow.hpp"
#include "iresearch/function/table_function.hpp"

namespace duckdb {

// identifier inside the pair of characters the other database quotes names
// with, the closing one doubled where the name holds it.
std::string AdbcQuote(std::string_view identifier, std::string_view delimiter);

// Produces the rows of a query. A driver that cannot describe a result
// without running the query runs it when the function is bound, and the scan
// reads that stream.
class AdbcScanFactory final : public ArrowScanFactory {
 public:
  AdbcScanFactory(std::shared_ptr<AdbcPool> pool, std::string query);

  void GetSchema(ArrowSchema& schema) final;
  std::unique_ptr<ArrowArrayStreamWrapper> ProduceStream(
    ArrowStreamParameters& parameters) final;

 private:
  std::shared_ptr<AdbcPool> _pool;
  std::string _query;
  std::unique_ptr<AdbcStream> _described;
};

std::unique_ptr<ArrowScanFunctionData> BindAdbcScan(
  ClientContext& context, std::shared_ptr<AdbcScanFactory> factory);

// A table of an attached database: table is its name quoted for the other
// database, names and types are its columns as the catalog shows them.
struct AdbcTableScanData final : TableFunctionData {
  std::shared_ptr<AdbcPool> pool;
  std::string table;
  std::string delimiter;
  std::vector<std::string> names;
  std::vector<LogicalType> types;
};

// Reads the columns the plan asks for. A driver may type a column by the
// values it finds, so the rows are cast to the types the catalog shows.
TableFunction AdbcTableScanFunction();

}  // namespace duckdb
