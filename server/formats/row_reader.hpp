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

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/formats/pushed_filters.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/filter/set.hpp"

namespace duckdb {

class RowScan : public GlobalTableFunctionState {
 public:
  static constexpr column_t kRowNumber =
    MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER;

  RowScan(std::string_view path, const TableFunctionInitInput& input);

  virtual std::unique_ptr<LocalTableFunctionState> NewReader(
    ClientContext& context) = 0;
  virtual double Progress() const = 0;

  const std::string& Path() const noexcept { return _path; }
  std::span<const column_t> Columns() const noexcept { return _columns; }
  optional_ptr<const TableFilterSet> Filters() const noexcept {
    return _filters;
  }

 private:
  std::string _path;
  std::vector<column_t> _columns;
  optional_ptr<const TableFilterSet> _filters;
};

class RowReader : public LocalTableFunctionState {
 public:
  RowReader(ClientContext& context, const RowScan& scan);

  virtual bool Claim() = 0;

  void Scan(TableFunctionInput& input, DataChunk& output);
  void Lookup(TableFunctionInput& input, DataChunk& output);

 protected:
  virtual idx_t LoadNext() = 0;
  virtual size_t LoadRows(std::span<const int64_t> ascending,
                          std::vector<uint32_t>& existing) = 0;
  virtual void Decode(Vector& out, column_t column,
                      std::span<const uint32_t> rows, idx_t offset) = 0;

 private:
  template<typename Read>
  void InFile(Read&& read) const;
  void DecodeAll(DataChunk& output, std::span<const uint32_t> rows,
                 idx_t offset);
  idx_t Write(DataChunk& output, idx_t count);

  const RowScan& _scan;
  PushedFilters _filters;
  std::vector<uint32_t> _existing;
};

TableFunction RowReaderFunction(const char* name, table_function_bind_t bind,
                                table_function_init_global_t start);

TableFunctionMultiFileSettings RowReaderSettings(const char* reader_type);

}  // namespace duckdb
