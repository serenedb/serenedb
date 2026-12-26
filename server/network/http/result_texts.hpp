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

#include <cstddef>
#include <cstdint>
#include <iresearch/common/typedefs.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/formats/value_text.hpp>
#include <string_view>
#include <vector>

#include "utils/json_builder.hpp"

namespace duckdb {

class QueryResult;
class Vector;

}  // namespace duckdb
namespace sdb::network::http {

enum class CellText : uint8_t {
  kText,
  kSqlText,
  kEsJson,
};

class ColumnTexts {
 public:
  ColumnTexts(duckdb::QueryResult& result, duckdb::idx_t column, CellText text,
              duckdb::LogicalTypeId as = duckdb::LogicalTypeId::INVALID);

  size_t size() const { return _nulls.size(); }
  bool empty() const { return _nulls.empty(); }
  bool IsNull(size_t row) const { return _nulls[row]; }
  std::string_view operator[](size_t row) const {
    return _text.View().substr(_offsets[row],
                               _offsets[row + 1] - _offsets[row]);
  }

 private:
  void AppendChunk(duckdb::Vector& vector, duckdb::idx_t count);
  void AppendStrings(const duckdb::Vector& vector, duckdb::idx_t count);
  template<typename Form>
  void AppendValueTexts(const duckdb::Vector& vector, duckdb::idx_t count);
  // Appends every value but null with `append`.
  template<typename T, typename Append>
  void AppendEach(const duckdb::Vector& vector, duckdb::idx_t count,
                  Append append);
  void AppendCast(duckdb::Vector& vector, duckdb::idx_t count,
                  const duckdb::LogicalType& type);
  void EndRow(bool null);

  CellText _kind;
  utils::JsonBuilder _text;
  std::vector<size_t> _offsets{0};
  std::vector<bool> _nulls;
  duckdb::ValueTextColumn _writer;
  std::vector<uint32_t> _sizes;
  std::vector<char*> _cursors;
};

template<typename T>
std::vector<T> ColumnValues(duckdb::QueryResult& result, duckdb::idx_t column);

}  // namespace sdb::network::http
