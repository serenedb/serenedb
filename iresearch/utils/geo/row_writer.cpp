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

#include "iresearch/utils/geo/row_writer.hpp"

#include <utility>

#include "iresearch/vector/shredded.hpp"

namespace irs::geo {

duckdb::string_t RowWriter::Same(const GeometryRow& row) {
  const auto blob = row.Blob();
  if (!blob) {
    row.Read(*this);
    return Finish();
  }
  if (!std::exchange(_shares_heaps, true)) {
    for (const auto& rows : _rows) {
      duckdb::StringVector::AddHeapReference(
        _result, rows.GetVectorType() == duckdb::VectorType::SHREDDED_VECTOR
                   ? duckdb::ShreddedVector::GetUnshreddedVector(rows)
                   : rows);
    }
  }
  return *blob;
}

}  // namespace irs::geo
