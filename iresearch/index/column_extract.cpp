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

#include "iresearch/index/column_extract.hpp"

#include <utility>
#include <variant>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace irs {

ExtractBinding::ExtractBinding(const irs::ColumnReader& column,
                               irs::ReadContext& ctx, const ExtractPath& path,
                               const duckdb::LogicalType& scan_type,
                               duckdb::ClientContext& context,
                               SharedColumns& shared)
  : _field{column, path},
    _path{path},
    _scan_type{scan_type},
    _context{context},
    _reader{_field.Leaf().Type().id() == duckdb::LogicalTypeId::VARIANT
              ? decltype(_reader){std::in_place_type<VariantFieldReader>,
                                  _field, ctx, path.shared, scan_type, context,
                                  shared}
              : decltype(_reader){std::in_place_type<ColumnTree>, _field.Leaf(),
                                  ctx, shared, path.shared}} {}

void ExtractBinding::Read(const SelectedRows& rows, duckdb::Vector& out,
                          duckdb::idx_t at, bool entire) {
  if (rows.count == 0) {
    return;
  }
  if (auto* variant = std::get_if<VariantFieldReader>(&_reader)) {
    variant->Read(rows, out, at, entire);
    return;
  }
  auto& tree = std::get<ColumnTree>(_reader);
  if (_path.Empty() || _path.field_type == _scan_type) {
    SDB_ASSERT(
      duckdb::FlatVector::Validity(out).CheckAllValid(at + rows.count, at),
      "columnstore extract leaf requires an all-valid target; "
      "validity codec AND-combines into out");
    tree.Read(rows, out, at, entire);
    return;
  }
  auto& fields = ResetScratch(_scratch, _path.field_type);
  tree.Read(rows, fields, 0, true);
  if (entire && at == 0) {
    duckdb::VectorOperations::Cast(_context, fields, out, rows.count);
    return;
  }
  auto& casted = ResetScratch(_casted, _scan_type);
  duckdb::VectorOperations::Cast(_context, fields, casted, rows.count);
  duckdb::VectorOperations::Copy(casted, out, rows.count, 0, at);
}

void ExtractBinding::Rewind() {
  std::visit([](auto& reader) { reader.Rewind(); }, _reader);
}

}  // namespace irs
