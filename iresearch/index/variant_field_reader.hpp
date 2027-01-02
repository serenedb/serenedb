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
#include <string_view>
#include <vector>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_tree.hpp"
#include "iresearch/index/selected_rows.hpp"
#include "iresearch/index/shared_columns.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/storage_index.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

bool HasTypedFields(const ColumnReader& column);

struct FieldBounds {
  BlockWindow window;
  std::unique_ptr<duckdb::BaseStatistics> stats;
};

class VariantFieldReader {
 public:
  VariantFieldReader(const ColumnReader& column, ReadContext& ctx,
                     std::span<const std::string_view> keys,
                     duckdb::StorageIndex field, SharedPart part,
                     const duckdb::LogicalType& type,
                     duckdb::ClientContext& context, SharedColumns& shared);

  void Read(const SelectedRows& rows, duckdb::Vector& out, duckdb::idx_t at,
            bool entire);
  void Rewind();
  FieldBounds BoundsAt(uint64_t row) const;

 private:
  struct RowGroup {
    uint64_t begin;
    uint64_t end;
    const ColumnReader* unshredded = nullptr;
    const ColumnReader* shredded = nullptr;
  };

  const RowGroup& RowGroupOf(uint64_t row) const;
  void Open(const RowGroup& group);
  void ReadRowGroup(const SelectedRows& rows, duckdb::Vector& out,
                    duckdb::idx_t at, bool entire);
  void ReadWhole(const SelectedRows& rows, duckdb::Vector& out,
                 duckdb::idx_t at, bool entire);
  void ExtractRest(const duckdb::Vector& variants, size_t keys,
                   duckdb::idx_t count, duckdb::Vector& out, duckdb::idx_t at,
                   bool entire);
  void Put(duckdb::Vector& variants, duckdb::idx_t count, duckdb::Vector& out,
           duckdb::idx_t at, bool entire);

  const ColumnReader& _column;
  ReadContext& _ctx;
  const duckdb::LogicalType _type;
  duckdb::ClientContext& _context;
  SharedColumns& _shared;
  std::vector<duckdb::VariantPathComponent> _path;
  const duckdb::StorageIndex _field;
  std::vector<RowGroup> _row_groups;

  const RowGroup* _open = nullptr;
  std::optional<ColumnTree> _values;
  size_t _typed_keys = 0;
  const SharedPart _part;
  bool _has_leftovers = false;

  duckdb::SelectionVector _piece;
  std::unique_ptr<ColumnReader::VectorScratch> _parts;
  std::unique_ptr<ColumnReader::VectorScratch> _extracted;
  std::unique_ptr<ColumnReader::VectorScratch> _casted;
};

}  // namespace irs
