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
#include <span>
#include <string_view>
#include <variant>
#include <vector>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_tree.hpp"
#include "iresearch/index/selected_rows.hpp"
#include "iresearch/index/shared_columns.hpp"
#include "iresearch/index/variant_field_reader.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

struct DocRows {
  std::span<const irs::doc_id_t> docs;

  size_t size() const noexcept { return docs.size(); }
  uint32_t operator[](size_t i) const noexcept { return docs[i]; }
};

struct ExtractPath {
  std::vector<size_t> struct_fields;
  duckdb::LogicalType field_type = duckdb::LogicalType::INVALID;
  std::vector<std::string_view> variant_keys;
  SharedPart shared = SharedPart::None;

  bool Empty() const noexcept {
    return struct_fields.empty() && variant_keys.empty();
  }
  bool Holds(const ExtractPath& field) const noexcept;
  bool SamePlace(const ExtractPath& other) const noexcept {
    return struct_fields == other.struct_fields &&
           variant_keys == other.variant_keys;
  }
};

struct ColumnstoreProjection {
  duckdb::idx_t output_slot;
  irs::field_id column_id;
  ExtractPath extract_path;
  // The type the statement reads the column with, or the field at the path. The
  // type in a segment can hold names of an enum that have changed since.
  duckdb::LogicalType type = duckdb::LogicalType::INVALID;
  ScanColumn output;

  bool IsExtract() const noexcept { return !extract_path.Empty(); }
  bool NeedsBinding(const ColumnReader& column) const noexcept {
    return IsExtract() || extract_path.shared != SharedPart::None ||
           column.Type().id() == duckdb::LogicalTypeId::VARIANT;
  }
};

const irs::ColumnReader* DirectExtractLeaf(
  const irs::ColumnReader& column, const ExtractPath& path,
  const duckdb::LogicalType& scan_type);

std::unique_ptr<duckdb::BaseStatistics> FieldStatistics(
  const duckdb::BaseStatistics& column, const ExtractPath& path,
  const duckdb::LogicalType& type);

class ExtractBinding {
 public:
  ExtractBinding(const irs::ColumnReader& column, irs::ReadContext& ctx,
                 const ExtractPath& path, const duckdb::LogicalType& scan_type,
                 duckdb::ClientContext& context, SharedColumns& shared);

  ExtractBinding(const ExtractBinding&) = delete;
  ExtractBinding& operator=(const ExtractBinding&) = delete;

  void Read(const SelectedRows& rows, duckdb::Vector& out, duckdb::idx_t at,
            bool entire);
  void Rewind();
  FieldBounds BoundsAt(uint64_t row) const;

 private:
  const irs::ColumnReader& _leaf;
  const ExtractPath& _path;
  const duckdb::LogicalType _scan_type;
  duckdb::ClientContext& _context;
  std::variant<ColumnTree, VariantFieldReader> _reader;
  std::unique_ptr<irs::ColumnReader::VectorScratch> _scratch;
  std::unique_ptr<irs::ColumnReader::VectorScratch> _casted;
};

}  // namespace irs
