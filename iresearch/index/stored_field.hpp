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
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_tree.hpp"
#include "iresearch/io/files/file_range.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/variant/variant.hpp"

namespace irs {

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

const ColumnReader* DirectExtractLeaf(const ColumnReader& column,
                                      const ExtractPath& path,
                                      const duckdb::LogicalType& scan_type);

std::unique_ptr<duckdb::BaseStatistics> FieldStatistics(
  const duckdb::BaseStatistics& column, const ExtractPath& path,
  const duckdb::LogicalType& type);

bool HasTypedFields(const ColumnReader& column);

struct BlockBounds {
  bool Hold(uint64_t row) const noexcept {
    return window.begin <= row && row < window.end;
  }
  void Locate(const ColumnReader& column, uint64_t row) {
    window = column.Locate(row, window);
    stats = &column.DataBlocks()[window.block].statistics;
  }

  BlockWindow window;
  const duckdb::BaseStatistics* stats = nullptr;
  std::unique_ptr<duckdb::BaseStatistics> derived;
};

class StoredField {
 public:
  struct RowGroup {
    uint64_t begin;
    uint64_t end;
    const ColumnReader* unshredded = nullptr;
    const ColumnReader* shredded = nullptr;
  };

  struct Values {
    const ColumnReader* column = nullptr;
    size_t typed_keys = 0;
    bool has_leftovers = false;
  };

  explicit StoredField(const ColumnReader& column) : _leaf{&column} {}
  StoredField(const ColumnReader& column, const ExtractPath& path);

  const ColumnReader& Leaf() const noexcept { return *_leaf; }
  std::span<const duckdb::VariantPathComponent> Keys() const noexcept {
    return _keys;
  }
  bool HasRowGroups() const noexcept { return !_row_groups.empty(); }
  const RowGroup& RowGroupOf(uint64_t row) const;
  Values ValuesIn(const RowGroup& group) const;

  void Locate(uint64_t row, const duckdb::LogicalType& type,
              BlockBounds& bounds) const;
  uint64_t CollectBlocks(uint64_t first, uint64_t last,
                         std::vector<duckdb::FileRange>& out) const;

 private:
  struct Node {
    const ColumnReader* column;
    size_t typed_keys;
  };

  Node Descend(const RowGroup& group) const;

  const ColumnReader* _leaf;
  std::vector<duckdb::VariantPathComponent> _keys;
  std::vector<RowGroup> _row_groups;
};

}  // namespace irs
