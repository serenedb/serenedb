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
#include <vector>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/selected_rows.hpp"
#include "iresearch/index/shared_columns.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

enum class SharedPart : uint8_t {
  None,
  Whole,
  Fields,
};

class ColumnTree {
 public:
  ColumnTree(const ColumnReader& column, ReadContext& ctx,
             SharedColumns& shared, SharedPart part);

  const ColumnReader& Column() const noexcept { return *_root.column; }

  void Read(const SelectedRows& rows, duckdb::Vector& out, duckdb::idx_t at,
            bool entire) {
    Read(_root, rows, out, at, entire);
  }
  void Rewind() { InitScan(_root); }

 private:
  struct Node {
    const ColumnReader* column;
    bool is_shared = false;
    ColumnReader::ScanState state;
    std::vector<Node> fields;
  };

  bool HasShared(const ColumnReader& column) const;
  void Split(Node& node);
  void InitScan(Node& node);
  void Read(Node& node, const SelectedRows& rows, duckdb::Vector& out,
            duckdb::idx_t at, bool entire);

  ReadContext& _ctx;
  SharedColumns& _shared;
  Node _root;
};

}  // namespace irs
