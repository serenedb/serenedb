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

#include "iresearch/index/column_tree.hpp"

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"

namespace irs {

ColumnTree::ColumnTree(const ColumnReader& column, ReadContext& ctx,
                       SharedColumns& shared, SharedPart part)
  : _ctx{ctx}, _shared{shared}, _root{.column = &column} {
  if (part == SharedPart::Whole) {
    _shared.Add(column);
    _root.is_shared = true;
  } else if (part == SharedPart::Fields && !column.InMemory() &&
             HasShared(column)) {
    Split(_root);
  }
  InitScan(_root);
}

bool ColumnTree::HasShared(const ColumnReader& column) const {
  for (size_t i = 0; i < column.StructFieldCount(); ++i) {
    const auto& field = column.StructField(i);
    if (_shared.Has(field) || HasShared(field)) {
      return true;
    }
  }
  return false;
}

void ColumnTree::Split(Node& node) {
  const auto count = node.column->StructFieldCount();
  node.fields.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    const auto& column = node.column->StructField(i);
    auto& field = node.fields.emplace_back(&column, _shared.Has(column));
    if (!field.is_shared && HasShared(column)) {
      Split(field);
    }
  }
}

void ColumnTree::InitScan(Node& node) {
  if (node.is_shared) {
    return;
  }
  if (node.fields.empty()) {
    node.state = node.column->InitScan(_ctx);
    return;
  }
  if (const auto* validity = node.column->Validity()) {
    node.state = validity->InitScan(_ctx);
  }
  for (auto& field : node.fields) {
    InitScan(field);
  }
}

void ColumnTree::Read(Node& node, const SelectedRows& rows, duckdb::Vector& out,
                      duckdb::idx_t at, bool entire) {
  if (node.is_shared) {
    const auto& values =
      _shared.Read(*node.column, *node.column, out.GetType(), _ctx, rows);
    if (entire && at == 0) {
      out.Reference(values);
    } else {
      duckdb::VectorOperations::Copy(values, out, rows.count, 0, at);
    }
    return;
  }
  if (node.fields.empty()) {
    column_internal::GatherSelected(*node.column, node.state, rows.anchor,
                                    rows.sel, rows.count, rows.span, out, at,
                                    entire);
    return;
  }
  if (const auto* validity = node.column->Validity()) {
    validity->GatherScatter(node.state, rows.anchor, rows.sel, rows.count, out,
                            at);
  }
  auto& entries = duckdb::StructVector::GetEntries(out);
  for (size_t i = 0; i < node.fields.size(); ++i) {
    Read(node.fields[i], rows, entries[i], at, entire);
  }
}

}  // namespace irs
