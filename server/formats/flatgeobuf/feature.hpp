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

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/arrow/flatbuffer.hpp"
#include "server/formats/flatgeobuf/file.hpp"
#include "server/formats/flatgeobuf/layout.hpp"

namespace irs::flatgeobuf {

class ShapeDecoder {
 public:
  ShapeDecoder(const Header& header, duckdb::StringHeap& heap);

  bool Decode(std::span<const std::byte> feature, duckdb::string_t& out);

 private:
  void Shape(const duckdb::FlatBufferTable& table, ShapeType type);
  void Lines(const duckdb::FlatBufferTable& table, duckdb::GeometryType type);
  geo::Vertices VerticesOf(const duckdb::FlatBufferTable& table);
  duckdb::FlatBufferVector VectorOf(const duckdb::FlatBufferTable& table,
                                    GeometryField field, size_t width);
  void CheckTable();
  void Spend(size_t bytes);

  geo::ShapeWriter _writer;
  geo::Columns _columns;
  size_t _unread = 0;
  ShapeType _type;
  duckdb::VertexType _axes;
};

class PropertyReader {
 public:
  PropertyReader(const Header& header, std::span<const uint32_t> wanted);

  void Load(const FeatureBlock& block, size_t first, size_t count);

  void Decode(duckdb::Vector& out, uint32_t column,
              std::span<const uint32_t> rows, duckdb::idx_t offset) const;

 private:
  static constexpr uint32_t kUnwanted = 0xffffffff;

  void Locate(std::span<const std::byte> feature, const std::byte** places);

  const Header& _header;
  std::vector<uint32_t> _slots;
  std::vector<const std::byte*> _places;
  uint32_t _wanted = 0;
};

std::optional<ColumnType> ColumnTypeOf(const duckdb::LogicalType& type);

duckdb::LogicalType WrittenAs(const duckdb::LogicalType& type);

struct Summary {
  void Add(const Summary& other) noexcept;
  ShapeType Type() const noexcept;

  uint64_t count = 0;
  uint32_t types = 0;
  uint32_t axes = 0;
  Node box = Nowhere();

  static Node Nowhere() noexcept;
};

class FeatureEncoder {
 public:
  void SetColumns(std::span<const duckdb::Vector> vectors,
                  std::span<const uint16_t> fields);

  Node Encode(const geo::GeometryRow* shape, duckdb::idx_t row,
              ScratchVector<std::byte>& out, Summary& summary);

 private:
  struct Column {
    duckdb::UnifiedVectorFormat format;
    duckdb::LogicalType type;
    uint16_t index;
  };

  size_t Shape(const geo::GeometryTree::Node& node,
               ScratchVector<std::byte>& out, size_t start);
  void Properties(duckdb::idx_t row, ScratchVector<std::byte>& out);

  geo::GeometryTree _tree;
  std::vector<Column> _columns;
  Node _box;
  std::array<double, 2> _sums;
};

}  // namespace irs::flatgeobuf
