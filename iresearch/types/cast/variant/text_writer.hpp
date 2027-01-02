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
#include <span>

#include "iresearch/types/cast/variant/leaves.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/variant/builder.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class VariantTextWriter {
 public:
  explicit VariantTextWriter(VariantLeaves& leaves) : _leaves{leaves} {}

  void Add(idx_t position, const VariantNode& value) {
    _rows.push_back({position, _pieces.size()});
    _emitter.Emit(value, *this);
  }

  void Write(std::span<const string_t* const> texts_of_leaves, Vector& result);

 private:
  friend class VariantEmitter<VariantNode>;
  friend class VariantEmitter<PlainVariantNode>;

  enum Kind : uint32_t {
    kNull,
    kTrue,
    kFalse,
    kObject,
    kArray,
    kKey,
    kText,
    kFirstLeaves,
  };

  struct Row {
    idx_t position;
    idx_t first_piece;
  };

  struct Piece {
    uint32_t kind;
    uint32_t index;
  };

  struct Container {
    uint32_t size;
    uint32_t left;
    bool is_object;
  };

  void EmitNull() { _pieces.push_back({kNull, 0}); }

  template<typename Node>
  void EmitPrimitiveNode(const Node& node, VariantLogicalType type_id) {
    switch (type_id) {
      case VariantLogicalType::VARIANT_NULL:
        EmitNull();
        break;
      case VariantLogicalType::BOOL_TRUE:
        _pieces.push_back({kTrue, 0});
        break;
      case VariantLogicalType::BOOL_FALSE:
        _pieces.push_back({kFalse, 0});
        break;
      case VariantLogicalType::VARCHAR:
        _pieces.push_back({kText, static_cast<uint32_t>(_strings.size())});
        _strings.push_back(node.GetString());
        break;
      default: {
        const auto [group, index] = _leaves.Add(node, type_id);
        _pieces.push_back({kFirstLeaves + group, index});
        break;
      }
    }
  }

  idx_t BeginObject(idx_t n) { return Begin(kObject, n); }
  idx_t BeginArray(idx_t n) { return Begin(kArray, n); }

  void SetKey(idx_t, idx_t, const string_t& key) {
    _pieces.push_back({kKey, static_cast<uint32_t>(_strings.size())});
    _strings.push_back(key);
  }

  void BeginChild(idx_t, idx_t) {}

  idx_t Begin(Kind kind, idx_t n) {
    _pieces.push_back({kind, static_cast<uint32_t>(n)});
    return 0;
  }

  const string_t& TextOf(Piece piece) const;
  idx_t MaxLength(std::span<const Piece> row) const;
  char* WriteNested(std::span<const Piece> row, char* out);

  VariantLeaves& _leaves;
  std::span<const string_t* const> _leaf_texts;
  VariantEmitter<VariantNode> _emitter;
  irs::TrackedVector<Row> _rows;
  irs::TrackedVector<Piece> _pieces;
  irs::TrackedVector<string_t> _strings;
  irs::TrackedVector<Container> _containers;
  irs::ScratchVector<char> _long_text;
};

}  // namespace duckdb
