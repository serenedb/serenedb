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
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/variant/builder.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class VariantTextWriter {
 public:
  explicit VariantTextWriter(optional_ptr<ClientContext> client)
    : client(client) {
    leaves_of_type.fill(NO_LEAVES);
  }

  void Add(idx_t row, const VariantNode& value) {
    rows.push_back({row, pieces.size()});
    emitter.Emit(value, *this);
  }

  void Write(Vector& result);

 private:
  friend class VariantEmitter<VariantNode>;
  friend class VariantEmitter<PlainVariantNode>;

  enum Kind : uint32_t {
    NULL_VALUE,
    TRUE_VALUE,
    FALSE_VALUE,
    OBJECT,
    ARRAY,
    KEY,
    TEXT,
    FIRST_LEAVES,
  };

  struct Row {
    idx_t row;
    idx_t first_piece;
  };

  struct Piece {
    uint32_t kind;
    uint32_t index;
  };

  struct Leaves {
    LogicalType type;
    bool is_number = type.IsNumeric();
    idx_t count = 0;
    irs::ScratchVector<data_t> values;
    std::optional<Vector> cast;
    const string_t* texts = nullptr;
  };

  struct Container {
    uint32_t size;
    uint32_t left;
    bool is_object;
  };

  static constexpr uint32_t NO_LEAVES = std::numeric_limits<uint32_t>::max();

  void EmitNull() { pieces.push_back({NULL_VALUE, 0}); }

  template<typename NODE>
  void EmitPrimitiveNode(const NODE& node, VariantLogicalType type_id) {
    irs::ResolveOr<FixedVariantTypes>(
      type_id,
      [&]<typename T> IRS_FORCE_INLINE {
        AddLeaf(LeavesOf(type_id), node.template GetData<T>());
      },
      [&] { AddOther(node, type_id); });
  }

  idx_t BeginObject(idx_t n) { return Begin(OBJECT, n); }
  idx_t BeginArray(idx_t n) { return Begin(ARRAY, n); }

  void SetKey(idx_t, idx_t, const string_t& key) {
    pieces.push_back({KEY, static_cast<uint32_t>(strings.size())});
    strings.push_back(key);
  }

  void BeginChild(idx_t, idx_t) {}

  idx_t Begin(Kind kind, idx_t n) {
    pieces.push_back({kind, static_cast<uint32_t>(n)});
    return 0;
  }

  template<typename NODE>
  void AddOther(const NODE& node, VariantLogicalType type_id) {
    switch (type_id) {
      case VariantLogicalType::VARIANT_NULL:
        EmitNull();
        break;
      case VariantLogicalType::BOOL_TRUE:
        pieces.push_back({TRUE_VALUE, 0});
        break;
      case VariantLogicalType::BOOL_FALSE:
        pieces.push_back({FALSE_VALUE, 0});
        break;
      case VariantLogicalType::VARCHAR:
        pieces.push_back({TEXT, static_cast<uint32_t>(strings.size())});
        strings.push_back(node.GetString());
        break;
      case VariantLogicalType::DECIMAL: {
        const auto decimal = node.GetDecimal();
        const auto index = LeavesOf(decimal);
        irs::Resolve<DecimalTypes>(
          decimal.GetPhysicalType(), [&]<typename T> IRS_FORCE_INLINE {
            AddLeaf(index, decimal.template GetValue<T>());
          });
        break;
      }
      default:
        AddLeaf(LeavesOf(type_id), node.GetString());
        break;
    }
  }

  template<typename T>
  void AddLeaf(uint32_t index, const T& value) {
    auto& group = leaves[index];
    const auto begin = group.values.size();
    group.values.resize(begin + sizeof(T));
    Store(value, group.values.data() + begin);
    pieces.push_back(
      {FIRST_LEAVES + index, static_cast<uint32_t>(group.count++)});
  }

  uint32_t LeavesOf(VariantLogicalType type_id) {
    auto& index = leaves_of_type[static_cast<uint8_t>(type_id)];
    if (index == NO_LEAVES) [[unlikely]] {
      index = AddLeaves(VariantTypes::ToSQL(type_id));
    }
    return index;
  }
  uint32_t LeavesOf(const VariantDecimalData& decimal);
  uint32_t AddLeaves(LogicalType type);

  void CastLeaves();
  const string_t& TextOf(Piece piece) const;
  idx_t MaxLength(std::span<const Piece> row) const;
  char* WriteNested(std::span<const Piece> row, char* out);

  optional_ptr<ClientContext> client;
  VariantEmitter<VariantNode> emitter;
  std::vector<Row> rows;
  std::vector<Piece> pieces;
  std::vector<string_t> strings;
  std::vector<Leaves> leaves;
  std::array<uint32_t, static_cast<size_t>(VariantLogicalType::ENUM_SIZE)>
    leaves_of_type;
  std::vector<Container> containers;
  irs::ScratchVector<char> long_text;
};

}  // namespace duckdb
