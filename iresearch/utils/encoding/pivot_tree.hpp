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
#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace irs::encoding {

inline constexpr size_t kMostSymbols = 16;
inline constexpr unsigned kDeepestSymbol = kMostSymbols - 1;

using SymbolCounts = std::array<uint64_t, kMostSymbols>;
using SymbolDepths = std::array<uint8_t, kMostSymbols>;

SymbolDepths DepthsFor(std::span<const uint64_t> counts) noexcept;

using PivotSides = std::array<std::array<uint8_t, kMostSymbols>, kMostSymbols>;

inline constexpr uint8_t kPivotLeaf = 0x80;

struct PivotNode {
  std::array<uint8_t, 2> child;
};

inline constexpr unsigned kPivotPlanes = 4;
static_assert(kMostSymbols == size_t{1} << kPivotPlanes);

struct PivotLabels {
  static constexpr size_t kMostPlanes =
    2 + (kMostSymbols - 1) * (2 + kPivotPlanes);

  struct Node {
    uint8_t first;
    uint8_t merged;
    std::array<uint8_t, kPivotPlanes> left;
    std::array<uint8_t, kPivotPlanes> right;
  };

  void Number(std::span<const PivotNode> tree) noexcept;

  std::array<uint8_t, kMostSymbols> symbols{};
  std::array<Node, kMostSymbols - 1> nodes;
  std::array<uint8_t, kPivotPlanes> top;
};

class PivotTree {
 public:
  void Build(const SymbolDepths& depths, size_t symbols) noexcept;

  void Open(PartCursor& in, size_t symbols);

  void Write(Buffer& out) const;

  size_t Unpack(const byte_type* in, size_t bit, size_t count,
                uint8_t* out) const noexcept;

  PivotSides Sides() const noexcept;

  size_t Pack(const PivotSides& sides, std::span<const uint8_t> symbols,
              byte_type* out, size_t bit) const noexcept;

 private:
  size_t LevelEnd(size_t node) const noexcept;

  SymbolDepths _depths{};
  std::array<PivotNode, kMostSymbols - 1> _nodes{};
  PivotLabels _labels;
  size_t _size = 0;
  size_t _symbols = 0;
};

}  // namespace irs::encoding
