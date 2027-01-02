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
#include <vector>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs::encoding {

inline constexpr byte_type kTextEnd = 0xFF;
inline constexpr size_t kTextSlack = 64;
inline constexpr uint32_t kLongestPiece = 31;
inline constexpr uint32_t kCodeSpace = 0x8000;
inline constexpr uint32_t kUnseenBytes = kCodeSpace - 256;

using Piece = simd::U8x32;

inline constexpr auto kPieceBytes = [] {
  std::array<uint8_t, 64> bytes{};
  for (size_t i = 0; i != 32; ++i) {
    bytes[i] = 0xFF;
  }
  return bytes;
}();

IRS_FORCE_INLINE inline Piece FirstBytes(const Piece& piece,
                                         size_t size) noexcept {
  return piece & simd::Load<Piece>(kPieceBytes.data() + 32 - size);
}

IRS_FORCE_INLINE inline Piece JoinPieces(const Piece& left, size_t left_size,
                                         const Piece& right) noexcept {
  std::array<byte_type, 64> both{};
  simd::Store(both.data(), left);
  simd::Store(both.data() + left_size, right);
  return simd::Load<Piece>(both.data());
}

inline Piece PieceOf(byte_type byte) noexcept {
  Piece piece{};
  piece[0] = byte;
  return piece;
}

struct PieceList {
  size_t Size() const noexcept { return sizes.size(); }

  void Clear() noexcept {
    bytes.clear();
    sizes.clear();
  }

  uint32_t Add(const Piece& piece, uint32_t size) {
    bytes.push_back(FirstBytes(piece, size));
    sizes.push_back(static_cast<uint8_t>(size));
    return static_cast<uint32_t>(sizes.size() - 1);
  }

  std::vector<Piece> bytes;
  std::vector<uint8_t> sizes;
};

struct Match {
  static constexpr uint32_t Of(uint32_t code, uint32_t size) noexcept {
    return code | size << 24;
  }

  IRS_FORCE_INLINE static uint32_t Size(uint32_t match) noexcept {
    return match >> 24;
  }

  IRS_FORCE_INLINE static uint16_t Code(uint32_t match) noexcept {
    return static_cast<uint16_t>(match);
  }
};

}  // namespace irs::encoding
