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
#include <memory>
#include <span>
#include <vector>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/code_book.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/piece_pool.hpp"

namespace irs::encoding {

inline constexpr size_t kPieceReach = 32;

class PieceSizes {
 public:
  void Build(const byte_type* rows, size_t stride, size_t size);

  IRS_FORCE_INLINE uint32_t Of(uint16_t code) const noexcept {
    using Fences = simd::Vec<uint16_t, kFences>;
    using Ends = simd::Vec<uint16_t, kOfFence>;
    const size_t fence = simd::CountTrue(simd::Load<Fences>(&_fences) < code);
    const size_t first = fence * kOfFence;
    return _sizes[first + simd::CountTrue(
                            simd::Load<Ends>(_lasts.data() + first) < code)];
  }

 private:
  static constexpr size_t kFences = 32;
  static constexpr size_t kOfFence = 16;

  alignas(64) std::array<uint16_t, kFences> _fences;
  alignas(64) std::array<uint16_t, kFences * kOfFence> _lasts;
  std::array<uint8_t, kFences * kOfFence + 1> _sizes{};
};

class PieceTable {
 public:
  void Build(const PoolView& pool, std::span<const uint8_t> classes,
             const CodeBook& codes);

  const CodeBook& Codes() const noexcept { return _codes; }

  bool Wide() const noexcept { return _stride == kPieceReach; }

  const byte_type* Rows() const noexcept { return _rows.data(); }

  const PieceSizes& Sizes() const noexcept { return _sizes; }

  std::span<const uint32_t> Ids() const noexcept { return _ids; }

  std::span<const uint16_t> NonAscii() const noexcept { return _non_ascii; }

  size_t Size() const noexcept { return _size; }

  void CodesOf(std::span<const uint32_t> ids,
               std::vector<uint16_t>& codes) const;

  size_t MemoryUsage() const noexcept {
    return _rows.capacity() +
           (_ids.capacity() + _fences.capacity()) * sizeof(uint32_t) +
           _non_ascii.capacity() * sizeof(uint16_t);
  }

  template<size_t kStride>
  IRS_FORCE_INLINE static size_t SizeOf(const byte_type* rows,
                                        size_t code) noexcept {
    return rows[code * kStride + kStride - 1];
  }

  template<size_t kStride>
  IRS_FORCE_INLINE static size_t Copy(const byte_type* rows, size_t code,
                                      char* to) noexcept {
    __builtin_memcpy_inline(to, rows + code * kStride, kStride);
    return SizeOf<kStride>(rows, code);
  }

 private:
  template<size_t kStride>
  void Fill(const PoolView& pool, std::span<const uint8_t> classes);

  static constexpr size_t kFence = 64;

  Buffer _rows;
  PieceSizes _sizes;
  std::vector<uint32_t> _ids;
  std::vector<uint32_t> _fences;
  std::vector<uint16_t> _non_ascii;
  CodeBook _codes;
  size_t _size = 0;
  size_t _stride = 16;
};

class PieceTables {
 public:
  virtual std::shared_ptr<const PieceTable> Find() = 0;
  virtual void Keep(const std::shared_ptr<const PieceTable>& table) = 0;

 protected:
  ~PieceTables() = default;
};

}  // namespace irs::encoding
