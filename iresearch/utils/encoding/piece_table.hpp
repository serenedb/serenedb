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
#include <vector>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/code_book.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/piece_pool.hpp"

namespace irs::encoding {

inline constexpr size_t kPieceReach = 32;

class PiecePlace {
 public:
  PiecePlace() = default;
  PiecePlace(uint32_t start, size_t size) noexcept
    : _bits{start | static_cast<uint32_t>(size) << kStartBits} {}

  uint32_t Start() const noexcept { return _bits & (1U << kStartBits) - 1; }

  uint32_t Size() const noexcept { return _bits >> kStartBits; }

  static constexpr bool Holds(uint64_t start) noexcept {
    return start >> kStartBits == 0;
  }

 private:
  static constexpr unsigned kStartBits = 27;
  static_assert(kPieceReach <= size_t{1} << (32 - kStartBits));

  uint32_t _bits;
};

class PieceTable {
 public:
  void Build(const PoolView& pool, std::span<const uint8_t> classes,
             const CodeBook& codes);

  const CodeBook& Codes() const noexcept { return _codes; }

  bool Wide() const noexcept { return _wide; }

  const PiecePlace* Places() const noexcept { return _places.data(); }

  const uint8_t* Sizes() const noexcept { return _sizes.data(); }

  std::span<const uint32_t> Ids() const noexcept { return _ids; }

  std::span<const uint16_t> NonAscii() const noexcept { return _non_ascii; }

  size_t Size() const noexcept { return _ids.size(); }

  void CodesOf(std::span<const uint32_t> ids,
               std::vector<uint16_t>& codes) const;

  size_t MemoryUsage() const noexcept {
    return sizeof(*this) + _sizes.capacity() +
           _places.capacity() * sizeof(PiecePlace) +
           (_ids.capacity() + _fences.capacity()) * sizeof(uint32_t) +
           _non_ascii.capacity() * sizeof(uint16_t);
  }

 private:
  static constexpr size_t kFence = 64;

  ScratchVector<PiecePlace> _places;
  ScratchVector<uint8_t> _sizes;
  ScratchVector<uint32_t> _ids;
  std::vector<uint32_t> _fences;
  std::vector<uint16_t> _non_ascii;
  CodeBook _codes;
  bool _wide = false;
};

class PieceRows {
 public:
  void Build(const PoolView& pool, const PieceTable& table);

  bool Wide() const noexcept { return _stride == kPieceReach; }

  size_t Stride() const noexcept { return _stride; }

  const byte_type* Data() const noexcept { return _rows.data(); }

  size_t MemoryUsage() const noexcept {
    return sizeof(*this) + _rows.capacity();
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
  void Fill(const byte_type* pool, const PieceTable& table) noexcept;

  Buffer _rows;
  size_t _stride = 16;
};

class PieceTables {
 public:
  virtual std::shared_ptr<const PieceTable> FindTable() = 0;
  virtual std::shared_ptr<const PieceRows> FindRows() = 0;
  virtual void Keep(const std::shared_ptr<const PieceTable>& table) = 0;
  virtual void Keep(const std::shared_ptr<const PieceRows>& rows) = 0;

 protected:
  ~PieceTables() = default;
};

}  // namespace irs::encoding
