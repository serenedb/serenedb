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
#include <bit>
#include <cstring>
#include <iresearch/storage/arena_allocator.hpp>
#include <span>

#include "iresearch/utils/noncopyable.hpp"
#include "iresearch/utils/packed_block.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {

class PackedU32Column : util::Noncopyable {
  struct PackedBlock {
    const byte_type* data;
    uint32_t bits;
    uint32_t base;
  };

 public:
  static constexpr size_t kLeastCapacity = 256;

  explicit PackedU32Column(duckdb::ArenaAllocator& arena) noexcept
    : _arena{&arena} {}

  IRS_FORCE_INLINE void Push(uint32_t value) {
    if (_tail == _tail_end) [[unlikely]] {
      Grow();
    }
    *_tail++ = value;
  }

  void PushN(const uint32_t* values, size_t count) {
    PushNImpl(count, [&](uint32_t* dst, size_t n) {
      std::memcpy(dst, values, n * sizeof(uint32_t));
      values += n;
    });
  }

  uint32_t PushNDelta(const uint32_t* values, size_t count, uint32_t base,
                      uint32_t prev) {
    PushNImpl(count, [&](uint32_t* dst, size_t n) {
      for (size_t i = 0; i < n; ++i) {
        const uint32_t abs = base + values[i];
        dst[i] = abs - prev;
        prev = abs;
      }
      values += n;
    });
    return prev;
  }

  void PushNSub(const uint32_t* minuends, const uint32_t* subtrahends,
                size_t count) {
    PushNImpl(count, [&](uint32_t* dst, size_t n) {
      for (size_t i = 0; i < n; ++i) {
        dst[i] = minuends[i] - subtrahends[i];
      }
      minuends += n;
      subtrahends += n;
    });
  }

  IRS_FORCE_INLINE void IncBack(uint32_t delta) noexcept {
    SDB_ASSERT(_tail != _staging);
    _tail[-1] += delta;
  }

  IRS_FORCE_INLINE uint32_t Back() const noexcept {
    SDB_ASSERT(_tail != _staging);
    return _tail[-1];
  }

  uint64_t Size() const noexcept {
    return _packed.size() * bitpack::kBlockValues +
           static_cast<uint64_t>(_tail - _staging);
  }

  size_t Memory() const noexcept {
    return _packed.capacity() * sizeof(PackedBlock);
  }

  class Cursor {
   public:
    explicit Cursor(const PackedU32Column& col) noexcept : _col{&col} {}

    std::span<const uint32_t> Next() noexcept {
      if (_block < _col->_packed.size()) {
        const auto& blk = _col->_packed[_block++];
        bitpack::UnpackBlock(blk.data, bitpack::kBlockValues, blk.bits,
                             blk.base, _buf.data());
        return {_buf.data(), bitpack::kBlockValues};
      }
      if (!_tail_read && _col->_tail != _col->_staging) {
        _tail_read = true;
        return {_col->_staging,
                static_cast<size_t>(_col->_tail - _col->_staging)};
      }
      return {};
    }

   private:
    const PackedU32Column* _col;
    alignas(32) std::array<uint32_t, bitpack::kBlockValues> _buf;
    size_t _block = 0;
    bool _tail_read = false;
  };

 private:
  template<typename Fill>
  void PushNImpl(size_t count, Fill&& fill) {
    while (count) {
      if (_tail == _tail_end) [[unlikely]] {
        Grow();
      }
      const auto batch =
        std::min(count, static_cast<size_t>(_tail_end - _tail));
      fill(_tail, batch);
      _tail += batch;
      count -= batch;
    }
  }

  IRS_NO_INLINE void Grow() {
    const auto staged = static_cast<size_t>(_tail - _staging);
    if (staged == bitpack::kBlockValues) {
      Seal();
      return;
    }
    const auto capacity =
      _staging ? std::min(staged * 4, bitpack::kBlockValues) : kLeastCapacity;
    auto* buf = reinterpret_cast<uint32_t*>(
      _arena->AllocateAligned(capacity * sizeof(uint32_t)));
    if (staged) {
      std::memcpy(buf, _staging, staged * sizeof(uint32_t));
    }
    _staging = buf;
    _tail = buf + staged;
    _tail_end = buf + capacity;
  }

  void Seal() {
    uint32_t mn = _staging[0];
    uint32_t mx = _staging[0];
    for (size_t i = 1; i < bitpack::kBlockValues; ++i) {
      mn = std::min(mn, _staging[i]);
      mx = std::max(mx, _staging[i]);
    }
    const uint32_t bits = std::bit_width(mx - mn);
    auto* packed = _arena->AllocateAligned(
      bitpack::PackedBytes(bitpack::kBlockValues, bits));
    bitpack::PackBlock(_staging, bitpack::kBlockValues, bits, mn, packed);
    _packed.push_back({packed, bits, mn});
    _tail = _staging;
  }

  duckdb::ArenaAllocator* _arena;
  std::vector<PackedBlock> _packed;
  uint32_t* _staging = nullptr;
  uint32_t* _tail = nullptr;
  uint32_t* _tail_end = nullptr;
};

}  // namespace irs
