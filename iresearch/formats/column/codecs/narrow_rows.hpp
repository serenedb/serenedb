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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/vector/size.hpp"

namespace irs::codecs {

template<typename U>
class NarrowRows {
 public:
  static constexpr size_t kTogether = STANDARD_VECTOR_SIZE;

  size_t Size() const noexcept { return _size + _open.size(); }

  size_t Bytes() const noexcept {
    return _bytes.size() + _open.size() * sizeof(U) +
           _blocks.size() * sizeof(Block);
  }

  void Clear() noexcept {
    _bytes.clear();
    _blocks.clear();
    _open.clear();
    _size = 0;
  }

  void Add(const U* values, size_t count) {
    if (_open.empty()) {
      for (; count >= kTogether; count -= kTogether, values += kTogether) {
        Put(values, kTogether);
      }
    }
    while (count != 0) {
      const size_t take = std::min(count, kTogether - _open.size());
      _open.insert(_open.end(), values, values + take);
      values += take;
      count -= take;
      if (_open.size() == kTogether) {
        Put(_open.data(), kTogether);
        _open.clear();
      }
    }
  }

  void Read(U* to) const {
    for (const auto& block : _blocks) {
      const auto* const from = _bytes.data() + block.offset;
      const auto widen = [&]<typename N> {
        for (size_t i = 0; i != block.rows; ++i) {
          to[i] = static_cast<U>(block.base +
                                 encoding::ReadAs<N>(from + i * sizeof(N)));
        }
      };
      switch (block.width) {
        case 0:
          std::fill_n(to, block.rows, block.base);
          break;
        case 1:
          widen.template operator()<uint8_t>();
          break;
        case 2:
          widen.template operator()<uint16_t>();
          break;
        case 4:
          widen.template operator()<uint32_t>();
          break;
        default:
          widen.template operator()<uint64_t>();
          break;
      }
      to += block.rows;
    }
    absl::c_copy(_open, to);
  }

 private:
  struct Block {
    size_t offset;
    U base;
    uint16_t rows;
    uint8_t width;
  };

  void Put(const U* values, size_t count) {
    U least = values[0];
    U most = values[0];
    for (size_t i = 1; i != count; ++i) {
      least = std::min(least, values[i]);
      most = std::max(most, values[i]);
    }
    const auto range = static_cast<U>(most - least);
    const auto width =
      range == 0
        ? 0U
        : std::bit_ceil((static_cast<unsigned>(std::bit_width(range)) + 7) / 8);
    _blocks.push_back({_bytes.size(), least, static_cast<uint16_t>(count),
                       static_cast<uint8_t>(width)});
    const auto put = [&]<typename N> {
      if constexpr (sizeof(N) <= sizeof(U)) {
        auto* const to = encoding::Grow(_bytes, count * sizeof(N));
        for (size_t i = 0; i != count; ++i) {
          encoding::WriteAs(to + i * sizeof(N),
                            static_cast<N>(values[i] - least));
        }
      }
    };
    switch (width) {
      case 0:
        break;
      case 1:
        put.template operator()<uint8_t>();
        break;
      case 2:
        put.template operator()<uint16_t>();
        break;
      case 4:
        put.template operator()<uint32_t>();
        break;
      default:
        put.template operator()<uint64_t>();
        break;
    }
    _size += count;
  }

  encoding::Buffer _bytes;
  std::vector<Block> _blocks;
  std::vector<U> _open;
  size_t _size = 0;
};

}  // namespace irs::codecs
