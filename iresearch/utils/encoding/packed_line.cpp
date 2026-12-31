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

#include "iresearch/utils/encoding/packed_line.hpp"

#include <algorithm>
#include <bit>
#include <limits>

namespace irs::encoding {
namespace {

inline constexpr size_t kChunk = 512;

struct Line {
  uint64_t base = 0;
  uint64_t step = 0;
  unsigned bits = 0;
};

size_t BytesOf(uint64_t value) noexcept {
  return (static_cast<size_t>(std::bit_width(value)) + 7) / 8;
}

constexpr uint64_t FoldSign(uint64_t value) noexcept {
  return value << 1 ^ static_cast<uint64_t>(static_cast<int64_t>(value) >> 63);
}

constexpr uint64_t UnfoldSign(uint64_t value) noexcept {
  return value >> 1 ^ -(value & 1);
}

size_t LineBytes(const Line& line, size_t count) noexcept {
  return 2 + BytesOf(FoldSign(line.base)) + BytesOf(line.step) +
         bitpack::PackedBytes(count, line.bits);
}

Line LineWithStep(std::span<const uint64_t> values, uint64_t step) noexcept {
  auto least = std::numeric_limits<int64_t>::max();
  auto most = std::numeric_limits<int64_t>::min();
  uint64_t line = values[0];
  for (const uint64_t value : values) {
    const auto rest = static_cast<int64_t>(value - line);
    least = std::min(least, rest);
    most = std::max(most, rest);
    line += step;
  }
  return {values[0] + static_cast<uint64_t>(least), step,
          static_cast<unsigned>(std::bit_width(static_cast<uint64_t>(most) -
                                               static_cast<uint64_t>(least)))};
}

Line BestLine(std::span<const uint64_t> values) noexcept {
  if (values.empty()) {
    return {};
  }
  const auto flat = LineWithStep(values, 0);
  if (values.size() == 1 || flat.bits == 0) {
    return flat;
  }
  const auto rise = static_cast<int64_t>(values.back() - values.front());
  const auto step = rise / static_cast<int64_t>(values.size() - 1);
  if (step <= 0) {
    return flat;
  }
  const auto sloped = LineWithStep(values, static_cast<uint64_t>(step));
  return LineBytes(sloped, values.size()) < LineBytes(flat, values.size())
           ? sloped
           : flat;
}

byte_type* PutLine(const Line& line, byte_type* to) noexcept {
  const uint64_t folded = FoldSign(line.base);
  const size_t base_bytes = BytesOf(folded);
  const size_t step_bytes = BytesOf(line.step);
  *to++ = static_cast<byte_type>(line.bits);
  *to++ = static_cast<byte_type>(base_bytes | step_bytes << 4);
  std::memcpy(to, &folded, base_bytes);
  to += base_bytes;
  std::memcpy(to, &line.step, step_bytes);
  return to + step_bytes;
}

}  // namespace

const byte_type* PackedLine::Open(const byte_type* in, size_t count) noexcept {
  const auto bits = TakeAs<uint8_t>(in);
  const auto lengths = TakeAs<uint8_t>(in);
  const auto take = [&](size_t bytes) {
    uint64_t value = 0;
    std::memcpy(&value, in, bytes);
    in += bytes;
    return value;
  };
  _bits = bits;
  _base = UnfoldSign(take(lengths % 16));
  _step = take(lengths / 16);
  _rest = in;
  return in + bitpack::PackedBytes(count, bits);
}

size_t PackedLineBytes(std::span<const uint64_t> values) noexcept {
  return LineBytes(BestLine(values), values.size());
}

void WriteExactLine(uint64_t first, uint64_t step, Buffer& out) {
  const Line line{first, step, 0};
  PutLine(line, Grow(out, LineBytes(line, 0)));
}

void WritePackedLine(std::span<const uint64_t> values, Buffer& out) {
  const auto line = BestLine(values);
  auto* to = PutLine(line, Grow(out, LineBytes(line, values.size())));
  uint64_t rests[kChunk];
  uint64_t base = line.base;
  for (size_t first = 0; first < values.size(); first += kChunk) {
    const size_t n = std::min(kChunk, values.size() - first);
    for (size_t i = 0; i != n; ++i) {
      rests[i] = values[first + i] - base;
      base += line.step;
    }
    bitpack::PackBlock<uint64_t>(rests, n, line.bits, 0, to);
    to += bitpack::PackedBytes(n, line.bits);
  }
}

}  // namespace irs::encoding
