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

#include "iresearch/utils/compression/bitpacking.hpp"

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

void PackedLine::Open(PartCursor& in, size_t count) {
  _bits = in.ReadByte();
  CheckPart(_bits <= 64);
  const size_t lengths = in.ReadByte();
  _base = UnfoldSign(in.ReadShort(lengths % 16));
  _step = in.ReadShort(lengths / 16);
  _rest = in.Take(bitpack::PackedBytes(count, _bits));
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

template<typename T>
void UnpackFrom(const byte_type* in, size_t bit, unsigned bits, size_t count,
                T* IRS_RESTRICT out) noexcept {
  constexpr size_t kFew = 16;
  if (bits == 0) {
    std::fill_n(out, count, T{0});
  } else if (count < kFew || bits > 8 * sizeof(T)) {
    for (size_t i = 0; i != count; ++i) {
      out[i] = static_cast<T>(BitsAt(in, bit + i * bits, bits));
    }
  } else {
    duckdb::bitpacking::UnpackValues<T>(in + bit / 8, bit % 8, out, count,
                                        bits);
  }
}

template<typename T>
void PackedLine::Copy(size_t first, size_t count,
                      T* IRS_RESTRICT out) const noexcept {
  UnpackFrom(_rest, first * _bits, _bits, count, out);
  const auto step = static_cast<T>(_step);
  auto line = static_cast<T>(_base + first * _step);
  if (line == 0 && step == 0) {
    return;
  }
  for (size_t i = 0; i != count; ++i) {
    out[i] = static_cast<T>(out[i] + line);
    line = static_cast<T>(line + step);
  }
}

template void UnpackFrom(const byte_type*, size_t, unsigned, size_t,
                         uint8_t*) noexcept;
template void UnpackFrom(const byte_type*, size_t, unsigned, size_t,
                         uint16_t*) noexcept;
template void UnpackFrom(const byte_type*, size_t, unsigned, size_t,
                         uint32_t*) noexcept;
template void UnpackFrom(const byte_type*, size_t, unsigned, size_t,
                         uint64_t*) noexcept;

template void PackedLine::Copy(size_t, size_t, uint8_t*) const noexcept;
template void PackedLine::Copy(size_t, size_t, uint16_t*) const noexcept;
template void PackedLine::Copy(size_t, size_t, uint32_t*) const noexcept;
template void PackedLine::Copy(size_t, size_t, uint64_t*) const noexcept;

}  // namespace irs::encoding
