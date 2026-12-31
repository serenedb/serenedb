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

#include "iresearch/utils/encoding/code_book.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <vector>

#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/packed_block.hpp"

namespace irs::encoding {
namespace {

inline constexpr byte_type kBinned = 0x80;

constexpr unsigned WidthFor(size_t codes) noexcept {
  return static_cast<unsigned>(std::bit_width(codes - 1));
}

}  // namespace

void CodeBook::SetFixed(size_t codes) noexcept {
  SDB_ASSERT(codes != 0);
  _bits = WidthFor(codes);
  _bins = 1;
  _lows[0] = 0;
  _binned = false;
}

double CodeBook::SetBins(std::span<const uint32_t> counts) {
  SDB_ASSERT(!counts.empty());
  std::vector<uint32_t> edges{0};
  for (size_t at = 1; at < counts.size(); at += std::max<size_t>(1, at / 4)) {
    edges.push_back(static_cast<uint32_t>(at));
  }
  edges.push_back(static_cast<uint32_t>(counts.size()));
  const size_t m = edges.size() - 1;
  std::vector<double> before(m + 1);
  for (size_t edge = 0, code = 0; edge != m; ++edge) {
    double here = 0;
    for (; code != edges[edge + 1]; ++code) {
      here += counts[code];
    }
    before[edge + 1] = before[edge] + here;
  }
  const double all = before[m];
  const auto cost = [&](size_t from, size_t to) {
    const double count = before[to] - before[from];
    return count == 0 ? 0
                      : count * (WidthFor(edges[to] - edges[from]) +
                                 std::log2(all / count));
  };
  std::vector<double> costs((m + 1) * (m + 1));
  for (size_t from = 0; from != m; ++from) {
    for (size_t to = from + 1; to <= m; ++to) {
      costs[from * (m + 1) + to] = cost(from, to);
    }
  }
  constexpr double kNever = std::numeric_limits<double>::max();
  std::vector<double> last(m + 1, kNever);
  last[0] = 0;
  std::vector<std::vector<uint16_t>> ways;
  double least = kNever;
  size_t bins = 0;
  for (size_t used = 1; used <= std::min(kMostBins, m); ++used) {
    std::vector<double> next(m + 1, kNever);
    auto& way = ways.emplace_back(m + 1);
    for (size_t to = used; to <= m; ++to) {
      for (size_t from = used - 1; from != to; ++from) {
        const double total = last[from] == kNever
                               ? kNever
                               : last[from] + costs[from * (m + 1) + to];
        if (total < next[to]) {
          next[to] = total;
          way[to] = static_cast<uint16_t>(from);
        }
      }
    }
    last = std::move(next);
    if (last[m] < least) {
      least = last[m];
      bins = used;
    }
  }
  _binned = true;
  _bins = bins;
  SymbolCounts in_bin{};
  size_t to = m;
  for (size_t bin = _bins; bin-- != 0;) {
    const size_t from = ways[bin][to];
    _lows[bin] = static_cast<uint16_t>(edges[from]);
    _widths[bin] = static_cast<uint8_t>(WidthFor(edges[to] - edges[from]));
    in_bin[bin] =
      std::max<uint64_t>(1, static_cast<uint64_t>(before[to] - before[from]));
    to = from;
  }
  _depths = DepthsFor({in_bin.data(), _bins});
  _tree.Build(_depths, _bins);
  _table.Set({_lows.data(), _bins}, {_widths.data(), _bins});
  double bits = 0;
  for (size_t bin = 0; bin != _bins; ++bin) {
    bits += static_cast<double>(in_bin[bin]) * (_widths[bin] + _depths[bin]);
  }
  return bits;
}

uint8_t CodeBook::BinOf(uint16_t code) const noexcept {
  size_t bin = 0;
  while (bin + 1 != _bins && code >= _lows[bin + 1]) {
    ++bin;
  }
  return static_cast<uint8_t>(bin);
}

void CodeBook::Write(Buffer& out) const {
  if (!_binned) {
    out.push_back(static_cast<byte_type>(_bits));
    return;
  }
  out.push_back(static_cast<byte_type>(kBinned | _bins));
  _tree.Write(out);
  for (size_t bin = 0; bin != _bins; ++bin) {
    PutAs(out, _lows[bin]);
    out.push_back(_widths[bin]);
  }
}

const byte_type* CodeBook::Open(const byte_type* in) {
  const byte_type head = *in++;
  _binned = (head & kBinned) != 0;
  if (!_binned) {
    _bits = head;
    _bins = 1;
    _lows[0] = 0;
    return in;
  }
  _bins = head & ~kBinned;
  in = _tree.Open(in, _bins);
  for (size_t bin = 0; bin != _bins; ++bin) {
    _lows[bin] = TakeAs<uint16_t>(in);
    _widths[bin] = *in++;
  }
  _table.Set({_lows.data(), _bins}, {_widths.data(), _bins});
  return in;
}

void CodeBook::Pack(std::span<const uint16_t> codes, Buffer& out) const {
  SDB_ASSERT(codes.size() <= kCodeChunk);
  std::array<uint8_t, kCodeChunk> ids;
  size_t bits = codes.size() * _bits;
  if (_binned) {
    bits = 0;
    for (size_t i = 0; i != codes.size(); ++i) {
      const uint8_t bin = BinOf(codes[i]);
      ids[i] = bin;
      bits += _widths[bin] + _depths[bin];
    }
  }
  const size_t begin = out.size();
  const size_t size = (bits + 7) / 8;
  auto* const to = Grow(out, size + sizeof(uint64_t));
  std::fill_n(to, size + sizeof(uint64_t), byte_type{0});
  if (_binned) {
    BitSink sink{to, _tree.Pack({ids.data(), codes.size()}, to, 0)};
    for (size_t i = 0; i != codes.size(); ++i) {
      const uint8_t bin = ids[i];
      sink.Put(static_cast<uint64_t>(codes[i] - _lows[bin]), _widths[bin]);
    }
  } else {
    BitSink sink{to, 0};
    for (const uint16_t code : codes) {
      sink.Put(code, _bits);
    }
  }
  out.resize(begin + size);
}

void CodeBook::Unpack(const byte_type* in, size_t count,
                      uint16_t* out) const noexcept {
  if (!_binned) {
    duckdb::bitpacking::UnpackValues<uint16_t>(in, 0, out, count, _bits);
    return;
  }
  alignas(64) std::array<uint8_t, kCodeChunk + 64> ids;
  const size_t rests = _tree.Unpack(in, 0, count, ids.data());
  _table.Join(in, rests, count, ids.data(), out);
}

void CodeBook::Pick(const byte_type* in, size_t chunk, size_t chunk_size,
                    size_t from, size_t count, Classes& classes,
                    uint16_t* out) const noexcept {
  if (!_binned) {
    for (size_t i = 0; i != count; ++i) {
      out[i] = static_cast<uint16_t>(
        _bits == 0 ? 0 : BitsAt(in, (from + i) * _bits, _bits));
    }
    return;
  }
  auto& ids = classes.ids;
  if (classes.chunk != chunk) {
    classes.rests = _tree.Unpack(in, 0, chunk_size, ids.data());
    classes.chunk = chunk;
  }
  size_t bit = classes.rests + _table.BitsBefore(ids.data(), from);
  for (size_t i = from; i != from + count; ++i) {
    *out++ = _table.Value(in, bit, ids[i]);
    bit += _widths[ids[i]];
  }
}

}  // namespace irs::encoding
