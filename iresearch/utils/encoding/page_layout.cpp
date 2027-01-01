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

#include "iresearch/utils/encoding/page_layout.hpp"

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compression/bitpacking.hpp"

namespace irs::encoding {
namespace {

template<typename T>
IRS_FORCE_INLINE void UnpackBits(const byte_type* in, size_t bit, unsigned bits,
                                 size_t count, T* out) noexcept {
  duckdb::bitpacking::UnpackValues<T>(
    in + bit / 8, static_cast<uint32_t>(bit % 8), out, count, bits);
}

}  // namespace

uint64_t PageCodes::NodeSizes() const noexcept {
  std::array<uint32_t, kPageTexts + 64> own;
  UnpackBits<uint32_t>(_in, _layout.node_bytes, _head.node_bits, _head.nodes,
                       own.data());
  uint64_t sizes = 0;
  for (size_t node = 0; node != _head.nodes; ++node) {
    sizes |= own[node] < 64 ? uint64_t{1} << own[node] : 0;
  }
  return sizes;
}

void PageParts::Open(const byte_type* page,
                     std::span<const uint32_t> sizes) noexcept {
  OpenNodes(page, sizes.size());
  auto* const text_ends = ends.data() + nodes + 1;
  uint32_t end = ends[nodes];
  for (size_t text = 0; text != sizes.size(); ++text) {
    end += sizes[text] - node_sizes[node_of[text]];
    text_ends[text] = end;
  }
}

void PageParts::OpenNodes(const byte_type* page, size_t texts) noexcept {
  const auto head = PageHead::Of(page);
  const auto* const in = page + kPageHeadBytes;
  const PageLayout layout{head, texts};
  nodes = head.nodes;
  runs = head.runs;
  count = nodes + texts;
  std::array<uint8_t, kPageTexts + 64> run_ends;
  if (head.RunsMarked()) {
    size_t run = 0;
    for (size_t word = 0; word != kPageTexts / 64; ++word) {
      ForEachSetBit(ReadAs<uint64_t>(in + 8 * word), [&](uint32_t bit) {
        run_ends[run++] = static_cast<uint8_t>(64 * word + bit);
      });
    }
  } else {
    UnpackBits<uint8_t>(in, 0, kRunEndBits, runs - 1, run_ends.data());
  }
  run_ends[runs - 1] = static_cast<uint8_t>(texts);
  UnpackBits<uint8_t>(in, layout.run_nodes, head.IdBits(), runs + nodes,
                      ids.data());
  std::array<uint32_t, kPageTexts + 64> own;
  UnpackBits<uint32_t>(in, layout.node_bytes, head.node_bits, nodes,
                       own.data());
  uint32_t end = 0;
  ends[0] = 0;
  node_sizes[0] = 0;
  for (size_t node = 0; node != nodes; ++node) {
    node_sizes[node + 1] = node_sizes[ParentOf(node)] + own[node];
    end += own[node];
    ends[node + 1] = end;
  }
  using Lanes = simd::U8x32;
  for (size_t run = 0, at = 0; run != runs; ++run) {
    const Lanes node = Lanes{} + ids[run];
    const size_t stop = run_ends[run];
    simd::Store(node_of.data() + at, node);
    for (at += sizeof(Lanes); at < stop; at += sizeof(Lanes)) [[unlikely]] {
      simd::Store(node_of.data() + at, node);
    }
    at = stop;
  }
}

}  // namespace irs::encoding
