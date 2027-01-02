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

#include <bit>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"

namespace irs::encoding {
namespace {

void UnpackSizes(const byte_type* in, size_t bit, unsigned bits, size_t count,
                 uint32_t* out) noexcept {
  if (bits <= FewReader::kMostBits) {
    UnpackFew(in, bit, bits, count, out);
  } else {
    UnpackFrom(in, bit, bits, count, out);
  }
}

}  // namespace
uint64_t PageCodes::NodeSizes() const noexcept {
  std::array<uint32_t, kPageTexts + 64> own;
  UnpackSizes(_in, _layout.node_bytes, _head.node_bits, _head.nodes,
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
  size_t run = 0;
  size_t at = 0;
  const auto fill = [&](size_t stop) IRS_FORCE_INLINE {
    using Lanes = simd::U8x32;
    const Lanes node = Lanes{} + ids[run++];
    simd::Store(node_of.data() + at, node);
    for (at += sizeof(Lanes); at < stop; at += sizeof(Lanes)) [[unlikely]] {
      simd::Store(node_of.data() + at, node);
    }
    at = stop;
  };
  const RunEnds run_ends{page};
  for (size_t word = 0; word != kPageTexts / 64; ++word) {
    ForEachSetBit(run_ends.Word(word),
                  [&](uint32_t bit) { fill(64 * word + bit); });
  }
  fill(sizes.size());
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
  UnpackFew(in, layout.run_nodes, head.IdBits(), runs + nodes, ids.data());
  std::array<uint32_t, kPageTexts + 64> own;
  UnpackSizes(in, layout.node_bytes, head.node_bits, nodes, own.data());
  uint32_t end = 0;
  ends[0] = 0;
  node_sizes[0] = 0;
  for (size_t node = 0; node != nodes; ++node) {
    node_sizes[node + 1] = node_sizes[ParentOf(node)] + own[node];
    end += own[node];
    ends[node + 1] = end;
  }
}

RunEnds::RunEnds(const byte_type* page) noexcept {
  const auto head = PageHead::Of(page);
  const auto* const in = page + kPageHeadBytes;
  if (head.RunsMarked()) {
    _words = {ReadAs<uint64_t>(in), ReadAs<uint64_t>(in + sizeof(uint64_t))};
    return;
  }
  const auto* at = in;
  uint64_t low = 0;
  uint64_t high = 0;
  for (size_t run = 1; run < head.runs; ++run) {
    const size_t bit = (run - 1) * kRunEndBits;
    const auto end =
      static_cast<unsigned>(ReadAs<uint16_t>(at + bit / 8) >> bit % 8 & 0x7F);
    const uint64_t one = uint64_t{1} << end % 64;
    low |= end < 64 ? one : 0;
    high |= end < 64 ? 0 : one;
  }
  _words = {low, high};
}

}  // namespace irs::encoding
