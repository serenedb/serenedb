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

#include "iresearch/utils/encoding/text_pages.hpp"

#include <algorithm>
#include <bit>
#include <cstring>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"

namespace irs::encoding {
namespace {

unsigned WidthOfMost(std::span<const PagePart> parts) noexcept {
  uint32_t all = 0;
  for (const auto& part : parts) {
    all |= part.bytes;
  }
  return static_cast<unsigned>(std::bit_width(all));
}

template<size_t kStride>
IRS_FORCE_INLINE size_t CopyPiece(const byte_type* rows, size_t code,
                                  char* to) noexcept {
  __builtin_memcpy_inline(to, rows + code * kStride, kStride);
  return PieceTable::SizeOf<kStride>(rows, code);
}

template<size_t kStride>
char* CopyPieces(const byte_type* rows, const uint16_t* codes, size_t count,
                 char* to) noexcept {
#pragma clang loop unroll_count(4)
  for (size_t i = 0; i != count; ++i) {
    to += CopyPiece<kStride>(rows, codes[i], to);
  }
  return to;
}

IRS_FORCE_INLINE inline void CopyText(const char* from, size_t bytes,
                                      char* to) noexcept {
  for (size_t at = 0; at < bytes; at += kPieceReach) {
    __builtin_memcpy_inline(to + at, from + at, kPieceReach);
  }
}

}  // namespace

void WriteTextPage(const TextPage& page, const CodeBook& codes, Buffer& out) {
  const size_t nodes = page.parents.size();
  const size_t texts = page.parts.size() - nodes;
  SDB_ASSERT(texts != 0 && texts <= kPageTexts && !page.runs.empty());
  const PageHead head{
    .nodes = nodes,
    .runs = page.runs.size(),
    .node_bits = WidthOfMost(page.parts.first(nodes)),
    .anchor_bits = static_cast<unsigned>(std::bit_width(page.codes.size())),
  };
  const PageLayout layout{head, texts};
  const size_t begin = out.size();
  const size_t bytes = kPageHeadBytes + layout.codes;
  auto* const to = Grow(out, bytes + sizeof(uint64_t));
  std::fill_n(to, bytes + sizeof(uint64_t), byte_type{0});
  to[0] = static_cast<byte_type>(head.nodes);
  to[1] = static_cast<byte_type>(head.runs - 1);
  to[2] = static_cast<byte_type>(head.node_bits);
  to[3] = static_cast<byte_type>(head.anchor_bits);
  auto* const body = to + kPageHeadBytes;
  if (head.RunsMarked()) {
    for (const auto& run : page.runs.first(head.runs - 1)) {
      body[run.end / 8] |= static_cast<byte_type>(1U << run.end % 8);
    }
  }
  BitSink sink{body, head.RunsMarked() ? kPageTexts : 0};
  if (!head.RunsMarked()) {
    for (const auto& run : page.runs.first(head.runs - 1)) {
      sink.Put(run.end, kRunEndBits);
    }
  }
  for (const auto& run : page.runs) {
    sink.Put(run.node, head.IdBits());
  }
  for (const uint32_t parent : page.parents) {
    sink.Put(parent, head.IdBits());
  }
  for (const auto& part : page.parts.first(nodes)) {
    sink.Put(part.bytes, head.node_bits);
  }
  uint64_t pieces = 0;
  for (size_t part = 0; part != page.parts.size(); ++part) {
    pieces += page.parts[part].pieces;
    if ((part + 1) % kAnchorParts == 0 || part + 1 == page.parts.size()) {
      sink.Put(pieces, head.anchor_bits);
    }
  }
  SDB_ASSERT(pieces == page.codes.size());
  out.resize(begin + bytes);
  const size_t chunks = std::max<size_t>(1, CodeChunksOf(page.codes.size()));
  const size_t end_bytes = ChunkEndBytes(page.codes.size());
  const size_t ends = out.size();
  Grow(out, (chunks - 1) * end_bytes);
  const size_t data = out.size();
  for (size_t chunk = 0; chunk != chunks; ++chunk) {
    const auto rest = page.codes.subspan(chunk * kCodeChunk);
    codes.Pack(rest.first(std::min(kCodeChunk, rest.size())), out);
    if (chunk + 1 != chunks) {
      const auto end = static_cast<uint32_t>(out.size() - data);
      std::memcpy(out.data() + ends + chunk * end_bytes, &end, end_bytes);
    }
  }
}

void PageReader::ReadPieces(const PageCodes& codes, const PieceTable& table,
                            char* out) {
  auto* const some = RoomFor(_codes, kCodeChunk + 64);
  for (size_t chunk = 0; chunk * kCodeChunk < codes.Count(); ++chunk) {
    const size_t count = codes.CodesIn(chunk);
    table.Codes().Unpack(codes[chunk], count, some);
    out = table.Wide() ? CopyPieces<kPieceReach>(table.Rows(), some, count, out)
                       : CopyPieces<16>(table.Rows(), some, count, out);
  }
}

void PageReader::Read(const byte_type* page, std::span<const uint32_t> sizes,
                      const PieceTable& table, char* out, uint32_t* text_ends) {
  const size_t texts = sizes.size();
  const PageCodes codes{page, texts};
  _parts.Open(page, sizes);
  const size_t nodes = _parts.nodes;
  const auto& ends = _parts.ends;
  if (nodes == 0) {
    ReadPieces(codes, table, out);
    std::copy_n(ends.data(), texts + 1, text_ends);
    return;
  }
  text_ends[0] = 0;
  auto* const flat = RoomFor(_flat, ends[nodes + texts] + kPieceReach);
  ReadPieces(codes, table, flat);
  const auto& sizes_of = _parts.node_sizes;
  size_t room = 0;
  for (size_t node = 0; node != nodes; ++node) {
    room += sizes_of[node + 1] + kPieceReach;
  }
  auto* node_at = RoomFor(_beginnings, room);
  std::array<const char*, kPageTexts + 1> node_texts;
  node_texts[0] = node_at;
  for (size_t node = 0; node != nodes; ++node) {
    const size_t parent = _parts.ParentOf(node);
    const size_t shared = sizes_of[parent];
    CopyText(node_texts[parent], shared, node_at);
    CopyText(flat + ends[node], sizes_of[node + 1] - shared, node_at + shared);
    node_texts[node + 1] = node_at;
    node_at += sizes_of[node + 1] + kPieceReach;
  }
  const char* const begin = out;
  const auto* const end = ends.data() + nodes;
  size_t text = 0;
  for (size_t run = 0; run != _parts.runs; ++run) {
    const size_t node = _parts.NodeOfRun(run);
    const size_t shared = sizes_of[node];
    for (; text != _parts.run_ends[run]; ++text) {
      CopyText(node_texts[node], shared, out);
      out += shared;
      const uint32_t size = end[text + 1] - end[text];
      CopyText(flat + end[text], size, out);
      out += size;
      text_ends[text + 1] = static_cast<uint32_t>(out - begin);
    }
  }
}

std::string_view PageReader::ReadOne(const byte_type* page,
                                     std::span<const uint32_t> sizes, size_t at,
                                     const PieceTable& table) {
  const PageCodes codes{page, sizes.size()};
  _parts.Open(page, sizes);
  const auto& ends = _parts.ends;
  std::array<size_t, kPageTexts + 1> chain;
  size_t depth = 0;
  chain[depth++] = _parts.nodes + at;
  for (size_t node = _parts.NodeOfRun(_parts.RunOf(at)); node != 0;
       node = _parts.ParentOf(node - 1)) {
    chain[depth++] = node - 1;
  }
  const size_t bytes = sizes[at];
  auto* const begin = RoomFor(_flat, bytes + 2 * kPieceReach);
  auto* to = begin;
  std::array<uint16_t, kCodeChunk + 64> some;
  size_t held = ~size_t{0};
  const auto copy = [&]<size_t kStride> {
    const auto* const rows = table.Rows();
    while (depth != 0) {
      const size_t part = chain[--depth];
      const uint32_t from = ends[part];
      const uint32_t end = ends[part + 1];
      const size_t anchor = part / kAnchorParts * kAnchorParts;
      size_t piece = codes.CodesBefore(anchor);
      uint32_t byte = ends[anchor];
      while (byte != end) {
        const size_t chunk = piece / kCodeChunk;
        if (chunk != held) {
          table.Codes().Unpack(codes[chunk], codes.CodesIn(chunk), some.data());
          held = chunk;
        }
        size_t i = piece % kCodeChunk;
        for (; byte < from && i != kCodeChunk; ++i) {
          byte +=
            static_cast<uint32_t>(PieceTable::SizeOf<kStride>(rows, some[i]));
        }
        for (; byte != end && i != kCodeChunk; ++i) {
          const auto size = CopyPiece<kStride>(rows, some[i], to);
          to += size;
          byte += static_cast<uint32_t>(size);
        }
        piece = chunk * kCodeChunk + i;
      }
    }
  };
  if (table.Wide()) {
    copy.template operator()<kPieceReach>();
  } else {
    copy.template operator()<16>();
  }
  return {begin, bytes};
}

}  // namespace irs::encoding
