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
#include <array>
#include <bit>
#include <cstring>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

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

struct Skipped {
  size_t pieces = 0;
  uint32_t bytes = 0;
};

template<bool kBack>
Skipped SkipPieces(const uint8_t* sizes, std::span<const uint16_t> codes,
                   uint32_t bytes) noexcept {
  constexpr size_t kStep = 8;
  const auto* const end = codes.data() + codes.size();
  Skipped done;
  for (; done.pieces + kStep <= codes.size(); done.pieces += kStep) {
    const auto* const next =
      kBack ? end - done.pieces - kStep : codes.data() + done.pieces;
    uint32_t step = 0;
#pragma clang loop vectorize(disable) unroll(full)
    for (size_t i = 0; i != kStep; ++i) {
      step += sizes[next[i]];
    }
    if (done.bytes + step > bytes) {
      break;
    }
    done.bytes += step;
  }
  for (; done.bytes < bytes && done.pieces != codes.size(); ++done.pieces) {
    done.bytes += sizes[kBack ? end[-1 - static_cast<ptrdiff_t>(done.pieces)]
                              : codes[done.pieces]];
  }
  return done;
}

class CodeWalk {
 public:
  CodeWalk(const PageCodes& codes, const PieceTable& table) noexcept
    : _stored{codes}, _table{table} {}

  size_t Forward(size_t piece, uint32_t bytes) {
    while (bytes != 0) {
      const auto done = SkipPieces<false>(_table.Sizes(), From(piece), bytes);
      piece += done.pieces;
      bytes -= std::min(bytes, done.bytes);
    }
    return piece;
  }

  size_t Back(size_t piece, uint32_t bytes) {
    while (bytes != 0) {
      const auto done = SkipPieces<true>(_table.Sizes(), UpTo(piece), bytes);
      piece -= done.pieces;
      bytes -= std::min(bytes, done.bytes);
    }
    return piece;
  }

  template<size_t kStride>
  char* Copy(size_t piece, uint32_t bytes, char* to) {
    const auto* const rows = _table.Rows();
    const auto* const end = to + bytes;
    while (to < end) {
      const auto left = From(piece);
      for (size_t i = 0; to < end && i != left.size(); ++i, ++piece) {
        to += CopyPiece<kStride>(rows, left[i], to);
      }
    }
    return to;
  }

 private:
  std::span<const uint16_t> From(size_t piece) {
    CheckPart(piece < _stored.Count());
    return Chunk(piece / kCodeChunk).subspan(piece % kCodeChunk);
  }

  std::span<const uint16_t> UpTo(size_t piece) {
    CheckPart(piece != 0);
    const size_t last = piece - 1;
    return Chunk(last / kCodeChunk).first(last % kCodeChunk + 1);
  }

  std::span<const uint16_t> Chunk(size_t chunk) {
    const size_t count = _stored.CodesIn(chunk);
    if (chunk != _held) {
      _table.Codes().Unpack(_stored[chunk], count, _codes.data());
      _held = chunk;
    }
    return std::span{_codes}.first(count);
  }

  const PageCodes& _stored;
  const PieceTable& _table;
  size_t _held = ~size_t{0};
  std::array<uint16_t, kCodeChunk + 64> _codes;
};

inline constexpr size_t kTextStep = kReadRoom;

IRS_FORCE_INLINE inline void CopyText(const char* from, size_t bytes,
                                      char* to) noexcept {
  __builtin_memcpy_inline(to, from, kTextStep);
  for (size_t at = kTextStep; at < bytes; at += kTextStep) [[unlikely]] {
    __builtin_memcpy_inline(to + at, from + at, kTextStep);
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
  PageParts parts;
  parts.Open(page, sizes);
  const size_t nodes = parts.nodes;
  const auto& ends = parts.ends;
  if (nodes == 0) {
    ReadPieces(codes, table, out);
    std::copy_n(ends.data(), texts + 1, text_ends);
    return;
  }
  text_ends[0] = 0;
  auto* const flat = RoomFor(_flat, ends[nodes + texts] + kTextStep);
  ReadPieces(codes, table, flat);
  const auto& sizes_of = parts.node_sizes;
  size_t room = 0;
  for (size_t node = 0; node != nodes; ++node) {
    room += sizes_of[node + 1] + kTextStep;
  }
  auto* node_at = RoomFor(_beginnings, room);
  std::array<const char*, kPageTexts + 1> node_texts;
  node_texts[0] = node_at;
  for (size_t node = 0; node != nodes; ++node) {
    const size_t parent = parts.ParentOf(node);
    const size_t shared = sizes_of[parent];
    CopyText(node_texts[parent], shared, node_at);
    CopyText(flat + ends[node], sizes_of[node + 1] - shared, node_at + shared);
    node_texts[node + 1] = node_at;
    node_at += sizes_of[node + 1] + kTextStep;
  }
  const char* const begin = out;
  const auto* const end = ends.data() + nodes;
  for (size_t text = 0; text != texts; ++text) {
    const size_t node = parts.node_of[text];
    const size_t shared = sizes_of[node];
    CopyText(node_texts[node], shared, out);
    out += shared;
    const uint32_t size = end[text + 1] - end[text];
    CopyText(flat + end[text], size, out);
    out += size;
    text_ends[text + 1] = static_cast<uint32_t>(out - begin);
  }
}

std::string_view PageReader::ReadOne(const byte_type* page, size_t texts,
                                     size_t at, const TextWindow& window,
                                     const uint32_t* sizes,
                                     const PieceTable& table) {
  const PageCodes codes{page, texts};
  PageParts parts;
  parts.OpenNodes(page, texts);
  const size_t nodes = parts.nodes;
  const size_t text = nodes + at;
  const size_t group = text / kAnchorParts * kAnchorParts;
  const size_t of_group = std::min(kAnchorParts, parts.count - group);
  std::array<uint32_t, kAnchorParts + 1> ends;
  uint32_t end = 0;
  ends[0] = 0;
  size_t done = 0;
  for (; group + done < nodes; ++done) {
    end += parts.ends[group + done + 1] - parts.ends[group + done];
    ends[done + 1] = end;
  }
  for (size_t i = 0; i != window.count; ++i, ++done) {
    end += sizes[i] - parts.node_sizes[parts.node_of[window.first + i]];
    ends[done + 1] = end;
  }
  SDB_ASSERT(done == of_group);
  std::array<size_t, kPageTexts + 1> chain;
  size_t depth = 0;
  chain[depth++] = text;
  for (size_t node = parts.node_of[at]; node != 0;
       node = parts.ParentOf(node - 1)) {
    chain[depth++] = node - 1;
  }
  const size_t size = sizes[at - window.first];
  auto* const begin = RoomFor(_flat, size + 2 * kPieceReach);
  auto* to = begin;
  CodeWalk walk{codes, table};
  const auto copy = [&]<size_t kStride> {
    while (depth != 0) {
      const size_t part = chain[--depth];
      const size_t first = part / kAnchorParts * kAnchorParts;
      const bool here = first == group;
      const auto* const from = here ? ends.data() : parts.ends.data() + first;
      const size_t place = part - first;
      const size_t last = here ? of_group : kAnchorParts;
      const uint32_t before = from[place] - from[0];
      const uint32_t own = from[place + 1] - from[place];
      const bool closed = here || first + kAnchorParts <= nodes;
      const uint32_t back = closed ? from[last] - from[place] : before;
      const size_t piece =
        back < before ? walk.Back(codes.CodesBefore(first + last), back)
                      : walk.Forward(codes.CodesBefore(first), before);
      to = walk.template Copy<kStride>(piece, own, to);
    }
  };
  if (table.Wide()) {
    copy.template operator()<kPieceReach>();
  } else {
    copy.template operator()<16>();
  }
  return {begin, size};
}

}  // namespace irs::encoding
