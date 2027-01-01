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
#include <utility>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kHeadBytes = 4;
inline constexpr unsigned kStartBits = 7;
inline constexpr size_t kMostStarts = kPageTexts / kStartBits;
inline constexpr size_t kAnchorParts = 32;

constexpr size_t AnchorsOf(size_t parts) noexcept {
  return (parts + kAnchorParts - 1) / kAnchorParts;
}

constexpr size_t ChunksOf(size_t codes) noexcept {
  return (codes + kCodeChunk - 1) / kCodeChunk;
}

constexpr size_t EndBytesFor(size_t codes) noexcept {
  return codes < size_t{1} << 22 ? 3 : 4;
}

struct Chunks {
  Chunks(const byte_type* in, size_t codes) noexcept
    : ends{in},
      end_bytes{EndBytesFor(codes)},
      data{in + (std::max<size_t>(1, ChunksOf(codes)) - 1) * end_bytes} {}

  const byte_type* operator[](size_t chunk) const noexcept {
    return chunk == 0
             ? data
             : data + (ReadAs<uint32_t>(ends + (chunk - 1) * end_bytes) &
                       ~uint32_t{0} >> (32 - 8 * end_bytes));
  }

  const byte_type* ends;
  size_t end_bytes;
  const byte_type* data;
};

struct Head {
  static Head Of(const byte_type* in) noexcept {
    return {in[0], size_t{in[1]} + 1, in[2], in[3]};
  }

  unsigned IdBits() const noexcept {
    return static_cast<unsigned>(std::bit_width(nodes));
  }

  bool StartsMarked() const noexcept { return runs - 1 > kMostStarts; }

  size_t nodes;
  size_t runs;
  unsigned node_bits;
  unsigned anchor_bits;
};

struct Layout {
  Layout(const Head& head, size_t texts) noexcept
    : run_nodes{head.StartsMarked() ? kPageTexts
                                    : (head.runs - 1) * kStartBits},
      parents{run_nodes + head.runs * head.IdBits()},
      node_bytes{parents + head.nodes * head.IdBits()},
      anchors{node_bytes + head.nodes * head.node_bits},
      codes{(anchors + AnchorsOf(head.nodes + texts) * head.anchor_bits + 7) /
            8} {}

  size_t PiecesIn(const byte_type* in, const Head& head,
                  size_t parts) const noexcept {
    return parts == 0 || head.anchor_bits == 0
             ? 0
             : BitsAt(in, anchors + (AnchorsOf(parts) - 1) * head.anchor_bits,
                      head.anchor_bits);
  }

  size_t run_nodes;
  size_t parents;
  size_t node_bytes;
  size_t anchors;
  size_t codes;
};

template<typename T>
IRS_FORCE_INLINE void UnpackBits(const byte_type* in, size_t bit, unsigned bits,
                                 size_t count, T* out) noexcept {
  duckdb::bitpacking::UnpackValues<T>(
    in + bit / 8, static_cast<uint32_t>(bit % 8), out, count, bits);
}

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
  const Head head{
    .nodes = nodes,
    .runs = page.runs.size(),
    .node_bits = WidthOfMost(page.parts.first(nodes)),
    .anchor_bits = static_cast<unsigned>(std::bit_width(page.codes.size())),
  };
  const Layout layout{head, texts};
  const size_t begin = out.size();
  const size_t bytes = kHeadBytes + layout.codes;
  auto* const to = Grow(out, bytes + sizeof(uint64_t));
  std::fill_n(to, bytes + sizeof(uint64_t), byte_type{0});
  to[0] = static_cast<byte_type>(head.nodes);
  to[1] = static_cast<byte_type>(head.runs - 1);
  to[2] = static_cast<byte_type>(head.node_bits);
  to[3] = static_cast<byte_type>(head.anchor_bits);
  auto* const body = to + kHeadBytes;
  if (head.StartsMarked()) {
    for (const auto& run : page.runs.first(head.runs - 1)) {
      body[run.end / 8] |= static_cast<byte_type>(1U << run.end % 8);
    }
  }
  BitSink sink{body, head.StartsMarked() ? kPageTexts : 0};
  if (!head.StartsMarked()) {
    for (const auto& run : page.runs.first(head.runs - 1)) {
      sink.Put(run.end, kStartBits);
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
  const size_t chunks = std::max<size_t>(1, ChunksOf(page.codes.size()));
  const size_t end_bytes = EndBytesFor(page.codes.size());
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

void PageReader::Open(const byte_type* page,
                      std::span<const uint32_t> sizes) noexcept {
  const size_t texts = sizes.size();
  const auto head = Head::Of(page);
  const auto* const in = page + kHeadBytes;
  const Layout layout{head, texts};
  if (head.StartsMarked()) {
    size_t run = 0;
    for (size_t word = 0; word != kPageTexts / 64; ++word) {
      ForEachSetBit(ReadAs<uint64_t>(in + 8 * word), [&](uint32_t bit) {
        _run_ends[run++] = static_cast<uint8_t>(64 * word + bit);
      });
    }
  } else {
    UnpackBits<uint8_t>(in, 0, kStartBits, head.runs - 1, _run_ends.data());
  }
  _run_ends[head.runs - 1] = static_cast<uint8_t>(texts);
  UnpackBits<uint8_t>(in, layout.run_nodes, head.IdBits(),
                      head.runs + head.nodes, _ids.data());
  std::array<uint32_t, kPageTexts + 64> own;
  UnpackBits<uint32_t>(in, layout.node_bytes, head.node_bits, head.nodes,
                       own.data());
  uint32_t end = 0;
  _ends[0] = 0;
  _node_sizes[0] = 0;
  for (size_t i = 0; i != head.nodes; ++i) {
    _node_sizes[i + 1] = _node_sizes[_ids[head.runs + i]] + own[i];
    end += own[i];
    _ends[i + 1] = end;
  }
  auto* const ends = _ends.data() + head.nodes + 1;
  size_t text = 0;
  for (size_t run = 0; run != head.runs; ++run) {
    const uint32_t shared = _node_sizes[_ids[run]];
    for (; text != _run_ends[run]; ++text) {
      end += sizes[text] - shared;
      ends[text] = end;
    }
  }
  _nodes = head.nodes;
  _runs = head.runs;
  _pieces = layout.PiecesIn(in, head, head.nodes + texts);
  _data = in + layout.codes;
}

void PageReader::ReadPieces(const PieceTable& table, char* out) {
  const Chunks chunks{_data, _pieces};
  auto* const codes = RoomFor(_codes, kCodeChunk + 64);
  for (size_t from = 0; from < _pieces; from += kCodeChunk) {
    const size_t count = std::min(kCodeChunk, _pieces - from);
    table.Codes().Unpack(chunks[from / kCodeChunk], count, codes);
    out = table.Wide()
            ? CopyPieces<kPieceReach>(table.Rows(), codes, count, out)
            : CopyPieces<16>(table.Rows(), codes, count, out);
  }
}

void PageReader::Read(const byte_type* page, std::span<const uint32_t> sizes,
                      const PieceTable& table, char* out, uint32_t* text_ends) {
  const size_t texts = sizes.size();
  Open(page, sizes);
  if (_nodes == 0) {
    ReadPieces(table, out);
    std::copy_n(_ends.data(), texts + 1, text_ends);
    return;
  }
  text_ends[0] = 0;
  auto* const flat = RoomFor(_flat, _ends[_nodes + texts] + kPieceReach);
  ReadPieces(table, flat);
  size_t room = 0;
  for (size_t i = 0; i != _nodes; ++i) {
    room += _node_sizes[i + 1] + kPieceReach;
  }
  auto* node_at = RoomFor(_beginnings, room);
  std::array<const char*, kPageTexts + 1> node_texts;
  node_texts[0] = node_at;
  for (size_t i = 0; i != _nodes; ++i) {
    const size_t parent = _ids[_runs + i];
    const size_t shared = _node_sizes[parent];
    CopyText(node_texts[parent], shared, node_at);
    CopyText(flat + _ends[i], _node_sizes[i + 1] - shared, node_at + shared);
    node_texts[i + 1] = node_at;
    node_at += _node_sizes[i + 1] + kPieceReach;
  }
  const char* const begin = out;
  const auto* const end = _ends.data() + _nodes;
  size_t text = 0;
  for (size_t run = 0; run != _runs; ++run) {
    const auto* const node = node_texts[_ids[run]];
    const size_t shared = _node_sizes[_ids[run]];
    for (; text != _run_ends[run]; ++text) {
      CopyText(node, shared, out);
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
  Open(page, sizes);
  const auto head = Head::Of(page);
  const auto* const in = page + kHeadBytes;
  const Layout layout{head, sizes.size()};
  size_t run = 0;
  while (_run_ends[run] <= at) {
    ++run;
  }
  std::array<size_t, kPageTexts + 1> chain;
  size_t depth = 0;
  chain[depth++] = _nodes + at;
  for (size_t node = _ids[run]; node != 0; node = _ids[_runs + node - 1]) {
    chain[depth++] = node - 1;
  }
  const size_t bytes = sizes[at];
  auto* const begin = RoomFor(_flat, bytes + 2 * kPieceReach);
  auto* to = begin;
  const Chunks chunks{_data, _pieces};
  std::array<uint16_t, kCodeChunk + 64> codes;
  size_t held = ~size_t{0};
  const auto copy = [&]<size_t kStride> {
    const auto* const rows = table.Rows();
    while (depth != 0) {
      const size_t part = chain[--depth];
      const uint32_t from = _ends[part];
      const uint32_t end = _ends[part + 1];
      size_t piece =
        layout.PiecesIn(in, head, part / kAnchorParts * kAnchorParts);
      uint32_t byte = _ends[part / kAnchorParts * kAnchorParts];
      while (byte != end) {
        const size_t chunk = piece / kCodeChunk;
        if (chunk != held) {
          table.Codes().Unpack(
            chunks[chunk], std::min(kCodeChunk, _pieces - chunk * kCodeChunk),
            codes.data());
          held = chunk;
        }
        size_t i = piece % kCodeChunk;
        for (; byte < from && i != kCodeChunk; ++i) {
          byte +=
            static_cast<uint32_t>(PieceTable::SizeOf<kStride>(rows, codes[i]));
        }
        for (; byte != end && i != kCodeChunk; ++i) {
          const auto size = CopyPiece<kStride>(rows, codes[i], to);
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

bool PageReader::MayContain(const byte_type* page,
                            std::span<const uint32_t> sizes,
                            const PieceTable& table,
                            const PieceSearch& search) {
  const auto head = Head::Of(page);
  const auto* const in = page + kHeadBytes;
  const Layout layout{head, sizes.size()};
  const size_t pieces = layout.PiecesIn(in, head, head.nodes + sizes.size());
  const Chunks chunks{in + layout.codes, pieces};
  auto* const data = RoomFor(_codes, pieces + kCodeChunk + 64);
  for (size_t from = 0; from < pieces; from += kCodeChunk) {
    table.Codes().Unpack(chunks[from / kCodeChunk],
                         std::min(kCodeChunk, pieces - from), data + from);
  }
  const PieceSearch::Codes codes{data, layout.PiecesIn(in, head, head.nodes),
                                 pieces};
  const auto* const rows = table.Rows();
  bool opened = false;
  const auto starts_part = [&](size_t code) {
    if (!std::exchange(opened, true)) {
      Open(page, sizes);
    }
    size_t part = 0;
    size_t piece = 0;
    for (size_t next = kAnchorParts; next < head.nodes + sizes.size();
         next += kAnchorParts) {
      const size_t before = layout.PiecesIn(in, head, next);
      if (before > code) {
        break;
      }
      part = next;
      piece = before;
    }
    size_t byte = _ends[part];
    for (; piece != code; ++piece) {
      byte += table.Wide() ? PieceTable::SizeOf<kPieceReach>(rows, data[piece])
                           : PieceTable::SizeOf<16>(rows, data[piece]);
    }
    while (_ends[part] < byte) {
      ++part;
    }
    return _ends[part] == byte;
  };
  uint32_t open = PieceSearch::kAnyStart;
  for (size_t at = 0;;) {
    switch (search.Next(codes, at, open)) {
      case PieceSearch::Found::Nowhere:
        return false;
      case PieceSearch::Found::Inside:
        return true;
      case PieceSearch::Found::AtStart:
        if (starts_part(at - 1)) {
          return true;
        }
        break;
    }
  }
}

}  // namespace irs::encoding
