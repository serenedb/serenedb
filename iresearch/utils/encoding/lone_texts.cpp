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

#include "iresearch/utils/encoding/lone_texts.hpp"

#include <algorithm>
#include <array>
#include <span>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::encoding {
namespace {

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

  void Take(size_t piece, uint32_t bytes, std::vector<uint16_t>& to) {
    while (bytes != 0) {
      const auto left = From(piece);
      const auto done = SkipPieces<false>(_table.Sizes(), left, bytes);
      to.append_range(left.first(done.pieces));
      piece += done.pieces;
      bytes -= std::min(bytes, done.bytes);
    }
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

template<size_t kStride>
void Copy(const byte_type* rows, std::span<const uint16_t> pieces,
          char* to) noexcept {
  for (const size_t piece : pieces) {
    to += PieceTable::Copy<kStride>(rows, piece, to);
  }
}

}  // namespace

void LoneTexts::Clear() noexcept {
  _texts.clear();
  _parts.clear();
  _pieces.clear();
}

void LoneTexts::Add(const byte_type* page, size_t texts, size_t at) {
  constexpr size_t kHeadBytes = 256;
  PrefetchBytes(page, kHeadBytes);
  _texts.push_back({.page = page,
                    .texts = static_cast<uint32_t>(texts),
                    .at = static_cast<uint32_t>(at)});
}

void LoneTexts::Open(size_t i, const uint32_t* sizes) {
  auto& text = _texts[i];
  const PageCodes codes{text.page, text.texts};
  PageParts parts;
  parts.OpenNodes(text.page, text.texts);
  const auto window = Window(i);
  const size_t nodes = parts.nodes;
  const size_t own = nodes + text.at;
  const size_t group = own / kAnchorParts * kAnchorParts;
  const size_t of_group = std::min(kAnchorParts, parts.count - group);
  std::array<uint32_t, kAnchorParts + 1> ends;
  uint32_t end = 0;
  ends[0] = 0;
  size_t done = 0;
  for (; group + done < nodes; ++done) {
    end += parts.ends[group + done + 1] - parts.ends[group + done];
    ends[done + 1] = end;
  }
  for (size_t t = 0; t != window.count; ++t, ++done) {
    end += sizes[t] - parts.node_sizes[parts.node_of[window.first + t]];
    ends[done + 1] = end;
  }
  SDB_ASSERT(done == of_group);
  std::array<size_t, kPageTexts + 1> chain;
  size_t depth = 0;
  chain[depth++] = own;
  for (size_t node = parts.node_of[text.at]; node != 0;
       node = parts.ParentOf(node - 1)) {
    chain[depth++] = node - 1;
  }
  while (depth != 0) {
    const size_t part = chain[--depth];
    const size_t first = part / kAnchorParts * kAnchorParts;
    const bool here = first == group;
    const auto* const from = here ? ends.data() : parts.ends.data() + first;
    const size_t place = part - first;
    const size_t last = here ? of_group : kAnchorParts;
    const uint32_t before = from[place] - from[0];
    const bool closed = here || first + kAnchorParts <= nodes;
    const uint32_t behind = closed ? from[last] - from[place] : before;
    const bool back = behind < before;
    const size_t piece = codes.CodesBefore(back ? first + last : first);
    _parts.push_back({.piece = piece,
                      .skipped = back ? behind : before,
                      .bytes = from[place + 1] - from[place],
                      .back = back});
    if (codes.Count() != 0) {
      constexpr size_t kChunkBytes = 1024;
      PrefetchBytes(
        codes[std::min(piece, codes.Count() - 1) / kCodeChunk], kChunkBytes);
    }
  }
  text.size = sizes[text.at - window.first];
  text.parts_end = static_cast<uint32_t>(_parts.size());
}

void LoneTexts::Find(const PieceTable& table) {
  const size_t stride = table.Wide() ? kPieceReach : 16;
  const auto* const rows = table.Rows();
  size_t part = 0;
  for (auto& text : _texts) {
    const PageCodes codes{text.page, text.texts};
    CodeWalk walk{codes, table};
    const size_t first = _pieces.size();
    for (; part != text.parts_end; ++part) {
      const auto& [piece, skipped, bytes, back] = _parts[part];
      walk.Take(back ? walk.Back(piece, skipped) : walk.Forward(piece, skipped),
                bytes, _pieces);
    }
    for (const size_t piece : std::span{_pieces}.subspan(first)) {
      __builtin_prefetch(rows + piece * stride);
    }
    text.pieces_end = static_cast<uint32_t>(_pieces.size());
  }
}

std::string_view LoneTexts::Read(size_t i, const PieceTable& table) {
  const auto& text = _texts[i];
  const size_t first = i == 0 ? 0 : _texts[i - 1].pieces_end;
  const auto pieces = std::span{_pieces}.subspan(first, text.pieces_end - first);
  auto* const to = RoomFor(_flat, text.size + 2 * kPieceReach);
  if (table.Wide()) {
    Copy<kPieceReach>(table.Rows(), pieces, to);
  } else {
    Copy<16>(table.Rows(), pieces, to);
  }
  return {to, text.size};
}

}  // namespace irs::encoding
