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
    const size_t code = kBack ? end[-1 - static_cast<ptrdiff_t>(done.pieces)]
                              : codes[done.pieces];
    done.bytes += sizes[code];
  }
  return done;
}

inline constexpr size_t kPlainCodes = 64;

class CodeWalk {
 public:
  CodeWalk(const PageCodes& codes, const PieceTable& table) noexcept
    : _stored{codes},
      _book{table.Codes()},
      _sizes{table.Sizes()},
      _together{_book.Binned() ? kCodeChunk : kPlainCodes} {}

  size_t Forward(size_t piece, uint32_t bytes) {
    while (bytes != 0) {
      const auto done = SkipPieces<false>(_sizes, From(piece), bytes);
      piece += done.pieces;
      bytes -= std::min(bytes, done.bytes);
    }
    return piece;
  }

  size_t Back(size_t piece, uint32_t bytes) {
    while (bytes != 0) {
      const auto done = SkipPieces<true>(_sizes, UpTo(piece), bytes);
      piece -= done.pieces;
      bytes -= std::min(bytes, done.bytes);
    }
    return piece;
  }

  template<typename F>
  void Take(size_t piece, uint32_t bytes, F&& take) {
    while (bytes != 0) {
      const auto left = From(piece);
      const auto done = SkipPieces<false>(_sizes, left, bytes);
      take(left.first(done.pieces));
      piece += done.pieces;
      bytes -= std::min(bytes, done.bytes);
    }
  }

 private:
  std::span<const uint16_t> From(size_t piece) {
    CheckPart(piece < _stored.Count());
    return Around(piece).subspan(piece % _together);
  }

  std::span<const uint16_t> UpTo(size_t piece) {
    CheckPart(piece != 0);
    return Around(piece - 1).first((piece - 1) % _together + 1);
  }

  std::span<const uint16_t> Around(size_t piece) {
    const size_t first = piece / _together * _together;
    const size_t count = std::min(_together, _stored.Count() - first);
    if (first != _held) {
      const auto* const in = _stored[first / kCodeChunk];
      if (_book.Binned()) {
        _book.Unpack(in, count, _codes.data());
      } else {
        _book.UnpackPlain(in, first % kCodeChunk, count, _codes.data());
      }
      _held = first;
    }
    return std::span{_codes}.first(count);
  }

  const PageCodes& _stored;
  const CodeBook& _book;
  const uint8_t* _sizes;
  size_t _together;
  size_t _held = ~size_t{0};
  std::array<uint16_t, kCodeChunk + 64> _codes;
};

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

void LoneTexts::Open(size_t i, const uint32_t* sizes, const CodeBook& book) {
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
      const size_t near = std::min(piece, codes.Count() - 1);
      const auto* const chunk = codes[near / kCodeChunk];
      if (book.Binned()) {
        constexpr size_t kChunkBytes = 1024;
        PrefetchBytes(chunk, kChunkBytes);
      } else {
        constexpr size_t kCodesBytes = kPlainCodes * sizeof(uint16_t);
        const auto* const at = book.PlainAt(chunk, near % kCodeChunk);
        PrefetchBytes(
          back ? at - std::min<size_t>(kCodesBytes, at - chunk) : at,
          kCodesBytes);
      }
    }
  }
  text.size = sizes[text.at - window.first];
  text.parts_end = static_cast<uint32_t>(_parts.size());
}

void LoneTexts::Find(const PieceTable& table, const PieceRows* rows,
                     const byte_type* pool) {
  const auto* const sizes = table.Sizes();
  const auto find = [&](auto&& bytes_of) {
    size_t part = 0;
    for (auto& text : _texts) {
      const PageCodes codes{text.page, text.texts};
      CodeWalk walk{codes, table};
      for (; part != text.parts_end; ++part) {
        const auto& [piece, skipped, bytes, back] = _parts[part];
        const size_t first =
          back ? walk.Back(piece, skipped) : walk.Forward(piece, skipped);
        walk.Take(first, bytes, [&](std::span<const uint16_t> some) {
          const size_t known = _pieces.size();
          _pieces.resize(known + some.size());
          auto* to = _pieces.data() + known;
          for (const size_t code : some) {
            const auto* const from = bytes_of(code);
            __builtin_prefetch(from);
            *to++ = {from, sizes[code]};
          }
        });
      }
      text.pieces_end = static_cast<uint32_t>(_pieces.size());
    }
  };
  if (rows) {
    find([from = rows->Data(), stride = rows->Stride()](size_t code)
           IRS_FORCE_INLINE { return from + code * stride; });
  } else {
    find([pool, places = table.Places()](size_t code)
           IRS_FORCE_INLINE { return pool + places[code].Start(); });
  }
}

std::string_view LoneTexts::Read(size_t i) {
  const auto& text = _texts[i];
  const size_t first = i == 0 ? 0 : _texts[i - 1].pieces_end;
  auto* const flat = RoomFor(_flat, text.size + 2 * kPieceReach);
  auto* to = flat;
  for (const auto& [bytes, size] :
       std::span{_pieces}.subspan(first, text.pieces_end - first)) {
    __builtin_memcpy_inline(to, bytes, kPieceReach);
    to += size;
  }
  return {flat, text.size};
}

}  // namespace irs::encoding
