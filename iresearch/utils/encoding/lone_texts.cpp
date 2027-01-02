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
#include <bit>
#include <cstddef>
#include <limits>
#include <span>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/pieces.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kTogether = FewReader::kTogether;
inline constexpr uint64_t kInEachByte = 0x0101010101010101;
inline constexpr size_t kFirstRoom = 1024;
static_assert(kTogether == sizeof(uint64_t) &&
              kTogether * kLongestPiece <= 0xFF);

template<typename Eight>
IRS_FORCE_INLINE uint32_t BytesOf(const uint8_t* sizes,
                                  const Eight& codes) noexcept {
  uint32_t bytes = 0;
#pragma clang loop vectorize(disable) unroll(full)
  for (size_t i = 0; i != kTogether; ++i) {
    bytes += sizes[codes[i]];
  }
  return bytes;
}

template<typename Eight>
IRS_FORCE_INLINE uint64_t SizesOf(const uint8_t* sizes,
                                  const Eight& codes) noexcept {
  uint64_t each = 0;
#pragma clang loop unroll(full)
  for (size_t i = 0; i != kTogether; ++i) {
    each |= uint64_t{sizes[codes[i]]} << 8 * i;
  }
  return each;
}

struct Passed {
  size_t pieces;
  uint32_t bytes;
};

IRS_FORCE_INLINE Passed PassedOf(uint64_t sizes, size_t pieces,
                                 uint32_t bytes) noexcept {
  const uint64_t ends = sizes * kInEachByte;
  pieces = std::min(pieces, kTogether);
  const auto all = static_cast<uint32_t>(ends >> 8 * (pieces - 1) & 0xFF);
  if (all < bytes) {
    return {pieces, all};
  }
  const uint64_t apart = ends ^ bytes * kInEachByte;
  const uint64_t same = (apart - kInEachByte) & ~apart & kInEachByte << 7;
  return {static_cast<size_t>(std::countr_zero(same)) / 8 + 1, bytes};
}

class PlainCodes {
 public:
  PlainCodes(const CodeBook& book, size_t pieces) noexcept
    : _bits{book.Bits()}, _last{static_cast<uint32_t>(pieces - 1)} {}

  template<typename Parts>
  void Open(const PageCodes& stored, const Parts&) noexcept {
    _in = stored[0];
    _count = stored.Count();
  }

  size_t Reach(size_t from, bool back) const {
    CheckPart(from - (back ? 1 : 0) < _count);
    return back ? from : _count - from;
  }

  IRS_FORCE_INLINE auto From(ptrdiff_t at) const noexcept {
    const FewReader few{_in, at * static_cast<ptrdiff_t>(_bits), _bits};
    return [few, last = simd::U32x8{} + _last](ptrdiff_t eight)
             IRS_FORCE_INLINE {
               return std::bit_cast<std::array<uint32_t, kTogether>>(
                 __builtin_elementwise_min(few[eight], last));
             };
  }

 private:
  const byte_type* _in = nullptr;
  size_t _count = 0;
  unsigned _bits;
  uint32_t _last;
};

template<typename Parts>
class BinnedCodes {
 public:
  explicit BinnedCodes(const CodeBook& book) noexcept : _book{book} {
    std::fill_n(_codes.data(), kTogether, uint16_t{0});
  }

  void Open(const PageCodes& stored, const Parts& parts) noexcept {
    _stored = &stored;
    _parts = parts;
    _first = kNowhere;
  }

  size_t Reach(size_t from, bool back) {
    const size_t at = from - (back ? 1 : 0);
    CheckPart(at < _stored->Count());
    const size_t first = at / kCodeChunk * kCodeChunk;
    if (first != _first) {
      Unpack(first);
    }
    CheckPart(at < _end);
    return back ? from - first : _end - from;
  }

  IRS_FORCE_INLINE auto From(ptrdiff_t at) const noexcept {
    const auto* const from =
      _codes.data() + kTogether + (at - static_cast<ptrdiff_t>(_first));
    return [from](ptrdiff_t eight) IRS_FORCE_INLINE {
      return from + eight * static_cast<ptrdiff_t>(kTogether);
    };
  }

 private:
  static constexpr size_t kNowhere = ~size_t{0};

  void Unpack(size_t first) noexcept {
    const size_t chunk = first / kCodeChunk;
    const size_t count = _stored->CodesIn(chunk);
    _first = first;
    _end = first + count;
    for (size_t i = _parts.size(); i-- != 0;) {
      if (_parts[i].first_code < _end) {
        _end = std::min<size_t>(_end, _parts[i].end_code);
        break;
      }
    }
    auto* const out = _codes.data() + kTogether;
    _book.Unpack((*_stored)[chunk], count, _end - first, out);
    std::fill_n(out + (_end - first), kTogether, uint16_t{0});
  }

  const CodeBook& _book;
  const PageCodes* _stored = nullptr;
  Parts _parts;
  size_t _first = kNowhere;
  size_t _end = 0;
  std::array<uint16_t, kTogether + kCodeChunk + 64> _codes;
};

template<typename Codes>
size_t Skip(Codes& codes, const uint8_t* sizes, size_t from, uint32_t bytes,
            bool back) {
  constexpr auto kEight = static_cast<ptrdiff_t>(kTogether);
  const ptrdiff_t way = back ? -1 : 1;
  while (bytes != 0) {
    const size_t reach = codes.Reach(from, back);
    const auto eight =
      codes.From(static_cast<ptrdiff_t>(from) - (back ? kEight : 0));
    size_t left = reach;
    ptrdiff_t at = 0;
    for (; left > kTogether; left -= kTogether, at += way) {
      const uint32_t together = BytesOf(sizes, eight(at));
      if (together >= bytes) {
        break;
      }
      bytes -= together;
    }
    const uint64_t each = SizesOf(sizes, eight(at));
    const auto passed =
      PassedOf(back ? std::byteswap(each) : each, left, bytes);
    bytes -= passed.bytes;
    const size_t pieces = reach - left + passed.pieces;
    from = back ? from - pieces : from + pieces;
  }
  return from;
}

template<typename Codes, typename F>
size_t Take(Codes& codes, const uint8_t* sizes, size_t from, uint32_t bytes,
            F&& take) {
  while (bytes != 0) {
    size_t left = codes.Reach(from, false);
    const auto eight = codes.From(static_cast<ptrdiff_t>(from));
    for (ptrdiff_t at = 0; bytes != 0 && left != 0; ++at) {
      const auto& some = eight(at);
      const auto passed = PassedOf(SizesOf(sizes, some), left, bytes);
      take(some, passed.pieces);
      from += passed.pieces;
      left -= passed.pieces;
      bytes -= passed.bytes;
    }
  }
  return from;
}

}  // namespace

void LoneTexts::Clear() noexcept {
  _texts.clear();
  _parts.clear();
  _found = 0;
}

void LoneTexts::Add(const byte_type* page, size_t texts, size_t at) {
  constexpr size_t kHeadBytes = 256;
  PrefetchBytes(page, kHeadBytes);
  _texts.push_back({.page = page,
                    .texts = static_cast<uint32_t>(texts),
                    .at = static_cast<uint32_t>(at)});
}

void LoneTexts::Open(size_t i, const uint32_t* sizes, const CodeBook& book) {
  using simd::U32x8;
  auto& text = _texts[i];
  const PageCodes codes{text.page, text.texts};
  PageParts parts;
  parts.OpenNodes(text.page, text.texts);
  const RunEnds run_ends{text.page};
  const auto window = Window(i);
  const auto count = static_cast<uint32_t>(window.count);
  const auto at = static_cast<uint32_t>(text.at - window.first);
  U32x8 in_window{};
  U32x8 before_text{};
  for (uint32_t t = 0; t != kAnchorParts; t += simd::kLanes<U32x8>) {
    const U32x8 place = simd::Iota<U32x8>() + t;
    const auto size = simd::Load<U32x8>(sizes + t);
    in_window += size & std::bit_cast<U32x8>(place < count);
    before_text += size & std::bit_cast<U32x8>(place < at);
  }
  uint32_t of_texts = __builtin_reduce_add(in_window);
  uint32_t before = __builtin_reduce_add(before_text);
  const uint64_t end_of_window = uint64_t{1} << count;
  uint64_t stops =
    (run_ends.After(window.first) & (end_of_window - 1)) | end_of_window;
  uint32_t from = 0;
  for (size_t run = run_ends.RunOf(window.first); stops != 0; ++run) {
    const auto stop = static_cast<uint32_t>(std::countr_zero(stops));
    stops = PopBit(stops);
    const uint32_t shared = parts.node_sizes[parts.ids[run]];
    of_texts -= shared * (stop - from);
    before -= shared * (std::min(stop, at) - std::min(from, at));
    from = stop;
  }
  const size_t own_group =
    (parts.nodes + text.at) / kAnchorParts * kAnchorParts;
  const uint32_t of_nodes =
    parts.ends[parts.nodes] - parts.ends[std::min(own_group, parts.nodes)];
  size_t last_group = ~size_t{0};
  uint32_t passed = 0;
  const auto add = [&](size_t group, uint32_t ahead_of, uint32_t of_group,
                       uint32_t bytes) IRS_FORCE_INLINE {
    constexpr uint32_t kNear = kTogether * kLongestPiece;
    const bool on = group == last_group;
    const uint32_t ahead = ahead_of - (on ? passed : 0);
    const uint32_t behind = of_group - ahead_of;
    const bool back = behind < ahead && ahead_of >= kNear;
    const size_t first_code = codes.CodesBefore(group);
    const size_t end_code =
      codes.CodesBefore(std::min(group + kAnchorParts, parts.count));
    last_group = group;
    passed = ahead_of + bytes;
    _parts.push_back({.first_code = static_cast<uint32_t>(first_code),
                      .end_code = static_cast<uint32_t>(end_code),
                      .skipped = back ? behind : ahead,
                      .bytes = bytes,
                      .on = on,
                      .back = back});
    if (book.Binned()) {
      constexpr size_t kChunkBytes = 1024;
      PrefetchBytes(codes[first_code / kCodeChunk], kChunkBytes);
    } else {
      constexpr ptrdiff_t kLine = 64;
      constexpr ptrdiff_t kLines = 4;
      const auto* const near =
        codes[0] + (back ? end_code : first_code) * book.Bits() / 8;
#pragma clang loop unroll(full)
      for (ptrdiff_t line = 0; line != kLines; ++line) {
        __builtin_prefetch(near + (back ? -line : line) * kLine);
      }
    }
  };
  const size_t holder = parts.ids[run_ends.RunOf(text.at)];
  std::array<uint8_t, kPageTexts> chain;
  size_t depth = 0;
  for (size_t node = holder; node != 0; node = parts.ParentOf(node - 1)) {
    chain[depth++] = static_cast<uint8_t>(node - 1);
  }
  while (depth != 0) {
    const size_t node = chain[--depth];
    const size_t group = node / kAnchorParts * kAnchorParts;
    const size_t next = group + kAnchorParts;
    const uint32_t first = parts.ends[group];
    const uint32_t of_group = next <= parts.nodes ? parts.ends[next] - first
                              : group == own_group
                                ? of_nodes + of_texts
                                : std::numeric_limits<uint32_t>::max();
    add(group, parts.ends[node] - first, of_group,
        parts.ends[node + 1] - parts.ends[node]);
  }
  text.size = sizes[at];
  add(own_group, of_nodes + before, of_nodes + of_texts,
      text.size - parts.node_sizes[holder]);
  text.parts_end = static_cast<uint32_t>(_parts.size());
}

template<typename Codes, typename BytesOfCode>
void LoneTexts::FindIn(Codes codes, const uint8_t* sizes,
                       const BytesOfCode& bytes_of) {
  const auto take = [&](const auto& some, size_t count) IRS_FORCE_INLINE {
    if (_pieces.size() < _found + kTogether) [[unlikely]] {
      _pieces.resize(std::max(2 * _pieces.size(), kFirstRoom));
    }
    auto* const to = _pieces.data() + _found;
#pragma clang loop unroll(full)
    for (size_t i = 0; i != kTogether; ++i) {
      const size_t code = some[i];
      const auto* const from = bytes_of(code);
      __builtin_prefetch(from);
      to[i] = {from, sizes[code]};
    }
    _found += count;
  };
  size_t first = 0;
  for (auto& text : _texts) {
    const PageCodes stored{text.page, text.texts};
    const auto parts =
      std::span<const Part>{_parts}.subspan(first, text.parts_end - first);
    first = text.parts_end;
    codes.Open(stored, parts);
    size_t piece = 0;
    for (const auto& part : parts) {
      const size_t from = part.back ? part.end_code
                          : part.on ? piece
                                    : part.first_code;
      piece = Skip(codes, sizes, from, part.skipped, part.back);
      piece = Take(codes, sizes, piece, part.bytes, take);
    }
    text.pieces_end = static_cast<uint32_t>(_found);
  }
}

void LoneTexts::Find(const PieceTable& table, const PieceRows* rows,
                     const byte_type* pool) {
  const auto& book = table.Codes();
  const auto* const sizes = table.Sizes();
  const auto find = [&](const auto& bytes_of) {
    if (book.Binned()) {
      FindIn(BinnedCodes<std::span<const Part>>{book}, sizes, bytes_of);
    } else {
      FindIn(PlainCodes{book, table.Size()}, sizes, bytes_of);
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
