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

#pragma once

#include <roaring/bitset_util.h>

#include <cstring>
#include <iresearch/common/serializer/write_stream.hpp>
#include <string_view>

#include "iresearch/formats/posting/block_codec.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/system_compiler.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::block_io {

using Codec = block_codec::BlockCodec;

inline constexpr uint32_t kBlock = block_codec::kBlock;
inline constexpr uint32_t kEncBytes =
  block_codec::kMaxBlockBytes + block_codec::kInSlack;
inline constexpr uint32_t kEncWords =
  (kEncBytes + sizeof(uint32_t) - 1) / sizeof(uint32_t);
inline constexpr uint32_t kStreamAhead = 128;
inline constexpr uint32_t kHoleWords = 9;
inline constexpr uint32_t kFreqBias = 1;
static_assert(kFreqBias < block_codec::kValueBiases);
static_assert(kBlock == doc_limits::kBlockSize);
static_assert(kBlock == pos_limits::kBlockSize);
static_assert(block_codec::kOutSlack <= doc_limits::kDocsSlack);

IRS_FORCE_INLINE inline void PrefetchStream(const byte_type* at) noexcept {
  __builtin_prefetch(at + kStreamAhead);
  __builtin_prefetch(at + kStreamAhead + ABSL_CACHELINE_SIZE);
}

template<typename InputType>
struct Encoded {
  const byte_type* begin;
  InputType* in;
};

template<typename InputType, typename Prefix, typename Size>
const byte_type* FetchStraddling(InputType& in, uint32_t* buf, Prefix&& prefix,
                                 Size&& size) {
  SDB_ASSERT(buf != nullptr);
  auto* const data = reinterpret_cast<byte_type*>(buf);
  data[0] = in.template Read<byte_type>();
  data[1] = 0;
  data[2] = 0;
  const uint32_t head = prefix(data[0]);
  if (head > 1) {
    in.ReadData(data + 1, head - 1);
  }
  const uint32_t total = size(data);
  SDB_ASSERT(head <= total && total <= block_codec::kMaxBlockBytes);
  if (total > head) {
    in.ReadData(data + head, total - head);
  }
  std::memset(data + total, 0, block_codec::kInSlack);
  return data;
}

template<typename InputType, typename Prefix>
const byte_type* PeekHeader(InputType& in, Prefix& prefix) {
  const auto* const token = in.Peek(1);
  return token ? in.Peek(std::max<uint32_t>(prefix(token[0]), 3)) : nullptr;
}

template<typename InputType, typename Prefix, typename Size>
IRS_NO_INLINE Encoded<InputType> BeginShort(InputType& in, uint32_t* buf,
                                            Prefix prefix, Size size) {
  if (const auto* const header = PeekHeader(in, prefix)) {
    if (const auto* const block =
          in.Peek(size(header) + block_codec::kInSlack)) {
      return {block, &in};
    }
  }
  return {FetchStraddling(in, buf, prefix, size), nullptr};
}

template<typename InputType, typename Prefix, typename Size>
IRS_FORCE_INLINE Encoded<InputType> Begin(InputType& in, uint32_t* buf,
                                          Prefix&& prefix, Size&& size) {
  if constexpr (InputType::CONTIGUOUS) {
    return {in.Current(), &in};
  } else if (const auto* const window = in.Peek(kEncBytes)) {
    return {window, &in};
  } else {
    return BeginShort(in, buf, std::forward<Prefix>(prefix),
                      std::forward<Size>(size));
  }
}

template<typename InputType>
IRS_FORCE_INLINE Encoded<InputType> BeginDelta(InputType& in, uint32_t* buf,
                                               bool full, uint32_t len) {
  return Begin(
    in, buf, [](uint32_t token) { return Codec::DeltaPrefix(token); },
    [full, len](const byte_type* p) {
      return full ? Codec::DeltaBlockSize(p) : Codec::DeltaTailSize(p, len);
    });
}

template<typename InputType>
IRS_FORCE_INLINE void End(Encoded<InputType> encoded,
                          const byte_type* end) noexcept {
  if constexpr (InputType::CONTIGUOUS) {
    PrefetchStream(end);
  }
  if (encoded.in) {
    encoded.in->Consume(static_cast<uint64_t>(end - encoded.begin));
  }
}

template<typename InputType, typename Prefix, typename Size>
IRS_NO_INLINE void PassShort(InputType& in, Prefix prefix, Size size) {
  if (const auto* const header = PeekHeader(in, prefix)) {
    if (const auto total = size(header); in.Peek(total)) {
      in.Consume(total);
      return;
    }
  }
  uint32_t buf[kEncWords];
  FetchStraddling(in, buf, prefix, size);
}

template<typename InputType, typename Prefix, typename Size>
IRS_FORCE_INLINE void Pass(InputType& in, Prefix&& prefix, Size&& size) {
  if constexpr (InputType::CONTIGUOUS) {
    in.Consume(size(in.Current()));
  } else if (const auto* const window = in.Peek(kEncBytes)) {
    in.Consume(size(window));
  } else {
    PassShort(in, std::forward<Prefix>(prefix), std::forward<Size>(size));
  }
}

struct FillLeaf {
  enum class Kind : uint32_t {
    DocsBlock = 0,
    DocsTail,
    Bitset,
    Run,
  };

  const UnalignedWord* bitset;
  uint32_t words;
  doc_id_t max;
  Kind kind;

  bool IsRun() const noexcept { return kind == Kind::Run; }
  bool IsBitset() const noexcept { return kind == Kind::Bitset; }
};

inline IRS_FORCE_INLINE bool IsDocs(FillLeaf::Kind kind) noexcept {
  return kind <= FillLeaf::Kind::DocsTail;
}

inline IRS_FORCE_INLINE FillLeaf::Kind DocsKind(uint32_t len) noexcept {
  return len == kBlock ? FillLeaf::Kind::DocsBlock : FillLeaf::Kind::DocsTail;
}

template<typename Input>
IRS_FORCE_INLINE const UnalignedWord* StableBitset(const FillLeaf& leaf,
                                                   doc_id_t* scratch) noexcept {
  if constexpr (!Input::CONTIGUOUS) {
    if (leaf.IsBitset()) {
      std::memcpy(scratch, leaf.bitset, size_t{leaf.words} * sizeof(uint64_t));
      return reinterpret_cast<const UnalignedWord*>(scratch);
    }
  }
  return leaf.bitset;
}

IRS_FORCE_INLINE inline doc_id_t* MaterializeBitset(
  doc_id_t prev, const UnalignedWord* IRS_RESTRICT bitset, uint32_t words,
  doc_id_t* IRS_RESTRICT out) {
  SDB_ASSERT(words != 0);
  constexpr auto kBits = BitsRequired<uint64_t>();
  const auto base = block_codec::BitsetBase(prev);
  uint64_t word = bitset[0];
  for (uint32_t i = 0;;) {
    out = MaterializeBits(base + i * kBits, word, out);
    if (++i == words) {
      return out;
    }
    word = bitset[i];
  }
}

IRS_FORCE_INLINE inline bool HoleToken(uint32_t token) noexcept {
  using block_codec::Code;
  using block_codec::DeltaEncoding;
  return token == Code(DeltaEncoding::PatchByte) ||
         token == Code(DeltaEncoding::PatchBit);
}

template<bool Bytes>
inline uint64_t HolesToBitset(const byte_type* in, uint32_t len,
                              uint32_t offset,
                              uint64_t* IRS_RESTRICT bitset) noexcept {
  const uint32_t n = in[1];
  const uint32_t high_bits = Bytes ? 0 : in[2];
  const byte_type* slots = in + (Bytes ? 2 : 3);
  const byte_type* highs = slots + n;
  const uint64_t mask = (uint64_t{1} << high_bits) - 1;
  const auto slot = [&](uint32_t i) -> uint32_t {
    return Bytes ? slots[2 * i] : slots[i];
  };
  const auto hole = [&](uint32_t i) -> uint32_t {
    if constexpr (Bytes) {
      return slots[2 * i + 1];
    } else {
      const uint32_t at = i * high_bits;
      return static_cast<uint32_t>(
               (absl::little_endian::Load64(highs + at / 8) >> (at % 8)) &
               mask) +
             1;
    }
  };
  uint64_t holes = 0;
  for (uint32_t i = 0; i != n; ++i) {
    holes += hole(i);
  }
  const uint64_t span = len + holes;
  constexpr auto kBits = BitsRequired<uint64_t>();
  const uint64_t end = offset + span;
  const auto words = static_cast<uint32_t>((end + kBits - 1) / kBits);
  if (words > kHoleWords) {
    return 0;
  }
  std::fill_n(bitset, words, ~uint64_t{0});
  if (end % kBits != 0) {
    bitset[words - 1] = TailMask(end);
  }
  bitset[0] &= ~uint64_t{0} << offset;
  uint64_t before = offset;
  for (uint32_t i = 0; i != n; ++i) {
    const uint32_t length = hole(i);
    const auto start = static_cast<uint32_t>(slot(i) + before);
    roaring::internal::bitset_reset_range(bitset, start, start + length);
    before += length;
  }
  return span;
}

inline uint64_t HolesToBitset(const byte_type* in, uint32_t len,
                              uint32_t offset,
                              uint64_t* IRS_RESTRICT bitset) noexcept {
  return Resolve(
    in[0] == block_codec::Code(block_codec::DeltaEncoding::PatchByte),
    [&]<bool Patched> IRS_FORCE_INLINE {
      return HolesToBitset<Patched>(in, len, offset, bitset);
    });
}

IRS_FORCE_INLINE inline doc_id_t BitsetMax(
  doc_id_t prev, const UnalignedWord* IRS_RESTRICT bitset,
  uint32_t words) noexcept {
  SDB_ASSERT(words != 0);
  SDB_ASSERT(bitset[words - 1] != 0);
  return block_codec::BitsetBase(prev) + words * BitsRequired<uint64_t>() - 1 -
         std::countl_zero(bitset[words - 1]);
}

IRS_FORCE_INLINE inline FillLeaf FillAt(uint32_t len, const byte_type* begin,
                                        uint64_t* holes, doc_id_t* out,
                                        doc_id_t prev, const byte_type*& end,
                                        doc_id_t last = doc_limits::kInvalid) {
  SDB_ASSERT(1 <= len && len <= kBlock);
  const bool full = len == kBlock;
  const auto token = begin[0];
  if (block_codec::IsTokenBitset(token)) {
    const auto [bits, words] = block_codec::ParseBitset(begin);
    const auto* const bitset = reinterpret_cast<const UnalignedWord*>(bits);
    end = bits + words * sizeof(uint64_t);
    SDB_ASSERT(!doc_limits::valid(last) ||
               last == BitsetMax(prev, bitset, words));
    return {bitset, words,
            doc_limits::valid(last) ? last : BitsetMax(prev, bitset, words),
            FillLeaf::Kind::Bitset};
  }
  if (token == block_codec::Code(block_codec::DeltaEncoding::Run)) {
    end = begin + 1;
    return {nullptr, 0, prev + static_cast<doc_id_t>(len), FillLeaf::Kind::Run};
  }
  if (holes != nullptr && HoleToken(token)) {
    auto* const bitset = holes;
    const auto offset =
      static_cast<uint32_t>(prev + 1 - block_codec::BitsetBase(prev));
    if (const auto span = HolesToBitset(begin, len, offset, bitset);
        span != 0) {
      end = begin + (full ? Codec::DeltaBlockSize(begin)
                          : Codec::DeltaTailSize(begin, len));
      return {
        bitset,
        static_cast<uint32_t>((offset + span + BitsRequired<uint64_t>() - 1) /
                              BitsRequired<uint64_t>()),
        static_cast<doc_id_t>(prev + span), FillLeaf::Kind::Bitset};
    }
  }
  auto* const at = out + (kBlock - len);
  end = full ? Codec::DecodeDeltaBlock(begin, prev, at)
             : Codec::DecodeDeltaTail(begin, len, prev, at);
  return {nullptr, 0, out[kBlock - 1], DocsKind(len)};
}

template<typename InputType>
IRS_FORCE_INLINE FillLeaf ReadTailForFill(
  uint32_t len, InputType& in, uint32_t* buf, uint64_t* holes, doc_id_t* out,
  doc_id_t prev, doc_id_t last = doc_limits::kInvalid) {
  SDB_ASSERT(1 <= len && len <= kBlock);
  const auto encoded = BeginDelta(in, buf, len == kBlock, len);
  const byte_type* end;
  const auto leaf = FillAt(len, encoded.begin, holes, out, prev, end, last);
  End(encoded, end);
  return leaf;
}

IRS_FORCE_INLINE inline FillLeaf FillView(duckdb::MemoryReader& view,
                                          const byte_type*& at, uint32_t len,
                                          uint64_t* holes, doc_id_t* out,
                                          doc_id_t prev, bool freqs) {
  const byte_type* end;
  const auto leaf = FillAt(len, at, holes, out, prev, end);
  if (freqs) {
    end += Codec::ValuesBlockSize(end);
  }
  PrefetchStream(end);
  view.Consume(static_cast<uint64_t>(end - at));
  at = end;
  return leaf;
}

template<typename InputType>
IRS_FORCE_INLINE PostingBits ReadBlockDelta(InputType& in, uint32_t* buf,
                                            doc_id_t* out, doc_id_t prev) {
  const auto encoded = Begin(
    in, buf, [](uint32_t token) { return Codec::DeltaPrefix(token); },
    [](const byte_type* p) { return Codec::DeltaBlockSize(p); });
  End(encoded, Codec::DecodeDeltaBlock(encoded.begin, prev, out));
  if constexpr (InputType::CONTIGUOUS) {
    if (block_codec::IsTokenBitset(encoded.begin[0])) {
      const auto view = block_codec::ParseBitset(encoded.begin);
      return {.words = view.bits,
              .count = view.words,
              .origin = block_codec::BitsetBase(prev)};
    }
  }
  return {};
}

template<typename InputType>
IRS_FORCE_INLINE PostingBits ReadTailDeltaAt(uint32_t len, InputType& in,
                                             uint32_t* buf, doc_id_t* out,
                                             doc_id_t prev) {
  SDB_ASSERT(1 <= len && len <= kBlock);
  if (len == kBlock) {
    return ReadBlockDelta(in, buf, out, prev);
  }
  const auto encoded = BeginDelta(in, buf, false, len);
  End(encoded, Codec::DecodeDeltaTail(encoded.begin, len, prev, out));
  return {};
}

template<typename InputType>
IRS_FORCE_INLINE PostingBits ReadTailDelta(uint32_t len, InputType& in,
                                           uint32_t* buf, doc_id_t* out,
                                           doc_id_t prev) {
  return ReadTailDeltaAt(len, in, buf, out + (kBlock - len), prev);
}

template<uint32_t Add = 0, typename InputType>
IRS_FORCE_INLINE void ReadBlock(InputType& in, uint32_t* buf, uint32_t* out) {
  const auto encoded = Begin(
    in, buf, [](uint32_t token) { return Codec::ValuesPrefix(token); },
    [](const byte_type* p) { return Codec::ValuesBlockSize(p); });
  End(encoded, Codec::DecodeValuesBlock<Add>(encoded.begin, out));
}

template<uint32_t Add = 0, typename InputType>
IRS_FORCE_INLINE void ReadTail(uint32_t len, InputType& in, uint32_t* buf,
                               uint32_t* out) {
  SDB_ASSERT(1 <= len && len <= kBlock);
  if (len == kBlock) {
    ReadBlock<Add>(in, buf, out);
    return;
  }
  const auto encoded = Begin(
    in, buf, [](uint32_t token) { return Codec::ValuesPrefix(token); },
    [len](const byte_type* p) { return Codec::ValuesTailSize(p, len); });
  End(encoded,
      Codec::DecodeValuesTail<Add>(encoded.begin, len, out + (kBlock - len)));
}

template<uint32_t Add = 0>
IRS_FORCE_INLINE void DecodeTail(const byte_type* in, uint32_t len,
                                 uint32_t* out) {
  SDB_ASSERT(1 <= len && len <= kBlock);
  if (len == kBlock) {
    Codec::DecodeValuesBlock<Add>(in, out);
    return;
  }
  Codec::DecodeValuesTail<Add>(in, len, out + (kBlock - len));
}

template<typename InputType>
IRS_FORCE_INLINE void SkipBlock(InputType& in) {
  Pass(
    in, [](uint32_t token) { return Codec::ValuesPrefix(token); },
    [](const byte_type* p) { return Codec::ValuesBlockSize(p); });
}

template<typename InputType>
IRS_FORCE_INLINE void SkipTail(uint32_t len, InputType& in) {
  SDB_ASSERT(1 <= len && len <= kBlock);
  if (len == kBlock) {
    SkipBlock(in);
    return;
  }
  Pass(
    in, [](uint32_t token) { return Codec::ValuesPrefix(token); },
    [len](const byte_type* p) { return Codec::ValuesTailSize(p, len); });
}

}  // namespace irs::block_io
