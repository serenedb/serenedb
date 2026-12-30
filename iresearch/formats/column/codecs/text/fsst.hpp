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

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/codecs/bytes/codec.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/fsst.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs::codecs::text::fsst {

inline constexpr size_t kMaxExpansion = 8;
inline constexpr size_t kPrefixSlack = irs::fsst::kPrefixSlack;
inline constexpr uint64_t kEncodeExpansion = 2;
inline constexpr uint64_t kEncodeSlack = 8;

struct Fsst8 {
  static constexpr ByteCodec kCodec = ByteCodec::Fsst;
  static constexpr bool kSharedTable = false;
  static constexpr bool kBatches = true;

  using EncoderPtr = irs::fsst::EncoderPtr;
  using Exported = std::array<unsigned char, irs::fsst::kMaxTableSize>;

  static EncoderPtr Create(size_t n, const size_t* lengths,
                           const unsigned char* const* strings) {
    return irs::fsst::Train(n, lengths, strings);
  }

  static size_t Export(const irs::fsst::Encoder& encoder,
                       Exported& table) noexcept {
    return irs::fsst::Export(encoder, table.data());
  }

  static size_t Compress(const irs::fsst::Encoder& encoder, size_t n,
                         const size_t* lengths,
                         const unsigned char* const* strings, size_t capacity,
                         unsigned char* out, size_t* out_lengths,
                         unsigned char** out_strings) {
    return irs::fsst::Compress(encoder, n, lengths, strings, capacity, out,
                               out_lengths, out_strings);
  }

  using Imported = irs::fsst::Decoder;

  static bool Import(Imported& imported, std::string_view table) noexcept {
    return irs::fsst::Import(imported,
                             reinterpret_cast<const uint8_t*>(table.data()),
                             table.size()) == table.size();
  }

  static bool Import(Imported& imported, std::string_view table,
                     const ColumnSegment&, bool) noexcept {
    return Import(imported, table);
  }

  static size_t Decompress(const Imported& imported, const unsigned char* in,
                           size_t size, unsigned char* out,
                           size_t capacity) noexcept {
    return irs::fsst::Decompress(imported, in, size, out, capacity);
  }

  static size_t DecompressPrefix(const Imported& imported,
                                 const unsigned char* in, size_t size,
                                 unsigned char* out, size_t bytes) noexcept {
    return irs::fsst::DecompressPrefix(imported, in, size, out, bytes);
  }

  static size_t DecodedSize(const Imported& imported, const unsigned char* in,
                            size_t size) noexcept {
    return irs::fsst::DecodedSize(imported, in, size);
  }

  static irs::fsst::Decompressed DecompressStrings(
    const Imported& imported, std::span<const unsigned char> in,
    std::span<const uint32_t> sizes, const uint32_t* gaps, unsigned char* out,
    size_t capacity, uint32_t* ends) noexcept {
    return irs::fsst::DecompressStrings(imported, in, sizes, gaps, out,
                                        capacity, ends);
  }
};

struct Encoded {
  size_t strings = 0;
  size_t bytes = 0;
};

template<typename Impl>
class Encoder {
 public:
  Encoded Encode(std::span<const duckdb::string_t> strings,
                 std::span<const uint32_t> skip, char* out, size_t capacity,
                 std::span<uint32_t> lengths) {
    SDB_ASSERT(skip.size() == strings.size());
    SDB_ASSERT(lengths.size() >= strings.size());
    const size_t n = strings.size();
    if (n == 0) {
      return {};
    }
    _in_lengths.resize(n);
    _in_ptrs.resize(n);
    for (size_t i = 0; i < n; ++i) {
      _in_lengths[i] = strings[i].GetSize() - skip[i];
      _in_ptrs[i] =
        reinterpret_cast<const unsigned char*>(strings[i].GetData() + skip[i]);
    }
    if (!_encoder) {
      _encoder = Impl::Create(n, _in_lengths.data(), _in_ptrs.data());
      _table_size = Impl::Export(*_encoder, _table);
    }
    _out_lengths.resize(n);
    _out_ptrs.resize(n);
    const size_t done =
      Impl::Compress(*_encoder, n, _in_lengths.data(), _in_ptrs.data(),
                     capacity, reinterpret_cast<unsigned char*>(out),
                     _out_lengths.data(), _out_ptrs.data());
    size_t used = 0;
    for (size_t i = 0; i < done; ++i) {
      lengths[i] = static_cast<uint32_t>(_out_lengths[i]);
      used += _out_lengths[i];
    }
    return {.strings = done, .bytes = used};
  }

  std::string_view SymbolTable() const noexcept {
    return {reinterpret_cast<const char*>(_table.data()), _table_size};
  }

 private:
  typename Impl::EncoderPtr _encoder;
  typename Impl::Exported _table;
  size_t _table_size = 0;
  TrackedVector<size_t> _in_lengths;
  TrackedVector<const unsigned char*> _in_ptrs;
  TrackedVector<size_t> _out_lengths;
  TrackedVector<unsigned char*> _out_ptrs;
};

template<typename Impl, ByteCodec kLeaf = Impl::kCodec>
struct SharedEncoder final : State {
  static constexpr StateId kId = FsstEncoderState(kLeaf);

  explicit SharedEncoder(ColumnDataCheckpointData&) {}

  Encoder<Impl> encoder;
};

inline constexpr uint32_t kBatchStrings = 128;

using Chunk = simd::U8x32;

IRS_FORCE_INLINE inline void CopyChunks(char* to, const char* from,
                                        uint64_t bytes) noexcept {
  uint64_t at = 0;
  do {
    simd::Store(to + at, simd::Load<Chunk>(from + at));
    at += sizeof(Chunk);
  } while (at < bytes);
}

struct Batch {
  std::array<uint32_t, kBatchStrings> sizes;
  std::array<uint32_t, kBatchStrings> gaps;
  std::array<uint32_t, kBatchStrings> ends;
  std::array<Chunk, kBatchStrings> heads;
};

IRS_FORCE_INLINE inline Chunk Merge(const Chunk& prefix, const Chunk& suffix,
                                    uint32_t bytes) noexcept {
  static constexpr auto kKeep = [] {
    std::array<uint8_t, 2 * sizeof(Chunk)> keep{};
    std::fill_n(keep.begin(), sizeof(Chunk), uint8_t{0xFF});
    return keep;
  }();
  SDB_ASSERT(bytes <= sizeof(Chunk));
  const auto keep = simd::Load<Chunk>(kKeep.data() + sizeof(Chunk) - bytes);
  return (prefix & keep) | (suffix & ~keep);
}

template<typename Impl>
class Decoder {
 public:
  bool Import(std::string_view table) noexcept {
    return Impl::Import(_imported, table);
  }

  bool Import(std::string_view table, const ColumnSegment& segment,
              bool shared) {
    return Impl::Import(_imported, table, segment, shared);
  }

  size_t Decode(const char* in, size_t in_length, char* out,
                size_t capacity) const noexcept {
    return Impl::Decompress(
      _imported, reinterpret_cast<const unsigned char*>(in), in_length,
      reinterpret_cast<unsigned char*>(out), capacity);
  }

  size_t DecodePrefix(const char* in, size_t in_length, char* out,
                      size_t bytes) const noexcept {
    return Impl::DecompressPrefix(
      _imported, reinterpret_cast<const unsigned char*>(in), in_length,
      reinterpret_cast<unsigned char*>(out), bytes);
  }

  IRS_FORCE_INLINE size_t DecodeHead(const char* in, size_t in_length,
                                     char* out, size_t want) const {
    const auto dec = in_length * kMaxExpansion <= want
                       ? Decode(in, in_length, out, want)
                       : DecodePrefix(in, in_length, out, want);
    if (dec > want + kPrefixSlack) [[unlikely]] {
      ThrowCorrupted("text", "entry is inconsistent");
    }
    return dec;
  }

  IRS_FORCE_INLINE size_t DecodedSize(const char* in, size_t in_length) const {
    const auto bytes = Impl::DecodedSize(
      _imported, reinterpret_cast<const unsigned char*>(in), in_length);
    if (bytes > in_length * kMaxExpansion) [[unlikely]] {
      ThrowCorrupted("text", "entry is inconsistent");
    }
    return bytes;
  }

  template<bool kChained, typename Prefix, typename Visit>
  IRS_FORCE_INLINE irs::fsst::Decompressed DecodeBatch(
    std::string_view in, uint64_t in_length, Batch& batch, uint32_t strings,
    char* out, uint64_t capacity, Prefix&& prefix, Visit&& visit) const {
    SDB_ASSERT(strings != 0 && strings <= kBatchStrings);
    const auto done = Impl::DecompressStrings(
      _imported, {reinterpret_cast<const unsigned char*>(in.data()), in.size()},
      {batch.sizes.data(), strings}, batch.gaps.data(),
      reinterpret_cast<unsigned char*>(out), capacity, batch.ends.data());
    if (done.strings == 0) {
      return done;
    }
    if (done.written == irs::fsst::kCorrupt || done.read > in_length)
      [[unlikely]] {
      ThrowCorrupted("text", "entry is inconsistent");
    }
    constexpr uint32_t kChunk = sizeof(Chunk);
    const auto* const gaps = batch.gaps.data();
    const auto* const ends = batch.ends.data();
    auto* const heads = batch.heads.data();
    auto head = simd::Load<Chunk>(prefix(0));
    uint32_t begin = 0;
    for (uint32_t i = 0; i < done.strings; ++i) {
      if constexpr (!kChained) {
        head = simd::Load<Chunk>(prefix(i));
      }
      head =
        Merge(head, simd::Load<Chunk>(out + begin), std::min(gaps[i], kChunk));
      heads[i] = head;
      begin = ends[i];
    }
    begin = 0;
    for (uint32_t i = 0; i < done.strings; ++i) {
      auto* const to = out + begin;
      simd::Store(to, heads[i]);
      for (uint32_t at = kChunk; at < gaps[i]; at += kChunk) {
        simd::Store(to + at, Merge(simd::Load<Chunk>(prefix(i) + at),
                                   simd::Load<Chunk>(to + at),
                                   std::min(gaps[i] - at, kChunk)));
      }
      visit(i, std::string_view{to, ends[i] - begin});
      begin = ends[i];
    }
    return done;
  }

 private:
  typename Impl::Imported _imported{};
};

}  // namespace irs::codecs::text::fsst
