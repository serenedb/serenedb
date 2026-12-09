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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <duckdb/common/types/selection_vector.hpp>
#include <duckdb/common/vector/dictionary_vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <duckdb/common/vector/vector_iterator.hpp>
#include <duckdb/common/vector/vector_writer.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/statistics/stats_writer.hpp>
#include <duckdb/storage/table/column_segment.hpp>
#include <memory>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/preset/preset.hpp"
#include "iresearch/formats/column/codecs/preset/scratch.hpp"
#include "iresearch/formats/column/codecs/text/dictionary_scan.tpp"
#include "iresearch/formats/column/codecs/text/onpair.hpp"
#include "iresearch/formats/column/codecs/text/segment_rows.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.hpp"
#include "iresearch/formats/column/codecs/text/values.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/down_cast.hpp"

#define ZSTD_STATIC_LINKING_ONLY
#include <fsst.h>
#include <lz4.h>
#include <lz4hc.h>
#include <zstd.h>

namespace irs::codecs::preset {
namespace {

enum class Scope : uint8_t {
  Segment,
  RowGroup,
};
enum class Store : uint8_t {
  Raw,
  Zstd,
  Ref,
  Fsst,
  Brotli,
  Lz4,
  OnPair,
  Front,
  Rlz,
};
enum class Codes : uint8_t {
  Leaf,
  Recency,
  Mtf,
  MtfRuns,
  Auto,
  Identity,
  Repeats,
  SpeedAuto,
  Ints,
  SpeedInts,
  SizeInts,
};

const AutoParams kSpeedInts{1.0, 10.0, {0, 256, 1024, 4096}, true};
const AutoParams kSizeInts{0.0, 1.0, {0, 256, 1024, 4096}, false};

struct Config {
  Scope scope;
  bool sorted;
  Store store;
  int level;
  Codes codes;
  Leaf leaf;
  uint8_t cache = 4;
  uint32_t chunk = 64;
  uint32_t ref_mib = 4;
  double lambda = -1;
  bool indexed = false;
  uint8_t onpair_bits = irs::codecs::text::onpair::kDictionaryBits;
  // OnPair token ids: 0 fixed width; else renumbered by frequency and stored
  // through this leaf + 1 (1 bp, 2 Huffman bins, 3 FSE bins).
  uint8_t token_coding = 0;
  // Rlz store: entropy-coded fields (size preset) or bit-packed (speed).
  bool rlz_entropy = true;
  uint32_t fsst_page = 0;
  bool own_table = false;
  bool rlz_raw = false;
  bool rlz_tokens = false;
  uint32_t ref_div = 1;
  bool fast_reference = false;
  uint32_t rlz_byte_page = 0;
  uint32_t rlz_chain = 64;
  bool rlz_deep = true;
  bool rlz_lazy = true;
  uint32_t rlz_skip = 63;

  void Rlz(RlzParams& params) const noexcept {
    params.chain = rlz_chain;
    params.deep = rlz_deep;
    params.lazy = rlz_lazy;
    params.skip = rlz_skip;
  }
};

constexpr size_t kMinReference = 64 << 10;
constexpr uint64_t kWindow = 65536;
constexpr uint8_t kPagedTokens = 4;
constexpr uint32_t kEntryPage = 256;
constexpr uint32_t kTokenPage = 256;

void CheckZstd(size_t code, const char* what) {
  if (ZSTD_isError(code)) {
    throw std::runtime_error{std::string{what} + ": " +
                             ZSTD_getErrorName(code)};
  }
}

std::string_view Rest(const uint8_t* p, size_t n) {
  return {reinterpret_cast<const char*>(p), n};
}

std::string Concat(std::span<const std::string_view> values) {
  std::string out;
  size_t n = 0;
  for (const auto& v : values) {
    n += v.size();
  }
  out.reserve(n);
  for (const auto& v : values) {
    out += v;
  }
  return out;
}

void PutBlob(std::string& out, std::string_view blob) {
  PutVarint(out, blob.size());
  out += blob;
}

std::string_view GetBlob(const uint8_t*& p) {
  const auto n = GetVarint(p);
  const auto blob = Rest(p, n);
  p += n;
  return blob;
}

std::string ZstdWhole(std::string_view data, int level) {
  ZSTD_CCtx* cctx = ZSTD_createCCtx();
  ZSTD_CCtx_setParameter(cctx, ZSTD_c_compressionLevel, level);
  ZSTD_CCtx_setParameter(
    cctx, ZSTD_c_windowLog,
    std::clamp(static_cast<int>(std::bit_width(data.size())) + 1, 10, 27));
  ZSTD_CCtx_setParameter(cctx, ZSTD_c_enableLongDistanceMatching, 1);
  ZSTD_CCtx_setParameter(cctx, ZSTD_c_format, ZSTD_f_zstd1_magicless);
  ZSTD_CCtx_setParameter(cctx, ZSTD_c_contentSizeFlag, 0);
  ZSTD_CCtx_setParameter(cctx, ZSTD_c_checksumFlag, 0);
  std::string out(ZSTD_compressBound(data.size()), '\0');
  const auto n =
    ZSTD_compress2(cctx, out.data(), out.size(), data.data(), data.size());
  ZSTD_freeCCtx(cctx);
  CheckZstd(n, "zstd compress");
  out.resize(n);
  return out;
}

void UnZstd(std::string_view frame, char* dst, size_t size) {
  ZSTD_DCtx* dctx = ZSTD_createDCtx();
  ZSTD_DCtx_setParameter(dctx, ZSTD_d_format, ZSTD_f_zstd1_magicless);
  ZSTD_DCtx_setParameter(dctx, ZSTD_d_windowLogMax, 27);
  const auto n =
    ZSTD_decompressDCtx(dctx, dst, size, frame.data(), frame.size());
  ZSTD_freeDCtx(dctx);
  CheckZstd(n, "zstd decompress");
  if (n != size) {
    throw std::runtime_error{"zstd: short output"};
  }
}

std::string Lz4Whole(std::string_view data, int level) {
  std::string out(LZ4_compressBound(static_cast<int>(data.size())), '\0');
  const auto n =
    LZ4_compress_HC(data.data(), out.data(), static_cast<int>(data.size()),
                    static_cast<int>(out.size()), level);
  if (n <= 0 && !data.empty()) {
    throw std::runtime_error{"lz4 compress"};
  }
  out.resize(static_cast<size_t>(std::max(n, 0)));
  return out;
}

void UnLz4(std::string_view frame, char* dst, size_t size) {
  const auto n = LZ4_decompress_safe(
    frame.data(), dst, static_cast<int>(frame.size()), static_cast<int>(size));
  if (n < 0 || static_cast<size_t>(n) != size) {
    throw std::runtime_error{"lz4 decompress"};
  }
}

std::string Reference(std::span<const std::string_view> values, size_t raw,
                      size_t cap) {
  const auto target = std::min(cap, raw / 2);
  const auto stride = std::max<size_t>(1, raw / std::max<size_t>(1, target));
  std::string ref;
  size_t acc = 0;
  for (const auto& v : values) {
    acc += v.size();
    if (acc >= stride && ref.size() < target) {
      ref += v;
      acc = 0;
    }
  }
  return ref;
}

// Dictionary blob: [store u8] [count varint] [lengths leaf] then
// Raw: the bytes; Zstd: [frame blob]; Fsst: [table blob] [encoded lengths
// leaf] [encoded bytes blob]; OnPair: [table blob] [tokens per value leaf]
// [packed tokens blob]; Ref: [values per chunk varint] [reference size
// varint] [reference frame blob] [chunk sizes leaf] [chunk frames blob], or
// Zstd when the dictionary is too small for a reference.
// `shared`, when given, is an OnPair codec trained once per segment: the blob
// then stores no table of its own.
void EncodeDictionary(const Config& c, std::span<const std::string_view> values,
                      std::string& out,
                      const irs::codecs::text::onpair::Codec* shared = nullptr,
                      const RlzReference* rlz = nullptr,
                      duckdb_fsst_encoder_t* fsst = nullptr,
                      DictionaryScratch* scratch = nullptr) {
  DictionaryScratch local;
  auto& s = scratch != nullptr ? *scratch : local;
  auto& lengths = s.lengths;
  lengths.resize(values.size());
  size_t raw = 0;
  for (size_t i = 0; i < values.size(); ++i) {
    lengths[i] = values[i].size();
    raw += values[i].size();
  }
  auto store = c.store;
  if (store == Store::Ref && raw < kMinReference * 4) {
    store = Store::Zstd;
  }
  if (((store == Store::Fsst && fsst == nullptr) ||
       (store == Store::OnPair && shared == nullptr)) &&
      raw < 1024) {
    store = Store::Raw;
  }
  const bool indexed =
    c.indexed &&
    (store == Store::Raw || store == Store::Fsst || store == Store::OnPair);
  const auto put_sizes = [&](std::span<const uint64_t> sizes) {
    if (!indexed) {
      EncodeLeaf(Leaf::BinsFse, sizes, out);
      return;
    }
    auto& offsets = s.offsets;
    offsets.resize(sizes.size() + 1);
    offsets[0] = 0;
    for (size_t i = 0; i < sizes.size(); ++i) {
      offsets[i + 1] = offsets[i] + static_cast<int64_t>(sizes[i]);
    }
    s.leaf.clear();
    s.ints.plans.clear();
    EncodeIntsAuto(offsets, kSpeedInts, s.ints, s.leaf);
    PutBlob(out, s.leaf);
  };
  const bool paged_tokens =
    store == Store::OnPair && !indexed && c.token_coding == kPagedTokens;
  out.push_back(static_cast<char>(store));
  PutVarint(out, values.size());
  out.push_back(static_cast<char>(paged_tokens ? 2 : indexed ? 1 : 0));
  if (store != Store::Front && store != Store::Rlz && !paged_tokens &&
      (!indexed || store == Store::Raw)) {
    put_sizes(lengths);
  }
  switch (store) {
    case Store::Raw:
      out += Concat(values);
      break;
    case Store::Zstd:
      PutBlob(out, ZstdWhole(Concat(values), c.level));
      break;
    case Store::Brotli:
      throw std::runtime_error{"brotli store is not supported"};
    case Store::Lz4:
      PutBlob(out, Lz4Whole(Concat(values), c.level));
      break;
    case Store::Fsst: {
      auto& lens = s.lens;
      auto& strs = s.strs;
      lens.resize(values.size());
      strs.resize(values.size());
      for (size_t i = 0; i < values.size(); ++i) {
        lens[i] = values[i].size();
        strs[i] =
          reinterpret_cast<unsigned char*>(const_cast<char*>(values[i].data()));
      }
      auto* encoder =
        fsst != nullptr
          ? fsst
          : duckdb_fsst_create(values.size(), lens.data(), strs.data(), 0);
      std::string table;
      if (fsst == nullptr) {
        table.resize(FSST_MAXHEADER);
        table.resize(duckdb_fsst_export(
          encoder, reinterpret_cast<unsigned char*>(table.data())));
      }
      auto& packed = s.packed;
      auto& out_lens = s.out_lens;
      auto& out_strs = s.out_strs;
      packed.resize(7 + 2 * raw + 8);
      out_lens.resize(values.size());
      out_strs.resize(values.size());
      const auto done = duckdb_fsst_compress(
        encoder, values.size(), lens.data(), strs.data(), packed.size(),
        reinterpret_cast<unsigned char*>(packed.data()), out_lens.data(),
        out_strs.data());
      if (fsst == nullptr) {
        duckdb_fsst_destroy(encoder);
      }
      if (done != values.size()) {
        throw std::runtime_error{"fsst: output buffer too small"};
      }
      auto& encoded = s.sizes;
      encoded.assign(out_lens.begin(), out_lens.end());
      const auto bytes =
        std::accumulate(out_lens.begin(), out_lens.end(), size_t{0});
      PutBlob(out, table);
      const auto page = indexed ? 0U : c.fsst_page;
      PutVarint(out, page);
      if (indexed) {
        PutVarint(out, raw);
      }
      put_sizes(encoded);
      if (page == 0) {
        PutBlob(out, std::string_view{packed.data(), bytes});
        break;
      }
      std::string paged;
      EncodePagedBytes(ByteCoder::Huf,
                       {reinterpret_cast<const uint8_t*>(packed.data()), bytes},
                       page, paged);
      PutBlob(out, paged);
      break;
    }
    case Store::OnPair: {
      auto& entries = s.entries;
      entries.clear();
      entries.reserve(values.size());
      for (const auto& v : values) {
        entries.emplace_back(v.data(), static_cast<uint32_t>(v.size()));
      }
      irs::codecs::text::onpair::Codec own;
      if (shared == nullptr) {
        own.Train(entries, raw, c.onpair_bits);
      }
      const auto& codec = shared != nullptr ? *shared : own;
      auto& codes = s.codes;
      auto& counts = s.counts;
      codes.resize(raw + 1);
      counts.resize(values.size());
      codec.Encode(entries, codes, counts);
      std::string table;
      if (shared == nullptr) {
        codec.Export(table);
      }
      PutBlob(out, table);
      const auto coding = indexed ? uint8_t{0} : c.token_coding;
      out.push_back(static_cast<char>(coding));
      if (coding == 0) {
        if (indexed) {
          PutVarint(out, raw);
        }
        s.sizes.assign(counts.begin(), counts.end());
        put_sizes(s.sizes);
        if (codec.Bits() == 16) {
          const auto tokens =
            std::accumulate(counts.begin(), counts.end(), uint64_t{0});
          const auto size = (tokens * 2 + 7) / 8 * 8 + kPadding;
          PutVarint(out, size);
          const auto at = out.size();
          out.resize_and_overwrite(at + size, [&](char* p, size_t n) {
            auto* dst = p + at;
            uint64_t region = 0;
            for (size_t e = 0; e < values.size(); ++e) {
              std::memcpy(dst, codes.data() + region, counts[e] * 2);
              dst += counts[e] * 2;
              region += values[e].size();
            }
            std::memset(dst, 0, static_cast<size_t>(p + n - dst));
            return n;
          });
          break;
        }
        if (codec.Bits() == 12) {
          const auto tokens =
            std::accumulate(counts.begin(), counts.end(), uint64_t{0});
          const auto size = (tokens * 12 + 63) / 64 * 8 + kPadding;
          PutVarint(out, size);
          const auto at = out.size();
          out.resize_and_overwrite(at + size, [&](char* p, size_t n) {
            auto* dst = p + at;
            uint32_t pending = 0;
            bool half = false;
            uint64_t region = 0;
            for (size_t e = 0; e < values.size(); ++e) {
              const auto* from = codes.data() + region;
              for (uint32_t t = 0; t < counts[e]; ++t) {
                if (half) {
                  const uint32_t pair = pending | (uint32_t{from[t]} << 12);
                  std::memcpy(dst, &pair, sizeof(pair));
                  dst += 3;
                } else {
                  pending = from[t];
                }
                half = !half;
              }
              region += values[e].size();
            }
            if (half) {
              const auto last = static_cast<uint16_t>(pending);
              std::memcpy(dst, &last, sizeof(last));
              dst += sizeof(last);
            }
            std::memset(dst, 0, static_cast<size_t>(p + n - dst));
            return n;
          });
          break;
        }
        auto& stream = s.stream;
        stream.clear();
        BitWriter w{stream};
        uint64_t region = 0;
        for (size_t e = 0; e < values.size(); ++e) {
          for (uint32_t t = 0; t < counts[e]; ++t) {
            w.Put(codes[region + t], codec.Bits());
          }
          region += values[e].size();
        }
        w.Finish();
        PutBlob(out, stream);
        break;
      }
      std::vector<uint16_t> tokens;
      std::vector<uint64_t> freq(65536, 0);
      uint64_t region = 0;
      for (size_t e = 0; e < values.size(); ++e) {
        for (uint32_t t = 0; t < counts[e]; ++t) {
          tokens.push_back(codes[region + t]);
          ++freq[codes[region + t]];
        }
        region += values[e].size();
      }
      if (paged_tokens) {
        std::vector<uint64_t> steps(PageCount(values.size(), kEntryPage), 0);
        for (size_t e = 0; e < values.size(); ++e) {
          steps[e / kEntryPage] += counts[e];
        }
        PutSteps(steps, out);
        EncodeLeaf(Leaf::BinsFse,
                   std::vector<uint64_t>{counts.begin(), counts.end()}, out,
                   kEntryPage);
        PutVarint(out, tokens.size());
        EncodeLeaf(Leaf::BinsFse,
                   std::vector<uint64_t>{tokens.begin(), tokens.end()}, out,
                   kTokenPage);
        break;
      }
      std::vector<uint32_t> order;
      for (uint32_t id = 0; id < freq.size(); ++id) {
        if (freq[id] != 0) {
          order.push_back(id);
        }
      }
      absl::c_stable_sort(
        order, [&](uint32_t a, uint32_t b) { return freq[a] > freq[b]; });
      std::vector<uint32_t> rank(65536, 0);
      for (uint32_t r = 0; r < order.size(); ++r) {
        rank[order[r]] = r;
      }
      PutVarint(out, order.size());
      EncodeLeaf(Leaf::Bitpack,
                 std::vector<uint64_t>{order.begin(), order.end()}, out);
      put_sizes(std::vector<uint64_t>{counts.begin(), counts.end()});
      std::vector<uint64_t> latents(tokens.size());
      for (size_t i = 0; i < tokens.size(); ++i) {
        latents[i] = rank[tokens[i]];
      }
      PutVarint(out, latents.size());
      const std::array kLeaves{Leaf::Bitpack, Leaf::BinsHuf, Leaf::BinsFse};
      for (size_t i = 0; i < latents.size(); i += 65536) {
        EncodeLeaf(kLeaves[coding - 1],
                   std::span{latents}.subspan(
                     i, std::min<size_t>(65536, latents.size() - i)),
                   out);
      }
      break;
    }
    case Store::Rlz: {
      if (rlz == nullptr) {
        throw std::runtime_error{"rlz: no shared reference"};
      }
      RlzParams params;
      params.entropy = c.rlz_entropy;
      params.raw_literals = c.rlz_raw;
      params.literals = c.rlz_tokens ? shared : nullptr;
      if (c.rlz_byte_page != 0) {
        params.byte_page = c.rlz_byte_page;
      }
      c.Rlz(params);
      PutBlob(out, EncodeRlz(values, params, *rlz));
      break;
    }
    case Store::Front: {
      std::vector<std::string_view> suffixes(values.size());
      std::vector<uint64_t> shared(values.size(), 0);
      for (size_t i = 0; i < values.size(); ++i) {
        size_t n = 0;
        if (i % c.chunk != 0) {
          const auto& prev = values[i - 1];
          const auto& cur = values[i];
          const auto limit = std::min(prev.size(), cur.size());
          while (n < limit && prev[n] == cur[n]) {
            ++n;
          }
        }
        shared[i] = n;
        suffixes[i] = values[i].substr(n);
      }
      PutVarint(out, c.chunk);
      EncodeLeaf(Leaf::BinsFse, shared, out);
      auto inner = c;
      inner.store = Store::OnPair;
      inner.onpair_bits = 16;
      inner.token_coding = 3;
      inner.indexed = false;
      std::string blob;
      EncodeDictionary(inner, suffixes, blob);
      PutBlob(out, blob);
      break;
    }
    case Store::Ref: {
      const auto ref = Reference(values, raw, size_t{c.ref_mib} << 20);
      PutVarint(out, c.chunk);
      PutVarint(out, ref.size());
      PutBlob(out, ZstdWhole(ref, 19));
      auto* cdict = ZSTD_createCDict_advanced(
        ref.data(), ref.size(), ZSTD_dlm_byRef, ZSTD_dct_rawContent,
        ZSTD_getCParams(c.level, ZSTD_CONTENTSIZE_UNKNOWN, ref.size()),
        ZSTD_defaultCMem);
      ZSTD_CCtx* cctx = ZSTD_createCCtx();
      ZSTD_CCtx_setParameter(cctx, ZSTD_c_format, ZSTD_f_zstd1_magicless);
      ZSTD_CCtx_setParameter(cctx, ZSTD_c_contentSizeFlag, 0);
      ZSTD_CCtx_setParameter(cctx, ZSTD_c_checksumFlag, 0);
      ZSTD_CCtx_setParameter(cctx, ZSTD_c_dictIDFlag, 0);
      std::vector<uint64_t> sizes;
      std::string frames;
      std::string buf;
      for (size_t i = 0; i < values.size(); i += c.chunk) {
        const auto chunk = Concat(
          values.subspan(i, std::min<size_t>(c.chunk, values.size() - i)));
        buf.resize(ZSTD_compressBound(chunk.size()));
        CheckZstd(ZSTD_CCtx_refCDict(cctx, cdict), "zstd cdict");
        const auto n = ZSTD_compress2(cctx, buf.data(), buf.size(),
                                      chunk.data(), chunk.size());
        CheckZstd(n, "zstd chunk");
        frames.append(buf.data(), n);
        sizes.push_back(n);
      }
      ZSTD_freeCCtx(cctx);
      ZSTD_freeCDict(cdict);
      EncodeLeaf(Leaf::Bitpack, sizes, out);
      PutBlob(out, frames);
      break;
    }
  }
}

void FsstOffsets(const duckdb_fsst_decoder_t& decoder, const uint8_t* codes,
                 std::span<const uint64_t> ends, uint64_t* offsets) noexcept {
  uint64_t off = 0;
  offsets[0] = 0;
  for (size_t i = 0; i + 1 < ends.size(); ++i) {
    const auto* end = codes + ends[i + 1];
    for (const auto* c = codes + ends[i]; c < end;) {
      if (*c == FSST_ESC) {
        off += 1;
        c += 2;
      } else {
        off += decoder.len[*c];
        c += 1;
      }
    }
    offsets[i + 1] = off;
  }
}

// A decoded dictionary: every value at Open, or chunk by chunk for Ref
// lookups.
class DictionaryReader {
 public:
  explicit DictionaryReader(
    std::string_view blob,
    const irs::codecs::text::onpair::Table* shared = nullptr,
    const RlzReference* rlz = nullptr,
    duckdb_fsst_decoder_t* shared_fsst = nullptr) {
    const auto* p = reinterpret_cast<const uint8_t*>(blob.data());
    _store = static_cast<Store>(*p++);
    const auto count = GetVarint(p);
    _count = count;
    const auto layout = *p++;
    _indexed = layout == 1;
    _paged_tokens = layout == 2;
    if (_store == Store::Rlz) {
      if (rlz == nullptr || !_rlz.Open(GetBlob(p), *rlz, shared)) {
        throw std::runtime_error{"rlz: open"};
      }
      return;
    }
    if (_indexed) {
      if (_store == Store::Raw) {
        _offsets_leaf = GetBlob(p);
      }
    } else if (_store != Store::Front && !_paged_tokens) {
      _lengths.resize(count);
      p += DecodeLeaf(p, _lengths);
      _offsets.resize(count + 1);
      _offsets[0] = 0;
      for (size_t i = 0; i < count; ++i) {
        _offsets[i + 1] = _offsets[i] + _lengths[i];
      }
    }
    const auto raw =
      _indexed || _paged_tokens || _store == Store::Front ? 0 : _offsets[count];
    switch (_store) {
      case Store::Rlz:
        break;
      case Store::Front: {
        const auto restart = GetVarint(p);
        std::vector<uint64_t> shared(count);
        p += DecodeLeaf(p, shared);
        DictionaryReader suffixes{GetBlob(p)};
        suffixes.DecodeAll();
        uint64_t total = 0;
        for (size_t i = 0; i < count; ++i) {
          total += shared[i] + suffixes.Decoded(i).size();
        }
        _bytes.clear();
        _bytes.reserve(total);
        _offsets.assign(count + 1, 0);
        _lengths.assign(count, 0);
        for (size_t i = 0; i < count; ++i) {
          if (shared[i] != 0) {
            if (i % restart == 0 || shared[i] > _lengths[i - 1]) {
              throw std::runtime_error{"front: bad shared prefix"};
            }
            _bytes.append(_bytes.data() + _offsets[i - 1], shared[i]);
          }
          _bytes += suffixes.Decoded(i);
          _offsets[i + 1] = _bytes.size();
          _lengths[i] = _offsets[i + 1] - _offsets[i];
        }
        _base = _bytes.data();
        _all = true;
        break;
      }
      case Store::Raw:
        _base = reinterpret_cast<const char*>(p);
        _raw = _base;
        break;
      case Store::Zstd:
      case Store::Brotli:
      case Store::Lz4: {
        const auto frame = GetBlob(p);
        _bytes.resize(raw);
        if (_store == Store::Zstd) {
          UnZstd(frame, _bytes.data(), raw);
        } else if (_store == Store::Lz4) {
          UnLz4(frame, _bytes.data(), raw);
        } else {
          throw std::runtime_error{"brotli store is not supported"};
        }
        _base = _bytes.data();
        break;
      }
      case Store::Fsst:
      case Store::OnPair: {
        const auto table = GetBlob(p);
        if (_store == Store::Fsst) {
          if (table.empty()) {
            if (shared_fsst == nullptr) {
              throw std::runtime_error{"fsst: no shared table"};
            }
            _fsst_ptr = shared_fsst;
          } else {
            duckdb_fsst_import(
              &_fsst, reinterpret_cast<const unsigned char*>(table.data()),
              table.size());
          }
          _fsst_page = GetVarint(p);
        } else {
          if (table.empty()) {
            if (shared == nullptr) {
              throw std::runtime_error{"onpair: no shared table"};
            }
            _table = shared;
          } else if (!_onpair.Open(table)) {
            throw std::runtime_error{"onpair table"};
          }
          if (const auto coding = *p++; coding != 0) {
            if (coding == kPagedTokens) {
              p = GetStarts(p, PageCount(count, kEntryPage), 0, _token_starts);
              _counts_in = p;
              p = _token_counts.Open(p, kEntryPage);
              _token_total = GetVarint(p);
              _latents_in = p;
              _latents.Open(p, kTokenPage);
              break;
            }
            DecodeRankedTokens(p, count);
            break;
          }
        }
        if (_indexed) {
          _decoded_bytes = GetVarint(p);
          _encoded_leaf = GetBlob(p);
          _encoded = GetBlob(p);
          break;
        }
        std::vector<uint64_t> encoded(count);
        p += DecodeLeaf(p, encoded);
        _encoded = GetBlob(p);
        _encoded_offsets.resize(count + 1);
        _encoded_offsets[0] = 0;
        for (size_t i = 0; i < count; ++i) {
          _encoded_offsets[i + 1] = _encoded_offsets[i] + encoded[i];
        }
        if (_fsst_page != 0) {
          _paged.Open(reinterpret_cast<const uint8_t*>(_encoded.data()), 0,
                      false);
          _plain.resize(_paged.Size() + 16);
          _page_ready.assign(PageCount(_paged.Size(), _paged.PageSize()),
                             false);
          _encoded = {_plain.data(), _paged.Size()};
        }
        _bytes.resize(raw);
        _ready.assign(count, false);
        _base = _bytes.data();
        break;
      }
      case Store::Ref: {
        _chunk = GetVarint(p);
        const auto ref_size = GetVarint(p);
        const auto ref_frame = GetBlob(p);
        _ref.resize(ref_size);
        UnZstd(ref_frame, _ref.data(), ref_size);
        const auto chunks = (count + _chunk - 1) / _chunk;
        std::vector<uint64_t> sizes(chunks);
        p += DecodeLeaf(p, sizes);
        _frames = GetBlob(p);
        _frame_offsets.resize(chunks + 1);
        _frame_offsets[0] = 0;
        for (size_t i = 0; i < chunks; ++i) {
          _frame_offsets[i + 1] = _frame_offsets[i] + sizes[i];
        }
        _ddict =
          ZSTD_createDDict_advanced(_ref.data(), _ref.size(), ZSTD_dlm_byRef,
                                    ZSTD_dct_rawContent, ZSTD_defaultCMem);
        _dctx = ZSTD_createDCtx();
        ZSTD_DCtx_setParameter(_dctx, ZSTD_d_format, ZSTD_f_zstd1_magicless);
        _bytes.resize(raw);
        _decoded.assign(chunks, false);
        _base = _bytes.data();
        break;
      }
    }
  }

  ~DictionaryReader() {
    ZSTD_freeDCtx(_dctx);
    ZSTD_freeDDict(_ddict);
  }

  size_t Size() const noexcept { return _count; }

  void DecodeAll() {
    if (_paged_tokens && !_all) {
      DecodePagedTokens();
      return;
    }
    if (_store == Store::Rlz && !_all) {
      _rlz.DecodeAll(_bytes, _offsets);
      _lengths.resize(_count);
      for (size_t i = 0; i < _count; ++i) {
        _lengths[i] = _offsets[i + 1] - _offsets[i];
      }
      _base = _bytes.data();
      _all = true;
      return;
    }
    if (_indexed && !_all) {
      Materialize();
      return;
    }
    if (_store == Store::Ref) {
      for (size_t c = 0; c < _decoded.size(); ++c) {
        DecodeChunk(c);
      }
    } else if (_store == Store::OnPair && !_all) {
      std::string all(_bytes.size() + irs::codecs::text::onpair::kMaxToken,
                      '\0');
      const auto n =
        _table->Decode(reinterpret_cast<const uint8_t*>(_encoded.data()), 0,
                       _encoded_offsets.back(), all.data(), all.size());
      if (n != _bytes.size()) {
        throw std::runtime_error{"onpair: short output"};
      }
      std::memcpy(_bytes.data(), all.data(), n);
      _all = true;
    } else if (_store == Store::Fsst && !_all) {
      if (_fsst_page != 0) {
        _paged.All(reinterpret_cast<uint8_t*>(_plain.data()));
        _page_ready.assign(_page_ready.size(), true);
      }
      for (size_t i = 0; i < _lengths.size(); ++i) {
        DecodeEntry(i);
      }
      _all = true;
    }
  }

  uint64_t DecodeCapacity() {
    constexpr uint64_t kSlack = irs::codecs::text::onpair::kMaxToken + 8;
    if (_indexed && !_all && _store != Store::Raw) {
      return _decoded_bytes + kSlack;
    }
    if (_paged_tokens && !_all) {
      LoadTokens();
      return _token_bytes + kSlack;
    }
    DecodeAll();
    return _offsets[_count] + kSlack;
  }

  uint64_t RangeCapacity(uint64_t first, uint64_t n) {
    constexpr uint64_t kSlack = irs::codecs::text::onpair::kMaxToken + 8;
    if (_indexed && !_all && _store == Store::OnPair) {
      EnsureEnds();
      return (_ends[first + n] - _ends[first]) *
               irs::codecs::text::onpair::kMaxToken +
             kSlack;
    }
    if (_indexed && !_all && _store == Store::Fsst) {
      EnsureEnds();
      return (_ends[first + n] - _ends[first]) * 8 + kSlack;
    }
    if (_paged_tokens && !_all) {
      EnsureTokenStarts();
      return (_token_firsts[first + n] - _token_firsts[first]) *
               irs::codecs::text::onpair::kMaxToken +
             kSlack;
    }
    DecodeAll();
    return _offsets[first + n] - _offsets[first] + kSlack;
  }

  void DecodeRange(uint64_t first, uint64_t n, char* out, uint64_t* offsets) {
    const auto* stream = reinterpret_cast<const uint8_t*>(_encoded.data());
    if (_indexed && !_all && _store == Store::OnPair) {
      EnsureEnds();
      _table->DecodeEntries(stream, std::span{_ends}.subspan(first, n + 1), out,
                            offsets);
      return;
    }
    if (_indexed && !_all && _store == Store::Fsst) {
      EnsureEnds();
      const auto ends = std::span{_ends}.subspan(first, n + 1);
      FsstOffsets(*_fsst_ptr, stream, ends, offsets);
      const auto decoded = duckdb_fsst_decompress(
        _fsst_ptr, ends.back() - ends.front(), stream + ends.front(),
        RangeCapacity(first, n), reinterpret_cast<unsigned char*>(out));
      if (decoded != offsets[n]) {
        throw std::runtime_error{"dictionary: decoded size mismatch"};
      }
      return;
    }
    if (_paged_tokens && !_all) {
      EnsureTokenStarts();
      uint64_t off = 0;
      for (uint64_t i = 0; i < n; ++i) {
        const auto e = first + i;
        offsets[i] = off;
        off += _table->DecodeIds(
          std::span{_all_ids}.subspan(_token_firsts[e], _all_counts[e]),
          out + off);
      }
      offsets[n] = off;
      return;
    }
    DecodeAll();
    const auto from = _offsets[first];
    std::memcpy(out, _base + from, _offsets[first + n] - from);
    for (uint64_t i = 0; i <= n; ++i) {
      offsets[i] = _offsets[first + i] - from;
    }
  }

  bool Walkable() const noexcept {
    return !_all && ((_indexed && _store == Store::OnPair) || _paged_tokens);
  }

  bool Ranged() const noexcept {
    return !_all && _indexed &&
           (_store == Store::OnPair || _store == Store::Fsst);
  }

  template<typename Visit>
  void WalkIds(uint64_t e, Visit&& visit) {
    if (_indexed && _store == Store::OnPair) {
      EnsureEnds();
      const auto* stream = reinterpret_cast<const uint8_t*>(_encoded.data());
      for (auto t = _ends[e]; t < _ends[e + 1]; ++t) {
        if (!visit(_table->CodeAt(stream, t))) {
          return;
        }
      }
      return;
    }
    EnsureTokenStarts();
    const auto first = _token_firsts[e];
    for (auto t = first; t < first + _all_counts[e]; ++t) {
      if (!visit(static_cast<uint32_t>(_all_ids[t]))) {
        return;
      }
    }
  }

  const irs::codecs::text::onpair::Table& Tokens() const noexcept {
    return *_table;
  }

  struct TokenRuns {
    const uint8_t* stream = nullptr;
    const uint64_t* firsts = nullptr;
    const uint64_t* ids = nullptr;
  };

  TokenRuns Runs() {
    if (_indexed && _store == Store::OnPair) {
      EnsureEnds();
      return {.stream = reinterpret_cast<const uint8_t*>(_encoded.data()),
              .firsts = _ends.data()};
    }
    EnsureTokenStarts();
    return {.firsts = _token_firsts.data(), .ids = _all_ids.data()};
  }

  bool StartsWith(uint64_t e, std::string_view key) {
    if (!Walkable()) {
      return Value(e).starts_with(key);
    }
    size_t off = 0;
    bool same = true;
    WalkIds(e, [&](uint32_t id) {
      const auto token = _table->Token(id);
      const auto n = std::min(token.size(), key.size() - off);
      same = std::memcmp(token.data(), key.data() + off, n) == 0;
      off += n;
      return same && off < key.size();
    });
    return same && off == key.size();
  }

  bool Empty(uint64_t e) {
    if (_lengths.size() == _count) {
      return _lengths[e] == 0;
    }
    if (_indexed && !_all && _store != Store::Raw) {
      EnsureEnds();
      return _ends[e] == _ends[e + 1];
    }
    if (_paged_tokens && !_all) {
      EnsureTokenStarts();
      return _all_counts[e] == 0;
    }
    return Value(e).empty();
  }

  int Compare(uint64_t e, std::string_view key) {
    const auto walk = [&](uint64_t from, uint64_t to, auto&& token_at) {
      size_t off = 0;
      for (auto t = from; t < to; ++t) {
        const std::string_view token = token_at(t);
        const auto n = std::min(token.size(), key.size() - off);
        if (const int c = std::memcmp(token.data(), key.data() + off, n);
            c != 0) {
          return c;
        }
        if (n < token.size()) {
          return 1;
        }
        off += n;
      }
      return off < key.size() ? -1 : 0;
    };
    if (_indexed && !_all && _store == Store::OnPair) {
      EnsureEnds();
      const auto* stream = reinterpret_cast<const uint8_t*>(_encoded.data());
      return walk(_ends[e], _ends[e + 1], [&](uint64_t t) {
        return _table->Token(_table->CodeAt(stream, t));
      });
    }
    if (_paged_tokens && !_all) {
      EnsureTokenStarts();
      return walk(_token_firsts[e], _token_firsts[e] + _all_counts[e],
                  [&](uint64_t t) { return _table->Token(_all_ids[t]); });
    }
    std::string_view value;
    if (_indexed && !_all && _store == Store::Fsst) {
      EnsureEnds();
      const auto size = _ends[e + 1] - _ends[e];
      _scratch.resize(size * 8 + 16);
      value = {
        _scratch.data(),
        duckdb_fsst_decompress(
          _fsst_ptr, size,
          reinterpret_cast<const unsigned char*>(_encoded.data()) + _ends[e],
          _scratch.size(), reinterpret_cast<unsigned char*>(_scratch.data()))};
    } else {
      value = Value(e);
    }
    const auto n = std::min(value.size(), key.size());
    if (const int c = std::memcmp(value.data(), key.data(), n); c != 0) {
      return c;
    }
    return value.size() < key.size() ? -1 : value.size() > key.size() ? 1 : 0;
  }

  void DecodeInto(char* out, std::span<uint64_t> offsets) {
    if (_indexed && !_all && _store != Store::Raw) {
      EnsureEnds();
      const auto* stream = reinterpret_cast<const uint8_t*>(_encoded.data());
      if (_store == Store::OnPair) {
        _table->DecodeEntries(stream, _ends, out, offsets.data());
      } else {
        FsstOffsets(*_fsst_ptr, stream, _ends, offsets.data());
        if (offsets[_count] == _decoded_bytes) {
          duckdb_fsst_decompress(_fsst_ptr, _ends[_count] - _ends[0],
                                 stream + _ends[0], _decoded_bytes + 8,
                                 reinterpret_cast<unsigned char*>(out));
        }
      }
      if (offsets[_count] != _decoded_bytes) {
        throw std::runtime_error{"dictionary: decoded size mismatch"};
      }
      return;
    }
    if (_paged_tokens && !_all) {
      LoadTokens();
      DecodeTokens(out, offsets.data());
      return;
    }
    DecodeAll();
    std::memcpy(out, _base, _offsets[_count]);
    std::copy_n(_offsets.begin(), _count + 1, offsets.begin());
  }

  std::string_view Value(uint64_t code) {
    if (_paged_tokens && !_all) {
      return PagedEntry(code);
    }
    if (_store == Store::Rlz && !_all) {
      return _rlz.Get(code, _rlz_arena);
    }
    if (_indexed && !_all) {
      return Lookup(code);
    }
    if (_store == Store::Ref) {
      DecodeChunk(code / _chunk);
    } else if (!_all && (_store == Store::Fsst || _store == Store::OnPair)) {
      DecodeEntry(code);
    }
    return {_base + _offsets[code], _lengths[code]};
  }

  std::string_view Decoded(uint64_t code) const noexcept {
    return {_base + _offsets[code], _lengths[code]};
  }

  void Recycle() noexcept {
    if (_chunks.size() > 1) {
      std::swap(_chunks.front(), _chunks.back());
      _chunks.resize(1);
    }
    _used = 0;
    _rlz_arena.Clear();
  }

  uint64_t RowCost() const noexcept {
    if (_store == Store::Rlz) {
      return _rlz.Packed() ? 300 : 1200;
    }
    return _paged_tokens ? 2000 : 45;
  }

  bool Subsettable() const noexcept {
    return _indexed && !_all &&
           (_store == Store::OnPair || _store == Store::Fsst);
  }

  void Subset(std::span<const uint64_t> codes,
              std::span<std::string_view> out) {
    if (_ends.empty()) {
      _ends.resize(_count + 1);
      DecodeOffsets(_encoded_leaf, _ends);
    }
    const auto capacity =
      _decoded_bytes + irs::codecs::text::onpair::kMaxToken + 8;
    if (_subset_capacity < capacity) {
      _subset.reset(new char[capacity]);
      _subset_capacity = capacity;
    }
    _marks.assign(_count, 0);
    for (const auto c : codes) {
      _marks[c] = 1;
    }
    _views.resize(_count);
    const auto* stream = reinterpret_cast<const uint8_t*>(_encoded.data());
    uint64_t off = 0;
    for (uint64_t c = 0; c < _count; ++c) {
      if (_marks[c] == 0) {
        continue;
      }
      auto* at = _subset.get() + off;
      uint64_t n;
      if (_store == Store::OnPair) {
        std::array<uint64_t, 2> ends;
        _table->DecodeEntries(stream, std::span{_ends}.subspan(c, 2), at,
                              ends.data());
        n = ends[1];
      } else {
        n = duckdb_fsst_decompress(_fsst_ptr, _ends[c + 1] - _ends[c],
                                   stream + _ends[c], capacity - off,
                                   reinterpret_cast<unsigned char*>(at));
      }
      _views[c] = {at, n};
      off += n;
    }
    for (size_t i = 0; i < codes.size(); ++i) {
      out[i] = _views[codes[i]];
    }
  }

 private:
  std::string_view PagedEntry(uint64_t code) {
    const auto g = code / kEntryPage;
    const auto j = static_cast<size_t>(code % kEntryPage);
    const auto counts = _token_counts.Prefix(g, j + 1);
    auto start = _token_starts[g];
    for (size_t x = 0; x < j; ++x) {
      start += counts[x];
    }
    const auto n = counts[j];
    _ids.clear();
    for (auto t = start; t < start + n;) {
      const auto at = static_cast<size_t>(t % kTokenPage);
      const auto want =
        static_cast<size_t>(std::min<uint64_t>(start + n - t, kTokenPage - at));
      const auto window = _latents.Prefix(t / kTokenPage, at + want);
      _ids.insert(_ids.end(), window.begin() + static_cast<ptrdiff_t>(at),
                  window.begin() + static_cast<ptrdiff_t>(at + want));
      t += want;
    }
    const auto capacity = n * irs::codecs::text::onpair::kMaxToken + 16;
    auto* out = Allocate(capacity);
    const auto size = _table->DecodeIds(_ids, out);
    _used -= capacity - size;
    return {out, size};
  }

  void EnsureEnds() {
    if (_ends.empty()) {
      _ends.resize(_count + 1);
      DecodeOffsets(_encoded_leaf, _ends);
    }
  }

  void EnsureTokenStarts() {
    LoadTokens();
    if (_token_firsts.empty()) {
      _token_firsts.resize(_count + 1);
      _token_firsts[0] = 0;
      for (size_t e = 0; e < _count; ++e) {
        _token_firsts[e + 1] = _token_firsts[e] + _all_counts[e];
      }
    }
  }

  void LoadTokens() {
    if (_tokens_loaded) {
      return;
    }
    _all_counts.resize(_count);
    DecodeLeaf(_counts_in, _all_counts);
    _all_ids.resize(_token_total);
    DecodeLeaf(_latents_in, _all_ids);
    _token_bytes = 0;
    for (const auto id : _all_ids) {
      if (id >= _table->Size()) {
        throw std::runtime_error{"onpair: token out of range"};
      }
      _token_bytes += _table->Length(id);
    }
    _tokens_loaded = true;
  }

  void DecodeTokens(char* out, uint64_t* offsets) {
    uint64_t off = 0;
    uint64_t t = 0;
    for (size_t e = 0; e < _count; ++e) {
      offsets[e] = off;
      off += _table->DecodeIds(std::span{_all_ids}.subspan(t, _all_counts[e]),
                               out + off);
      t += _all_counts[e];
    }
    offsets[_count] = off;
  }

  void DecodePagedTokens() {
    LoadTokens();
    _bytes.resize(_token_bytes + irs::codecs::text::onpair::kMaxToken);
    _offsets.resize(_count + 1);
    DecodeTokens(_bytes.data(), _offsets.data());
    _lengths.resize(_count);
    for (size_t e = 0; e < _count; ++e) {
      _lengths[e] = _offsets[e + 1] - _offsets[e];
    }
    _base = _bytes.data();
    _all = true;
  }

  // Frequency-ranked OnPair tokens behind an entropy leaf: decoded whole at
  // open (a size experiment; random access needs paged leaves).
  void DecodeRankedTokens(const uint8_t* p, uint64_t count) {
    const auto used = GetVarint(p);
    std::vector<uint64_t> order(used);
    p += DecodeLeaf(p, order);
    std::vector<uint64_t> counts(count);
    p += DecodeLeaf(p, counts);
    const auto total = GetVarint(p);
    std::vector<uint64_t> ranks(total);
    for (size_t i = 0; i < total; i += 65536) {
      p += DecodeLeaf(
        p, std::span{ranks}.subspan(i, std::min<size_t>(65536, total - i)));
    }
    std::string stream;
    BitWriter w{stream};
    for (const auto r : ranks) {
      w.Put(order[r], _table->Bits());
    }
    w.Finish();
    _bytes.resize(_offsets[count] + irs::codecs::text::onpair::kMaxToken);
    const auto n =
      _table->Decode(reinterpret_cast<const uint8_t*>(stream.data()), 0, total,
                     _bytes.data(), _bytes.size());
    if (n != _offsets[count]) {
      throw std::runtime_error{"onpair: short output"};
    }
    _bytes.resize(n);
    _base = _bytes.data();
    _all = true;
  }

  void DecodeOffsets(std::string_view blob, std::span<uint64_t> out) {
    DecodeInts(_offset_scratch, reinterpret_cast<const uint8_t*>(blob.data()),
               {reinterpret_cast<int64_t*>(out.data()), out.size()});
  }

  // Indexed layout: one entry without touching the others. Decoded bytes go
  // to an arena that lives as long as the reader.
  std::string_view Lookup(uint64_t code) {
    if (!_ends.empty() && _store != Store::Raw) {
      return DecodeAt(_ends[code], _ends[code + 1] - _ends[code]);
    }
    if (!_cursor_open) {
      const auto leaf = _store == Store::Raw ? _offsets_leaf : _encoded_leaf;
      _cursor.Open(reinterpret_cast<const uint8_t*>(leaf.data()), _count + 1);
      _cursor_open = true;
    }
    const auto [o0, o1] = _cursor.Pair(code);
    if (_store == Store::Raw) {
      return {_raw + o0, o1 - o0};
    }
    return DecodeAt(o0, o1 - o0);
  }

  // One encoded entry (FSST bytes or OnPair tokens) into the arena; the
  // decoder gives its length.
  std::string_view DecodeAt(uint64_t from, uint64_t size) {
    constexpr uint64_t kSlack = irs::codecs::text::onpair::kMaxToken + 8;
    const auto capacity = size * irs::codecs::text::onpair::kMaxToken + kSlack;
    auto* out = Allocate(capacity);
    uint64_t n;
    if (_store == Store::Fsst) {
      n = duckdb_fsst_decompress(
        _fsst_ptr, size,
        reinterpret_cast<const unsigned char*>(_encoded.data() + from),
        capacity, reinterpret_cast<unsigned char*>(out));
    } else if (_table->Bits() == 16) {
      const std::array<uint64_t, 2> ends{from, from + size};
      std::array<uint64_t, 2> offsets;
      _table->DecodeEntries(reinterpret_cast<const uint8_t*>(_encoded.data()),
                            ends, out, offsets.data());
      n = offsets[1];
    } else {
      n = _table->Decode(reinterpret_cast<const uint8_t*>(_encoded.data()),
                         from, size, out, capacity);
    }
    if (n + kSlack > capacity) {
      throw std::runtime_error{"dictionary entry: output overflow"};
    }
    _used -= capacity - n;
    return {out, n};
  }

  char* Allocate(size_t n) {
    if (_chunks.empty() || _used + n > kArenaChunk) {
      _chunks.push_back(std::make_unique<char[]>(std::max(n, kArenaChunk)));
      _used = 0;
    }
    auto* at = _chunks.back().get() + _used;
    _used += n;
    return at;
  }

  // Indexed layout, whole dictionary: what a scan in dictionary form needs.
  void Materialize() {
    _offsets.resize(_count + 1);
    _lengths.resize(_count);
    if (_store == Store::Raw) {
      DecodeOffsets(_offsets_leaf, _offsets);
      for (size_t i = 0; i < _count; ++i) {
        _lengths[i] = _offsets[i + 1] - _offsets[i];
      }
      _all = true;
      return;
    }
    std::vector<uint64_t> encoded(_count + 1);
    DecodeOffsets(_encoded_leaf, encoded);
    _bytes.resize(_decoded_bytes + irs::codecs::text::onpair::kMaxToken + 8);
    if (_store == Store::OnPair) {
      _table->DecodeEntries(reinterpret_cast<const uint8_t*>(_encoded.data()),
                            encoded, _bytes.data(), _offsets.data());
    } else {
      uint64_t off = 0;
      _offsets[0] = 0;
      for (size_t i = 0; i < _count; ++i) {
        off += duckdb_fsst_decompress(
          _fsst_ptr, encoded[i + 1] - encoded[i],
          reinterpret_cast<const unsigned char*>(_encoded.data() + encoded[i]),
          _bytes.size() - off,
          reinterpret_cast<unsigned char*>(_bytes.data()) + off);
        _offsets[i + 1] = off;
      }
    }
    if (_offsets[_count] != _decoded_bytes) {
      throw std::runtime_error{"dictionary: decoded size mismatch"};
    }
    for (size_t i = 0; i < _count; ++i) {
      _lengths[i] = _offsets[i + 1] - _offsets[i];
    }
    _base = _bytes.data();
    _all = true;
  }

  void DecodeEntry(uint64_t code) {
    if (_ready[code]) {
      return;
    }
    const auto len = _lengths[code];
    _scratch.resize(len + irs::codecs::text::onpair::kMaxToken + 8);
    const auto from = _encoded_offsets[code];
    const auto size = _encoded_offsets[code + 1] - from;
    uint64_t n;
    if (_store == Store::Fsst) {
      if (_fsst_page != 0 && size != 0) {
        const auto page = _paged.PageSize();
        for (auto k = from / page; k <= (from + size - 1) / page; ++k) {
          if (!_page_ready[k]) {
            _paged.Page(k,
                        reinterpret_cast<uint8_t*>(_plain.data()) + k * page);
            _page_ready[k] = true;
          }
        }
      }
      n = duckdb_fsst_decompress(
        _fsst_ptr, size,
        reinterpret_cast<const unsigned char*>(_encoded.data() + from),
        _scratch.size(), reinterpret_cast<unsigned char*>(_scratch.data()));
    } else {
      n = _table->Decode(reinterpret_cast<const uint8_t*>(_encoded.data()),
                         from, size, _scratch.data(), _scratch.size());
    }
    if (n != len) {
      throw std::runtime_error{"dictionary entry: short output"};
    }
    std::memcpy(_bytes.data() + _offsets[code], _scratch.data(), len);
    _ready[code] = true;
  }

  void DecodeChunk(size_t c) {
    if (_decoded[c]) {
      return;
    }
    const auto first = c * _chunk;
    const auto last = std::min<size_t>(_lengths.size(), first + _chunk);
    const auto size = _offsets[last] - _offsets[first];
    CheckZstd(ZSTD_DCtx_refDDict(_dctx, _ddict), "zstd ddict");
    const auto n =
      ZSTD_decompressDCtx(_dctx, _bytes.data() + _offsets[first], size,
                          _frames.data() + _frame_offsets[c],
                          _frame_offsets[c + 1] - _frame_offsets[c]);
    CheckZstd(n, "zstd chunk decompress");
    _decoded[c] = true;
  }

  static constexpr size_t kArenaChunk = 64 << 10;

  Store _store;
  uint64_t _count = 0;
  bool _indexed = false;
  uint64_t _decoded_bytes = 0;
  IntReader _cursor;
  IntScratch _offset_scratch;
  bool _cursor_open = false;
  bool _paged_tokens = false;
  std::vector<uint64_t> _token_starts;
  const uint8_t* _counts_in = nullptr;
  LeafCursor _token_counts;
  uint64_t _token_total = 0;
  const uint8_t* _latents_in = nullptr;
  LeafCursor _latents;
  bool _tokens_loaded = false;
  uint64_t _token_bytes = 0;
  std::vector<uint64_t> _all_counts;
  std::vector<uint64_t> _all_ids;
  ScratchVector<uint64_t> _token_firsts;
  std::vector<uint64_t> _ids;
  ScratchVector<uint64_t> _ends;
  std::unique_ptr<char[]> _subset;
  uint64_t _subset_capacity = 0;
  std::vector<uint8_t> _marks;
  std::vector<std::string_view> _views;
  std::string_view _offsets_leaf;
  std::string_view _encoded_leaf;
  const char* _raw = nullptr;
  std::vector<std::unique_ptr<char[]>> _chunks;
  size_t _used = 0;
  uint64_t _chunk = 1;
  std::vector<uint64_t> _lengths;
  std::vector<uint64_t> _offsets;
  std::string _bytes;
  std::string _ref;
  const char* _base = nullptr;
  duckdb_fsst_decoder_t _fsst{};
  duckdb_fsst_decoder_t* _fsst_ptr = &_fsst;
  uint64_t _fsst_page = 0;
  PagedBytes _paged;
  std::string _plain;
  std::vector<bool> _page_ready;
  irs::codecs::text::onpair::Table _onpair;
  const irs::codecs::text::onpair::Table* _table = &_onpair;
  RlzReader _rlz;
  Arena _rlz_arena;
  std::string_view _encoded;
  std::vector<uint64_t> _encoded_offsets;
  std::vector<bool> _ready;
  std::string _scratch;
  bool _all = false;
  std::string_view _frames;
  std::vector<uint64_t> _frame_offsets;
  std::vector<bool> _decoded;
  ZSTD_DDict* _ddict = nullptr;
  ZSTD_DCtx* _dctx = nullptr;
};

ByteCoder CoderOf(Leaf leaf) {
  switch (leaf) {
    case Leaf::Bitpack:
    case Leaf::Patched:
      return ByteCoder::Raw;
    case Leaf::BinsHuf:
      return ByteCoder::Huf;
    case Leaf::BinsFse:
      return ByteCoder::Fse;
  }
  return ByteCoder::Raw;
}

std::vector<uint8_t> MtfSymbols(const Config& c,
                                std::span<const uint32_t> codes,
                                uint64_t next_new,
                                std::vector<uint64_t>& literals) {
  std::vector<uint64_t> cache;
  std::vector<uint8_t> symbols(codes.size());
  auto expected = next_new;
  for (size_t i = 0; i < codes.size(); ++i) {
    const uint64_t code = codes[i];
    const auto it = absl::c_find(cache, code);
    if (it != cache.end()) {
      symbols[i] = static_cast<uint8_t>(it - cache.begin());
      cache.erase(it);
    } else {
      if (!c.sorted && code == expected) {
        symbols[i] = c.cache;
        ++expected;
      } else {
        symbols[i] = c.cache + 1;
        literals.push_back(code);
      }
      if (cache.size() == c.cache) {
        cache.pop_back();
      }
    }
    cache.insert(cache.begin(), code);
  }
  return symbols;
}

// MtfRuns: the Mtf symbols with rank 0 (the previous row's code) taken out
// as runs: [next new code varint] [cache size u8] [trailing run varint]
// [other symbol count varint] [run before every other symbol leaf] [other
// symbols, Huffman] [literal codes leaf].
void EncodeMtfRuns(const Config& c, std::span<const uint32_t> codes,
                   uint64_t next_new, std::string& out) {
  PutVarint(out, next_new);
  out.push_back(static_cast<char>(c.cache));
  std::vector<uint64_t> literals;
  const auto symbols = MtfSymbols(c, codes, next_new, literals);
  std::vector<uint64_t> runs;
  std::vector<uint8_t> others;
  uint64_t run = 0;
  for (const auto s : symbols) {
    if (s == 0) {
      ++run;
    } else {
      runs.push_back(run);
      others.push_back(s);
      run = 0;
    }
  }
  PutVarint(out, run);
  PutVarint(out, others.size());
  EncodeLeaf(c.leaf, runs, out);
  for (size_t i = 0; i < others.size(); i += 65536) {
    const auto n = std::min<size_t>(65536, others.size() - i);
    EncodeBytes(ByteCoder::Huf, std::span{others}.subspan(i, n), out);
  }
  EncodeLeaf(c.leaf, literals, out);
}

void DecodeMtfRuns(const uint8_t* p, std::span<uint64_t> codes,
                   std::vector<uint64_t>& scratch) {
  auto next = GetVarint(p);
  const auto size = *p++;
  const auto trailing = GetVarint(p);
  const auto tokens = GetVarint(p);
  static thread_local std::vector<uint64_t> runs;
  static thread_local std::vector<uint8_t> others;
  runs.resize(tokens);
  p += DecodeLeaf(p, runs);
  others.resize(tokens);
  for (size_t i = 0; i < tokens; i += 65536) {
    const auto n = std::min<size_t>(65536, tokens - i);
    p += DecodeBytes(p, std::span{others}.subspan(i, n));
  }
  uint64_t literal_count = 0;
  for (const auto s : others) {
    literal_count += s == size + 1;
  }
  scratch.resize(literal_count);
  DecodeLeaf(p, scratch);
  scratch.push_back(0);
  size_t i = 0;
  size_t lit = 0;
  if (size == 4) {
    auto* out = codes.data();
    uint64_t c0 = 0;
    uint64_t c1 = 0;
    uint64_t c2 = 0;
    uint64_t c3 = 0;
    for (size_t t = 0; t < tokens; ++t) {
      const auto run = runs[t];
      out[i] = c0;
      out[i + 1] = c0;
      out[i + 2] = c0;
      out[i + 3] = c0;
      if (run > 4) [[unlikely]] {
        std::fill_n(out + i + 4, run - 4, c0);
      }
      i += run;
      const unsigned s = others[t];
      const bool fresh = s == 4;
      const bool literal = s == 5;
      const uint64_t hit = s == 1 ? c1 : (s == 2 ? c2 : c3);
      const uint64_t code = fresh ? next : (literal ? scratch[lit] : hit);
      next += fresh;
      lit += literal;
      c3 = s >= 3 ? c2 : c3;
      c2 = s >= 2 ? c1 : c2;
      c1 = c0;
      c0 = code;
      out[i++] = code;
    }
    std::fill_n(out + i, trailing, c0);
    return;
  }
  std::array<uint64_t, 256> cache;
  cache.fill(0);
  for (size_t t = 0; t < tokens; ++t) {
    std::fill_n(codes.data() + i, runs[t], cache[0]);
    i += runs[t];
    const auto s = others[t];
    uint64_t code;
    size_t from;
    if (s < size) {
      code = cache[s];
      from = s;
    } else {
      code = s == size ? next++ : scratch[lit++];
      from = size - 1;
    }
    for (size_t j = from; j > 0; --j) {
      cache[j] = cache[j - 1];
    }
    cache[0] = code;
    codes[i++] = code;
  }
  std::fill_n(codes.data() + i, trailing, cache[0]);
}

// Mtf: [next new code varint] [cache size u8] [symbols bytes: rank in a
// move-to-front cache of the last distinct codes, then cache size = the next
// new code, cache size + 1 = a literal] [literal codes leaf].
void EncodeMtf(const Config& c, std::span<const uint32_t> codes,
               uint64_t next_new, std::string& out) {
  PutVarint(out, next_new);
  out.push_back(static_cast<char>(c.cache));
  std::vector<uint64_t> literals;
  const auto symbols = MtfSymbols(c, codes, next_new, literals);
  for (size_t i = 0; i < symbols.size(); i += 65536) {
    const auto n = std::min<size_t>(65536, symbols.size() - i);
    EncodeBytes(CoderOf(c.leaf), std::span{symbols}.subspan(i, n), out);
  }
  EncodeLeaf(c.leaf, literals, out);
}

void DecodeMtf(const uint8_t* p, std::span<uint64_t> codes,
               std::vector<uint64_t>& scratch) {
  auto next = GetVarint(p);
  const auto size = *p++;
  static thread_local std::vector<uint8_t> symbols;
  symbols.resize(codes.size());
  for (size_t i = 0; i < codes.size(); i += 65536) {
    const auto n = std::min<size_t>(65536, codes.size() - i);
    p += DecodeBytes(p, std::span{symbols}.subspan(i, n));
  }
  uint64_t literal_count = 0;
  for (const auto s : symbols) {
    literal_count += s == size + 1;
  }
  scratch.resize(literal_count);
  DecodeLeaf(p, scratch);
  std::array<uint64_t, 256> cache;
  cache.fill(0);
  size_t lit = 0;
  for (size_t i = 0; i < codes.size(); ++i) {
    const auto s = symbols[i];
    uint64_t code;
    size_t from;
    if (s < size) {
      code = cache[s];
      from = s;
    } else {
      code = s == size ? next++ : scratch[lit++];
      from = size - 1;
    }
    for (size_t j = from; j > 0; --j) {
      cache[j] = cache[j - 1];
    }
    cache[0] = code;
    codes[i] = code;
  }
}

// Codes of one block: [model u8] then Leaf: the codes leaf; Recency:
// [next new code varint] [kinds leaf: 0 new, 1 literal, d + 1 repeat of the
// row d back] [literal codes leaf]; Mtf: see EncodeMtf; Identity: [first
// code varint], every row a new code. Auto stores the model it picks: Identity
// when it fits, else bit packing within 5% of the smallest, else Huffman bins
// within 3%, else the smallest of Huffman bins and MtfRuns.
std::string_view EncodeCodes(const Config& c, std::span<const uint32_t> codes,
                             uint64_t next_new, std::string& out,
                             AutoScratch* ints_scratch = nullptr,
                             std::vector<int64_t>* wide = nullptr) {
  if (c.codes == Codes::SpeedAuto || c.codes == Codes::SpeedInts ||
      c.codes == Codes::SizeInts) {
    BitpackSizer positions;
    BitpackSizer repeated;
    uint64_t repeats = 0;
    auto expected = next_new;
    bool fits = !c.sorted;
    for (size_t i = 0; fits && i < codes.size(); ++i) {
      if (codes[i] == expected) {
        ++expected;
      } else if (codes[i] < expected) {
        positions.Add(i);
        repeated.Add(codes[i]);
        ++repeats;
      } else {
        fits = false;
      }
    }
    if (fits && repeats == 0) {
      out.push_back(static_cast<char>(Codes::Identity));
      PutVarint(out, next_new);
      return "identity";
    }
    const auto varint = [](uint64_t v) {
      return v < 0x80 ? size_t{1} : (std::bit_width(v) + 6) / 7;
    };
    auto rep_size = std::numeric_limits<size_t>::max();
    if (fits) {
      rep_size = 1 + varint(next_new) + varint(repeats) + positions.Bytes() +
                 repeated.Bytes();
    }
    static thread_local std::string ints_name;
    if (c.codes == Codes::SpeedInts || c.codes == Codes::SizeInts) {
      const auto at = out.size();
      out.push_back(static_cast<char>(Codes::Ints));
      AutoScratch local;
      auto& scratch = ints_scratch != nullptr ? *ints_scratch : local;
      scratch.plans.clear();
      std::vector<int64_t> local_wide;
      auto& values = wide != nullptr ? *wide : local_wide;
      values.assign(codes.begin(), codes.end());
      AutoChoice choice;
      EncodeIntsAuto(values,
                     c.codes == Codes::SpeedInts ? kSpeedInts : kSizeInts,
                     scratch, out, &choice);
      if (out.size() - at < rep_size) {
        ints_name = "ints:" + choice.name;
        return ints_name;
      }
      out.resize(at);
    } else {
      BitpackSizer all;
      for (const auto code : codes) {
        all.Add(code);
      }
      if (rep_size >= 1 + all.Bytes()) {
        out.push_back(static_cast<char>(Codes::Leaf));
        EncodeLeaf(Leaf::Bitpack,
                   std::vector<uint64_t>{codes.begin(), codes.end()}, out);
        return "bp";
      }
    }
    std::vector<uint64_t> where;
    std::vector<uint64_t> which;
    where.reserve(repeats);
    which.reserve(repeats);
    expected = next_new;
    for (size_t i = 0; i < codes.size(); ++i) {
      if (codes[i] == expected) {
        ++expected;
      } else {
        where.push_back(i);
        which.push_back(codes[i]);
      }
    }
    out.push_back(static_cast<char>(Codes::Repeats));
    PutVarint(out, next_new);
    PutVarint(out, repeats);
    EncodeLeaf(Leaf::Bitpack, where, out);
    EncodeLeaf(Leaf::Bitpack, which, out);
    return "repeats";
  }
  if (c.codes == Codes::Auto) {
    bool identity = !c.sorted;
    for (size_t i = 0; identity && i < codes.size(); ++i) {
      identity = codes[i] == next_new + i;
    }
    if (identity) {
      out.push_back(static_cast<char>(Codes::Identity));
      PutVarint(out, next_new);
      return "identity";
    }
    auto leaf = c;
    leaf.codes = Codes::Leaf;
    leaf.leaf = Leaf::Bitpack;
    std::string bp;
    EncodeCodes(leaf, codes, next_new, bp);
    leaf.leaf = Leaf::BinsHuf;
    std::string huf;
    EncodeCodes(leaf, codes, next_new, huf);
    auto runs = c;
    runs.codes = Codes::MtfRuns;
    runs.leaf = Leaf::BinsHuf;
    std::string mtf;
    EncodeCodes(runs, codes, next_new, mtf);
    if (c.lambda >= 0) {
      const auto rows = static_cast<double>(codes.size());
      const std::array<std::pair<const std::string*, double>, 3> costs{
        std::pair{&bp, static_cast<double>(bp.size()) + c.lambda * 0.2 * rows},
        std::pair{&huf,
                  static_cast<double>(huf.size()) + c.lambda * 0.8 * rows},
        std::pair{&mtf,
                  static_cast<double>(mtf.size()) + c.lambda * 1.3 * rows}};
      const auto best = absl::c_min_element(
        costs,
        [](const auto& a, const auto& b) { return a.second < b.second; });
      out += *best->first;
      return best->first == &bp ? "bp" : best->first == &huf ? "huf" : "mtfr";
    }
    const auto smallest =
      static_cast<double>(std::min({bp.size(), huf.size(), mtf.size()}));
    if (static_cast<double>(bp.size()) <= smallest * 1.05) {
      out += bp;
      return "bp";
    }
    if (static_cast<double>(huf.size()) <= smallest * 1.03 ||
        huf.size() <= mtf.size()) {
      out += huf;
      return "huf";
    }
    out += mtf;
    return "mtfr";
  }
  out.push_back(static_cast<char>(c.codes));
  if (c.codes == Codes::Leaf) {
    std::vector<uint64_t> latents(codes.begin(), codes.end());
    EncodeLeaf(c.leaf, latents, out);
    return LeafName(c.leaf);
  }
  if (c.codes == Codes::Mtf) {
    EncodeMtf(c, codes, next_new, out);
    return "mtf";
  }
  if (c.codes == Codes::MtfRuns) {
    EncodeMtfRuns(c, codes, next_new, out);
    return "mtfr";
  }
  PutVarint(out, next_new);
  containers::FlatHashMap<uint32_t, uint32_t> last;
  std::vector<uint64_t> kinds(codes.size());
  std::vector<uint64_t> literals;
  auto expected = next_new;
  for (uint32_t i = 0; i < codes.size(); ++i) {
    const auto code = codes[i];
    const auto it = last.find(code);
    if (it != last.end() && i - it->second <= kWindow) {
      kinds[i] = i - it->second + 1;
    } else if (!c.sorted && code == expected) {
      kinds[i] = 0;
      ++expected;
    } else {
      kinds[i] = 1;
      literals.push_back(code);
    }
    last[code] = i;
  }
  EncodeLeaf(c.leaf, kinds, out);
  EncodeLeaf(c.leaf, literals, out);
  return "recency";
}

// `codes` must be followed by 4 writable slack entries.
void ReadCodes(const uint8_t* p, std::span<uint64_t> codes,
               std::vector<uint64_t>& scratch) {
  const auto model = static_cast<Codes>(*p++);
  if (model == Codes::Leaf) {
    DecodeLeaf(p, codes);
    return;
  }
  if (model == Codes::Mtf) {
    DecodeMtf(p, codes, scratch);
    return;
  }
  if (model == Codes::MtfRuns) {
    DecodeMtfRuns(p, codes, scratch);
    return;
  }
  if (model == Codes::Identity) {
    std::iota(codes.begin(), codes.end(), GetVarint(p));
    return;
  }
  if (model == Codes::Ints) {
    static thread_local IntScratch ints;
    DecodeInts(ints, p,
               {reinterpret_cast<int64_t*>(codes.data()), codes.size()});
    return;
  }
  if (model == Codes::Repeats) {
    auto next = GetVarint(p);
    const auto k = GetVarint(p);
    std::vector<uint64_t> positions(k);
    std::vector<uint64_t> repeated(k);
    p += DecodeLeaf(p, positions);
    DecodeLeaf(p, repeated);
    size_t at = 0;
    for (size_t i = 0; i < codes.size(); ++i) {
      if (at < k && positions[at] == i) {
        codes[i] = repeated[at++];
      } else {
        codes[i] = next++;
      }
    }
    return;
  }
  auto next = GetVarint(p);
  p += DecodeLeaf(p, codes);
  uint64_t literal_count = 0;
  for (const auto k : codes) {
    literal_count += k == 1;
  }
  scratch.resize(literal_count);
  DecodeLeaf(p, scratch);
  size_t lit = 0;
  for (size_t i = 0; i < codes.size(); ++i) {
    const auto k = codes[i];
    if (k == 0) {
      codes[i] = next++;
    } else if (k == 1) {
      codes[i] = scratch[lit++];
    } else {
      codes[i] = codes[i - (k - 1)];
    }
  }
}

using duckdb::idx_t;

constexpr uint64_t kSampleBytes = 16 << 20;
constexpr uint8_t kWideBits = 16;

Config TextConfig(duckdb::CompressionType type) noexcept {
  const bool size = type == duckdb::CompressionType::COMPRESSION_BEST_SIZE;
  return {.scope = Scope::RowGroup,
          .sorted = false,
          .store = Store::OnPair,
          .level = 0,
          .codes = size ? Codes::SizeInts : Codes::SpeedInts,
          .leaf = Leaf::BinsHuf,
          .lambda = 0,
          .indexed = !size,
          .onpair_bits = 16,
          .token_coding = size ? kPagedTokens : uint8_t{0}};
}

struct TextModel final : codecs::State {
  duckdb::CompressionType type = duckdb::CompressionType::COMPRESSION_AUTO;
  Store store = Store::OnPair;
  irs::codecs::text::onpair::Codec codec;
  std::unique_ptr<duckdb_fsst_encoder_t, decltype(&duckdb_fsst_destroy)> fsst{
    nullptr, &duckdb_fsst_destroy};
  RlzReference ref;
  std::string exported;
  double bytes_per_raw = 1;
  uint8_t cap = kWideBits;
  uint8_t competitive = 0;

  Config Configure() const noexcept {
    auto config = TextConfig(type);
    if (store == Store::Fsst) {
      config.store = Store::Fsst;
      config.indexed = true;
      config.token_coding = 0;
    } else if (store == Store::Rlz) {
      config.store = Store::Rlz;
      config.indexed = false;
      config.token_coding = 0;
      config.rlz_entropy =
        type == duckdb::CompressionType::COMPRESSION_BEST_SIZE;
      config.rlz_chain = 8;
      config.rlz_deep = false;
      config.rlz_lazy = false;
      config.rlz_skip = 5;
    }
    return config;
  }

  void Encode(std::span<const std::string_view> values, std::string& out,
              DictionaryScratch* scratch = nullptr) {
    EncodeDictionary(Configure(), values, out,
                     store == Store::OnPair ? &codec : nullptr,
                     store == Store::Rlz ? &ref : nullptr,
                     store == Store::Fsst ? fsst.get() : nullptr, scratch);
  }
};

inline constexpr uint8_t kByOnPair = 1;
inline constexpr uint8_t kByFsst = 2;
inline constexpr uint8_t kByRlz = 4;

struct TextChoice final : codecs::State {
  uint8_t stores = 0;
  uint8_t cap = kWideBits;
  double bytes_per_raw = 1;
};

uint64_t ModelKey(const ColumnTuning& tuning,
                  duckdb::CompressionType type) noexcept {
  return tuning.field << 8 | static_cast<uint8_t>(type);
}

constexpr uint64_t kProbeBytes = 1 << 20;
constexpr uint8_t kNarrowBits = 12;
constexpr double kFsstSpeedSlack = 1.02;
constexpr double kDrift = 1.25;
constexpr uint64_t kDriftRaw = 64 << 10;
constexpr uint64_t kChoiceRaw = 1 << 20;
constexpr double kCompetitive = 1.5;
constexpr double kRlzGain = 0.85;
constexpr size_t kRlzProbeBytes = 256 << 10;
constexpr uint64_t kRlzSampleBytes = 4 << 20;
constexpr uint64_t kRlzMinLength = 32;
constexpr size_t kRlzReference = size_t{2} << 20;

struct TextSample {
  std::vector<duckdb::string_t> values;
  std::vector<std::string_view> probe;
  uint64_t raw = 0;
  uint64_t probe_raw = 0;
  uint64_t stride = 1;

  explicit TextSample(std::span<const duckdb::string_t* const> distinct) {
    uint64_t total = 0;
    for (const auto* v : distinct) {
      total += v->GetSize();
    }
    stride = std::max<uint64_t>(1, total / kSampleBytes);
    for (size_t i = 0; i < distinct.size(); i += stride) {
      const auto& value = *distinct[i];
      values.push_back(value);
      raw += value.GetSize();
      if (probe_raw < kProbeBytes) {
        probe.emplace_back(value.GetData(), value.GetSize());
        probe_raw += value.GetSize();
      }
    }
  }

  bool FitsRlz() const noexcept {
    return raw >= kRlzMinLength * values.size() && values.size() > probe.size();
  }
};

void TrainFsst(const TextSample& sample, TextModel& model) {
  const auto& values = sample.values;
  std::vector<size_t> lens(values.size());
  std::vector<unsigned char*> strs(values.size());
  for (size_t i = 0; i < values.size(); ++i) {
    lens[i] = values[i].GetSize();
    strs[i] =
      reinterpret_cast<unsigned char*>(const_cast<char*>(values[i].GetData()));
  }
  model.fsst.reset(
    duckdb_fsst_create(values.size(), lens.data(), strs.data(), 0));
}

void TrainRlz(const TextSample& sample, TextModel& model) {
  const auto& values = sample.values;
  std::vector<std::string_view> rest;
  rest.reserve(values.size() - sample.probe.size());
  const auto rest_stride =
    std::max<uint64_t>(1, (sample.raw - sample.probe_raw) / kRlzSampleBytes);
  for (size_t i = sample.probe.size(); i < values.size(); i += rest_stride) {
    rest.emplace_back(values[i].GetData(), values[i].GetSize());
  }
  RlzParams params;
  params.entropy =
    model.type != duckdb::CompressionType::COMPRESSION_BEST_SPEED;
  params.scale = static_cast<double>(sample.stride * rest_stride);
  params.select = RlzSelect::Sampled;
  params.reference = kRlzReference;
  model.store = Store::Rlz;
  model.Configure().Rlz(params);
  model.ref = BuildRlzReference(rest, params);
}

void ExportModel(TextModel& model) {
  model.exported.push_back(static_cast<char>(model.store));
  std::string table;
  switch (model.store) {
    case Store::Fsst:
      table.resize(FSST_MAXHEADER);
      table.resize(duckdb_fsst_export(
        model.fsst.get(), reinterpret_cast<unsigned char*>(table.data())));
      model.codec = {};
      model.ref = {};
      break;
    case Store::Rlz:
      model.ref.Export(table);
      model.fsst.reset();
      model.codec = {};
      break;
    default:
      model.codec.Export(table);
      model.codec.ReleaseTraining();
      model.fsst.reset();
      model.ref = {};
      break;
  }
  model.exported += table;
}

double SizeOf(const std::string& bytes) noexcept {
  return bytes.empty() ? std::numeric_limits<double>::infinity()
                       : static_cast<double>(bytes.size());
}

std::shared_ptr<TextModel> TrainModel(duckdb::CompressionType type,
                                      const TextSample& sample,
                                      const TextChoice* cached) {
  auto model = std::make_shared<TextModel>();
  model->type = type;
  const bool speed = type == duckdb::CompressionType::COMPRESSION_BEST_SPEED;
  const uint8_t allowed =
    kByOnPair | kByFsst | (!speed && sample.FitsRlz() ? kByRlz : 0);
  auto stores = cached == nullptr
                  ? allowed
                  : static_cast<uint8_t>(cached->stores & allowed);
  if (stores == 0) {
    stores = allowed;
    cached = nullptr;
  }
  if (cached != nullptr) {
    model->cap = cached->cap;
  }
  if (std::has_single_bit(stores)) {
    model->competitive = stores;
    model->bytes_per_raw = cached->bytes_per_raw;
    switch (stores) {
      case kByFsst:
        TrainFsst(sample, *model);
        model->store = Store::Fsst;
        break;
      case kByRlz:
        TrainRlz(sample, *model);
        break;
      default:
        model->codec.Train(sample.values, sample.raw, model->cap);
        model->store = Store::OnPair;
        break;
    }
    ExportModel(*model);
    return model;
  }
  const auto& probe = sample.probe;
  std::string by_onpair;
  std::string by_fsst;
  std::string by_rlz;
  if (stores & kByOnPair) {
    model->codec.Train(sample.values, sample.raw, model->cap);
    model->store = Store::OnPair;
    model->Encode(probe, by_onpair);
    if (cached == nullptr && speed && model->codec.Bits() > kNarrowBits) {
      irs::codecs::text::onpair::Codec narrow;
      narrow.Train(sample.values, sample.raw, kNarrowBits);
      std::swap(model->codec, narrow);
      std::string by_narrow;
      model->Encode(probe, by_narrow);
      if (by_narrow.size() < by_onpair.size()) {
        by_onpair = std::move(by_narrow);
        model->cap = kNarrowBits;
      } else {
        std::swap(model->codec, narrow);
      }
    }
  }
  if (stores & kByFsst) {
    TrainFsst(sample, *model);
    model->store = Store::Fsst;
    model->Encode(probe, by_fsst);
  }
  if (stores & kByRlz) {
    TrainRlz(sample, *model);
    size_t n = 0;
    uint64_t bytes = 0;
    while (n < probe.size() && bytes < kRlzProbeBytes) {
      bytes += probe[n++].size();
    }
    const auto head = std::span{probe}.first(n);
    model->Encode(head, by_rlz);
    if (n < probe.size()) {
      std::string onpair;
      std::string fsst;
      if (stores & kByOnPair) {
        model->store = Store::OnPair;
        model->Encode(head, onpair);
      }
      if (stores & kByFsst) {
        model->store = Store::Fsst;
        model->Encode(head, fsst);
      }
      const auto scale = std::min(SizeOf(by_onpair), SizeOf(by_fsst)) /
                         std::min(SizeOf(onpair), SizeOf(fsst));
      by_rlz.resize(static_cast<size_t>(
        std::ceil(static_cast<double>(by_rlz.size()) * scale)));
    }
  }
  const auto slack = speed ? kFsstSpeedSlack : 1.0;
  auto store =
    SizeOf(by_fsst) <= SizeOf(by_onpair) * slack ? Store::Fsst : Store::OnPair;
  const auto best = std::min(SizeOf(by_onpair), SizeOf(by_fsst));
  if (SizeOf(by_rlz) <= best * kRlzGain) {
    store = Store::Rlz;
  }
  const auto onpair_score = SizeOf(by_onpair);
  const auto fsst_score = SizeOf(by_fsst) / slack;
  const auto rlz_score = SizeOf(by_rlz) / kRlzGain;
  const auto winner =
    std::min({onpair_score, fsst_score, rlz_score}) * kCompetitive;
  model->competitive = static_cast<uint8_t>(
    (onpair_score <= winner ? kByOnPair : 0) |
    (fsst_score <= winner ? kByFsst : 0) | (rlz_score <= winner ? kByRlz : 0));
  model->store = store;
  ExportModel(*model);
  const auto chosen = store == Store::Fsst  ? by_fsst.size()
                      : store == Store::Rlz ? by_rlz.size()
                                            : by_onpair.size();
  model->bytes_per_raw =
    sample.probe_raw == 0
      ? 1.0
      : static_cast<double>(chosen) / static_cast<double>(sample.probe_raw);
  return model;
}

bool CompressText(const Codec& codec, ColumnDataCheckpointData& data) {
  auto* model = dynamic_cast<TextModel*>(data.tuning.model.get());
  if (model != nullptr && model->type != codec.type) {
    model = nullptr;
  }
  std::shared_ptr<codecs::State> local;
  auto& scratch = ScratchOf(data, local);
  const auto& input = data.Get<text::Values>();
  const auto rows = input.Rows();
  if (rows == 0) {
    return true;
  }
  auto* models = data.tuning.models;
  const auto key = ModelKey(data.tuning, codec.type);
  std::shared_ptr<codecs::State> choice;
  if (model == nullptr) {
    const TextSample sample{input.distinct};
    if (models != nullptr) {
      choice = models->Find(key);
    }
    auto trained = TrainModel(
      codec.type, sample,
      choice == nullptr ? nullptr : &utils::downCast<TextChoice>(*choice));
    if (choice == nullptr && models != nullptr && sample.raw >= kChoiceRaw) {
      auto made = std::make_shared<TextChoice>();
      made->stores = trained->competitive;
      made->cap = trained->cap;
      made->bytes_per_raw = trained->bytes_per_raw;
      choice = std::move(made);
      models->Keep(key, choice);
    }
    model = trained.get();
    data.tuning.model = std::move(trained);
  }
  bool stale = false;
  uint64_t raw = 0;
  const auto config = model->Configure();
  const auto target = static_cast<double>(data.params.segment_target);
  auto& dedup = scratch.dedup;
  auto& values = scratch.values;
  auto& codes = scratch.codes;
  auto& dictionary = scratch.dictionary;
  auto& bytes = scratch.bytes;
  values.clear();
  codes.clear();
  dedup.Begin(input.distinct.size());
  uint32_t empty = 0;
  duckdb::StatsWriter<duckdb::string_t> stats{data.type};
  double estimate = 0;
  bool full = false;
  const auto seal = [&] {
    dictionary.clear();
    bytes.clear();
    model->Encode(values, dictionary, &scratch.encode);
    stale =
      stale || (raw >= kDriftRaw &&
                static_cast<double>(dictionary.size()) >
                  model->bytes_per_raw * kDrift * static_cast<double>(raw));
    raw = 0;
    PutBlob(bytes, dictionary);
    EncodeCodes(config, codes, 0, bytes, &scratch.ints, &scratch.numbers);
    auto part = duckdb::BaseStatistics::CreateEmpty(data.type);
    stats.Merge(part);
    data.flush(codec, std::move(part), codes.size(), bytes, model->exported);
    dedup.Begin(input.distinct.size());
    empty = 0;
    values.clear();
    codes.clear();
    stats.Clear();
    estimate = 0;
    full = false;
  };
  for (size_t row = 0; row < rows; ++row) {
    const auto code = input.codes[row];
    const auto* value = code == 0 ? nullptr : input.distinct[code - 1];
    const auto size = value == nullptr ? 0 : value->GetSize();
    const auto next = static_cast<uint32_t>(values.size());
    bool fresh;
    if (size == 0) {
      fresh = empty == 0;
      empty = fresh ? next + 1 : empty;
      codes.push_back(empty - 1);
    } else {
      const auto local_code = dedup.Local(code, next);
      fresh = local_code.fresh;
      codes.push_back(local_code.local);
    }
    if (fresh) {
      values.emplace_back(size == 0 ? nullptr : value->GetData(), size);
      estimate += static_cast<double>(size) * model->bytes_per_raw;
      raw += size;
    }
    if (value == nullptr) {
      stats.SetHasNull();
    } else if (fresh || size == 0) {
      stats.Update(*value);
    } else {
      stats.UpdateRepeated(*value);
    }
    full = full || estimate + static_cast<double>(
                                codes.size() * std::bit_width(values.size())) /
                                8 >=
                     target;
    if (full && (codes.size() < irs::codecs::text::kVectorAlignedRows ||
                 (row + 1) % STANDARD_VECTOR_SIZE == 0)) {
      seal();
    }
  }
  if (!codes.empty()) {
    seal();
  }
  if (stale && choice != nullptr) {
    models->Drop(key, choice.get());
  }
  return true;
}

class Automaton {
 public:
  static constexpr size_t kMaxNeedle = 32;

  bool Matches(std::string_view needle, uint32_t tokens) const noexcept {
    return _tokens == tokens && _needle == needle;
  }

  void Reset(std::string_view needle, uint32_t tokens) {
    _needle = needle;
    _tokens = tokens;
    _fail.assign(needle.size(), 0);
    for (size_t i = 1, k = 0; i < needle.size(); ++i) {
      while (k > 0 && needle[i] != needle[k]) {
        k = _fail[k - 1];
      }
      if (needle[i] == needle[k]) {
        ++k;
      }
      _fail[i] = static_cast<uint8_t>(k);
    }
    _first.assign(tokens, kUnknown);
    _next.clear();
  }

  uint8_t Final() const noexcept {
    return static_cast<uint8_t>(_needle.size());
  }

  IRS_FORCE_INLINE uint8_t Step(uint8_t s, uint32_t id,
                                const irs::codecs::text::onpair::Table& table) {
    if (s == 0) [[likely]] {
      const auto v = _first[id];
      return v != kUnknown ? v : (_first[id] = Run(0, id, table));
    }
    if (_next.empty()) {
      _next.assign((_needle.size() - 1) * size_t{_tokens}, kUnknown);
    }
    auto& slot = _next[(size_t{s} - 1) * _tokens + id];
    return slot != kUnknown ? slot : (slot = Run(s, id, table));
  }

 private:
  static constexpr uint8_t kUnknown = 0xFF;

  uint8_t Run(size_t x, uint32_t id,
              const irs::codecs::text::onpair::Table& table) const {
    if (id >= table.Size()) {
      ThrowCorrupted("text", "token is out of range");
    }
    const auto m = _needle.size();
    for (const char c : table.Token(id)) {
      while (x > 0 && _needle[x] != c) {
        x = _fail[x - 1];
      }
      if (_needle[x] == c && ++x == m) {
        break;
      }
    }
    return static_cast<uint8_t>(x);
  }

  std::string _needle;
  uint32_t _tokens = 0;
  std::vector<uint8_t> _fail;
  std::vector<uint8_t> _first;
  std::vector<uint8_t> _next;
};

struct ModelScan final : SegmentScanState {
  Store store = Store::OnPair;
  irs::codecs::text::onpair::Table table;
  duckdb_fsst_decoder_t fsst{};
  RlzReference ref;

  const RlzReference* Rlz() const noexcept {
    return store == Store::Rlz ? &ref : nullptr;
  }
  mutable Automaton contains;
  mutable uint64_t last_part = std::numeric_limits<uint64_t>::max();
  mutable duckdb::buffer_ptr<duckdb::DictionaryEntry> last_dictionary;

  duckdb_fsst_decoder_t* Fsst() const noexcept {
    return store == Store::Fsst ? const_cast<duckdb_fsst_decoder_t*>(&fsst)
                                : nullptr;
  }
};

std::shared_ptr<const ModelScan> OpenModel(const ColumnSegment& segment) {
  auto* slot = segment.shared_state;
  if (slot && slot->decoded && slot->file_id == segment.cache_slot.file_id &&
      slot->offset == segment.shared_offset &&
      slot->size == segment.shared_size) {
    if (auto held = std::dynamic_pointer_cast<const ModelScan>(slot->decoded)) {
      return held;
    }
  }
  if (segment.shared_size == 0) {
    ThrowCorrupted("text", "segment has no model");
  }
  std::string copy;
  std::string_view bytes;
  if (const auto* stable =
        segment.ctx.TryReadStable(segment.shared_offset, segment.shared_size)) {
    bytes = {reinterpret_cast<const char*>(stable), segment.shared_size};
  } else {
    copy.resize(segment.shared_size);
    segment.ctx.Read(segment.shared_offset, duckdb::data_ptr_cast(copy.data()),
                     segment.shared_size);
    bytes = copy;
  }
  auto model = std::make_shared<ModelScan>();
  model->store = static_cast<Store>(bytes[0]);
  const auto table = bytes.substr(1);
  if (model->store == Store::Fsst) {
    const auto read = duckdb_fsst_import(
      &model->fsst, reinterpret_cast<const unsigned char*>(table.data()),
      table.size());
    if (read == 0 || read > table.size()) {
      ThrowCorrupted("text", "model is inconsistent");
    }
  } else if (model->store == Store::Rlz) {
    if (!model->ref.Open(table)) {
      ThrowCorrupted("text", "model is inconsistent");
    }
  } else if (model->store != Store::OnPair || !model->table.Open(table)) {
    ThrowCorrupted("text", "model is inconsistent");
  }
  if (slot) {
    *slot = {
      .file_id = segment.cache_slot.file_id,
      .offset = segment.shared_offset,
      .size = segment.shared_size,
      .decoded = model,
    };
  }
  return model;
}

class PartCodes {
 public:
  void Open(const uint8_t* in, uint64_t rows, uint64_t entries) noexcept {
    _in = in;
    _rows = rows;
    _entries = entries;
  }

  std::span<const uint64_t> All() {
    if (!_ready) {
      _all.resize(_rows + 4);
      ReadCodes(_in, std::span{_all}.first(_rows), _scratch);
      _all.resize(_rows);
      for (const auto code : _all) {
        if (code >= _entries) {
          ThrowCorrupted("text", "dictionary code is out of range");
        }
      }
      _ready = true;
    }
    return _all;
  }

  void Read(uint64_t begin, uint64_t count, duckdb::sel_t* out) {
    if (!_ready && _access == Access::Unknown) {
      Prepare();
    }
    if (_ready || _access == Access::Load) {
      const auto all = All();
      for (uint64_t i = 0; i < count; ++i) {
        out[i] = static_cast<duckdb::sel_t>(all[begin + i]);
      }
      return;
    }
    uint64_t top = 0;
    switch (_access) {
      case Access::Identity:
        for (uint64_t i = 0; i < count; ++i) {
          out[i] = static_cast<duckdb::sel_t>(_first + begin + i);
        }
        top = _first + begin + count - 1;
        break;
      case Access::Leaf:
        _wide.resize(count);
        _leaf.Read(begin, {reinterpret_cast<uint64_t*>(_wide.data()), count});
        top = Narrow(count, out);
        break;
      case Access::Ints:
        _wide.resize(count);
        _ints.Read(begin, {_wide.data(), count});
        top = Narrow(count, out);
        break;
      case Access::Repeats: {
        auto k = static_cast<uint64_t>(absl::c_lower_bound(_positions, begin) -
                                       _positions.begin());
        for (uint64_t i = 0; i < count; ++i) {
          const auto row = begin + i;
          if (k < _positions.size() && _positions[k] == row) {
            out[i] = static_cast<duckdb::sel_t>(_repeated[k++]);
          } else {
            out[i] = static_cast<duckdb::sel_t>(_first + row - k);
          }
          top = std::max<uint64_t>(top, out[i]);
        }
        break;
      }
      case Access::Unknown:
      case Access::Load:
        break;
    }
    if (count != 0 && top >= _entries) {
      ThrowCorrupted("text", "dictionary code is out of range");
    }
  }

  uint64_t At(uint64_t row) {
    if (row >= _rows) {
      ThrowCorrupted("text", "row is out of range");
    }
    if (_ready) {
      return _all[row];
    }
    if (_access == Access::Unknown) {
      Prepare();
    }
    uint64_t code = 0;
    switch (_access) {
      case Access::Identity:
        code = _first + row;
        break;
      case Access::Leaf:
        code = _leaf.At(row);
        break;
      case Access::Repeats: {
        const auto it = absl::c_lower_bound(_positions, row);
        const auto before = static_cast<uint64_t>(it - _positions.begin());
        code = it != _positions.end() && *it == row ? _repeated[before]
                                                    : _first + row - before;
        break;
      }
      case Access::Ints:
        code = static_cast<uint64_t>(_ints.Get(row));
        break;
      case Access::Unknown:
      case Access::Load:
        return All()[row];
    }
    if (code >= _entries) {
      ThrowCorrupted("text", "dictionary code is out of range");
    }
    return code;
  }

 private:
  enum class Access : uint8_t {
    Unknown,
    Identity,
    Leaf,
    Repeats,
    Ints,
    Load,
  };

  uint64_t Narrow(uint64_t count, duckdb::sel_t* out) const noexcept {
    uint64_t top = 0;
    for (uint64_t i = 0; i < count; ++i) {
      const auto code = static_cast<uint64_t>(_wide[i]);
      top = std::max(top, code);
      out[i] = static_cast<duckdb::sel_t>(code);
    }
    return top;
  }

  void Prepare() {
    const auto* p = _in;
    switch (static_cast<Codes>(*p)) {
      case Codes::Identity:
        ++p;
        _first = GetVarint(p);
        _access = Access::Identity;
        return;
      case Codes::Leaf:
        if (static_cast<Leaf>(p[1]) != Leaf::Bitpack) {
          _access = Access::Load;
          return;
        }
        _leaf.Open(p + 1, 0);
        _access = Access::Leaf;
        return;
      case Codes::Repeats: {
        ++p;
        _first = GetVarint(p);
        const auto k = GetVarint(p);
        _positions.resize(k);
        _repeated.resize(k);
        p += DecodeLeaf(p, _positions);
        DecodeLeaf(p, _repeated);
        _access = Access::Repeats;
        return;
      }
      case Codes::Ints:
        _ints.Open(p + 1, _rows);
        _access = Access::Ints;
        return;
      default:
        _access = Access::Load;
        return;
    }
  }

  const uint8_t* _in = nullptr;
  uint64_t _rows = 0;
  uint64_t _entries = 0;
  bool _ready = false;
  Access _access = Access::Unknown;
  uint64_t _first = 0;
  LeafCursor _leaf;
  IntReader _ints;
  std::vector<uint64_t> _positions;
  std::vector<uint64_t> _repeated;
  std::vector<uint64_t> _all;
  std::vector<uint64_t> _scratch;
  ScratchVector<int64_t> _wide;
};

void MakeStrings(const char* heap, std::span<const uint64_t> offsets,
                 duckdb::string_t* out) noexcept {
  static_assert(sizeof(duckdb::string_t) == 16);
  constexpr uint32_t kInline = duckdb::string_t::INLINE_LENGTH;
  for (size_t e = 0; e + 1 < offsets.size(); ++e) {
    const char* p = heap + offsets[e];
    const auto len = static_cast<uint32_t>(offsets[e + 1] - offsets[e]);
    uint32_t head;
    uint64_t tail;
    std::memcpy(&head, p, sizeof(head));
    std::memcpy(&tail, p + sizeof(head), sizeof(tail));
    const bool inlined = len <= kInline;
    const auto head_bits = std::min<uint32_t>(len, 4) * 8;
    const auto tail_bits = (std::max<uint32_t>(len, 4) - 4) * 8;
    if (inlined) {
      head = head_bits >= 32 ? head : head & ((uint32_t{1} << head_bits) - 1);
      tail = tail_bits >= 64 ? tail : tail & ((uint64_t{1} << tail_bits) - 1);
    } else {
      tail = reinterpret_cast<uint64_t>(p);
    }
    const uint64_t word = len | (uint64_t{head} << 32);
    auto* at = reinterpret_cast<char*>(out + e);
    std::memcpy(at, &word, sizeof(word));
    std::memcpy(at + sizeof(word), &tail, sizeof(tail));
  }
}

struct TextScan final : SegmentScanState {
  explicit TextScan(const ColumnSegment& segment)
    : TextScan{segment, segment.Pin()} {}

  TextScan(const ColumnSegment& segment, duckdb::BufferHandle pinned)
    : handle{std::move(pinned)},
      model{OpenModel(segment)},
      type{segment.type},
      part{segment.cache_slot.file_offset},
      cache_slot{segment.cache_slot} {
    const uint8_t* p = handle.Ptr();
    dict.emplace(GetBlob(p), &model->table, model->Rlz(), model->Fsst());
    entries = dict->Size();
    codes.Open(p, segment.count, entries);
    if (model->last_part == part && model->last_dictionary) {
      dictionary = model->last_dictionary;
      values =
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(dictionary->data);
      full = true;
      return;
    }
    if (const auto cached = irs::codecs::text::CachedDictionary(cache_slot)) {
      Adopt(*cached);
    }
  }

  void Adopt(const DecodedDictionary& cached) {
    const auto& owner = cached.Dictionary();
    duckdb::Vector view{type, duckdb::FlatVector::GetDataMutable(owner->data),
                        entries};
    duckdb::StringVector::AddAuxiliaryData(
      view, duckdb::make_uniq<duckdb::VectorBufferHolder>(
              owner->data.GetBufferRef()));
    duckdb::StringVector::AddAuxiliaryData(
      view, duckdb::make_uniq<ImmutablePayloads>());
    dictionary = duckdb::make_buffer<duckdb::DictionaryEntry>(std::move(view));
    dictionary->id = owner->id;
    values =
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(dictionary->data);
    full = true;
  }

  void Admit(uint64_t heap_bytes) {
    if (!SecondTouch(cache_slot)) {
      return;
    }
    const auto bytes = heap_bytes + entries * sizeof(duckdb::string_t);
    if (irs::codecs::text::HasRoom(cache_slot, bytes)) {
      cache_slot.cache->Put(
        SegmentCacheKey<DecodedDictionary>(cache_slot.file_id,
                                           cache_slot.file_offset),
        duckdb::make_shared_ptr<DecodedDictionary>(dictionary, bytes));
    }
  }

  template<typename RowAt>
  void WriteRows(duckdb::Vector& result, idx_t count, RowAt&& row_at) {
    touched += count;
    if (!full && touched * 4 >= entries) {
      EnsureDictionary();
    }
    EnsureVector();
    if (!full && ready.empty()) {
      ready.assign(entries, 0);
    }
    irs::codecs::text::ReferenceOnce(heap_reference, dictionary->data, result);
    auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
    for (idx_t i = 0; i < count; ++i) {
      const auto [row, at] = row_at(i);
      const auto code = codes.At(row);
      EnsureEntry(code);
      out[at] = values[code];
    }
  }

  void EnsureVector() {
    if (dictionary) {
      return;
    }
    dictionary =
      duckdb::DictionaryVector::CreateReusableDictionary(type, entries);
    values =
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(dictionary->data);
    duckdb::StringVector::AddAuxiliaryData(
      dictionary->data, duckdb::make_uniq<ImmutablePayloads>());
  }

  void EnsureDictionary() {
    if (full) {
      return;
    }
    if (const auto cached = irs::codecs::text::CachedDictionary(cache_slot)) {
      Adopt(*cached);
      return;
    }
    EnsureVector();
    const auto capacity = dict->DecodeCapacity();
    auto* heap = duckdb::char_ptr_cast(
      duckdb::StringVector::GetStringAllocator(dictionary->data)
        .Allocate(capacity));
    offsets.resize(entries + 1);
    dict->DecodeInto(heap, offsets);
    MakeStrings(heap, offsets, values);
    full = true;
    model->last_part = part;
    model->last_dictionary = dictionary;
    Admit(capacity);
  }

  void EnsureEntry(uint64_t e) {
    if (full || ready[e] != 0) {
      return;
    }
    constexpr uint64_t kTail = 16;
    auto& heap = duckdb::StringVector::GetStringAllocator(dictionary->data);
    std::array<uint64_t, 2> bounds;
    if (dict->Ranged()) {
      const auto capacity = dict->RangeCapacity(e, 1);
      auto* out = duckdb::char_ptr_cast(heap.Allocate(capacity));
      dict->DecodeRange(e, 1, out, bounds.data());
      heap.ShrinkHead(capacity - std::min(capacity, bounds[1] + kTail));
      MakeStrings(out, bounds, values + e);
    } else {
      const auto value = dict->Value(e);
      auto* out = duckdb::char_ptr_cast(heap.Allocate(value.size() + kTail));
      std::memcpy(out, value.data(), value.size());
      std::memset(out + value.size(), 0, kTail);
      bounds = {0, value.size()};
      MakeStrings(out, bounds, values + e);
      if (++recycle == kRecycle) {
        dict->Recycle();
        recycle = 0;
      }
    }
    ready[e] = 1;
  }

  bool Resolve(const duckdb::Expression& expr, std::vector<uint8_t>& accept) {
    using duckdb::ExpressionClass;
    switch (expr.GetExpressionClass()) {
      case ExpressionClass::BOUND_FUNCTION: {
        if (duckdb::ExpressionFilter::GetOptionalDynamicFilterData(expr)) {
          return false;
        }
        if (const auto child =
              duckdb::ExpressionFilter::GetOptionalFilterChild(expr)) {
          return Resolve(*child, accept);
        }
        const auto& fn = expr.Cast<duckdb::BoundFunctionExpression>();
        if (const auto& name = fn.Function().GetName();
            name == "contains" || name == "prefix") {
          return ResolveMatch(fn, name == "prefix", accept);
        }
        auto comparison = fn.GetExpressionType();
        if (!duckdb::BoundComparisonExpression::IsComparison(comparison)) {
          return false;
        }
        const auto constant =
          duckdb::ExpressionFilter::TryGetColumnConstantComparison(fn,
                                                                   comparison);
        const auto* value =
          constant ? irs::codecs::text::StringConstant(*constant) : nullptr;
        if (value == nullptr) {
          return false;
        }
        accept.assign(entries, 0);
        if (value->IsNull()) {
          return true;
        }
        const std::string_view key = duckdb::StringValue::Get(*value);
        const auto holds = [&](int c) {
          switch (comparison) {
            case duckdb::ExpressionType::COMPARE_EQUAL:
              return c == 0;
            case duckdb::ExpressionType::COMPARE_NOTEQUAL:
              return c != 0;
            case duckdb::ExpressionType::COMPARE_LESSTHAN:
              return c < 0;
            case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
              return c <= 0;
            case duckdb::ExpressionType::COMPARE_GREATERTHAN:
              return c > 0;
            default:
              return c >= 0;
          }
        };
        switch (comparison) {
          case duckdb::ExpressionType::COMPARE_EQUAL:
          case duckdb::ExpressionType::COMPARE_NOTEQUAL:
          case duckdb::ExpressionType::COMPARE_LESSTHAN:
          case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
          case duckdb::ExpressionType::COMPARE_GREATERTHAN:
          case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
            break;
          default:
            return false;
        }
        if (full) {
          for (uint64_t e = 0; e < entries; ++e) {
            accept[e] = holds(values[e].AsView().compare(key)) ? 1 : 0;
          }
          return true;
        }
        for (uint64_t e = 0; e < entries; ++e) {
          const int c =
            key.empty() ? (dict->Empty(e) ? 0 : 1) : dict->Compare(e, key);
          accept[e] = holds(c) ? 1 : 0;
        }
        return true;
      }
      case ExpressionClass::BOUND_OPERATOR: {
        const auto& op = expr.Cast<duckdb::BoundOperatorExpression>();
        const auto& children = op.GetChildren();
        if (op.GetExpressionType() == duckdb::ExpressionType::OPERATOR_NOT &&
            children.size() == 1) {
          if (!Resolve(*children[0], accept)) {
            return false;
          }
          for (auto& a : accept) {
            a ^= 1;
          }
          return true;
        }
        if (op.GetExpressionType() != duckdb::ExpressionType::COMPARE_IN ||
            children.size() > kInKeys + 1 ||
            !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(*children[0])) {
          return false;
        }
        std::vector<std::string_view> keys;
        for (size_t i = 1; i < children.size(); ++i) {
          if (children[i]->GetExpressionClass() !=
              ExpressionClass::BOUND_CONSTANT) {
            return false;
          }
          const auto* value = irs::codecs::text::StringConstant(
            children[i]->Cast<duckdb::BoundConstantExpression>());
          if (value == nullptr) {
            return false;
          }
          if (!value->IsNull()) {
            keys.push_back(duckdb::StringValue::Get(*value));
          }
        }
        accept.assign(entries, 0);
        for (uint64_t e = 0; e < entries; ++e) {
          for (const auto key : keys) {
            if (full ? values[e].AsView() == key
                     : (key.empty() && dict->Empty(e)) ||
                         (!key.empty() && dict->Compare(e, key) == 0)) {
              accept[e] = 1;
              break;
            }
          }
        }
        return true;
      }
      case ExpressionClass::BOUND_CONJUNCTION: {
        const auto& conjunction =
          expr.Cast<duckdb::BoundConjunctionExpression>();
        const bool all = conjunction.GetExpressionType() ==
                         duckdb::ExpressionType::CONJUNCTION_AND;
        const auto& children = conjunction.GetChildren();
        if (children.empty() || !Resolve(*children[0], accept)) {
          return false;
        }
        std::vector<uint8_t> next;
        for (size_t i = 1; i < children.size(); ++i) {
          if (!Resolve(*children[i], next)) {
            return false;
          }
          for (uint64_t e = 0; e < entries; ++e) {
            accept[e] = all ? (accept[e] & next[e]) : (accept[e] | next[e]);
          }
        }
        return true;
      }
      default:
        return false;
    }
  }

  bool ResolveMatch(const duckdb::BoundFunctionExpression& fn, bool prefix,
                    std::vector<uint8_t>& accept) {
    const auto& args = fn.GetChildren();
    if (args.size() != 2 ||
        !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(*args[0]) ||
        args[1]->GetExpressionClass() !=
          duckdb::ExpressionClass::BOUND_CONSTANT) {
      return false;
    }
    const auto* value = irs::codecs::text::StringConstant(
      args[1]->Cast<duckdb::BoundConstantExpression>());
    if (value == nullptr) {
      return false;
    }
    if (value->IsNull()) {
      accept.assign(entries, 0);
      return true;
    }
    const std::string_view key = duckdb::StringValue::Get(*value);
    if (key.empty()) {
      accept.assign(entries, 1);
      return true;
    }
    if (prefix) {
      accept.assign(entries, 0);
      for (uint64_t e = 0; e < entries; ++e) {
        accept[e] = (full ? values[e].AsView().starts_with(key)
                          : dict->StartsWith(e, key))
                      ? 1
                      : 0;
      }
      return true;
    }
    if (full || !dict->Walkable() || key.size() > Automaton::kMaxNeedle) {
      return false;
    }
    if (SecondTouch(cache_slot) &&
        irs::codecs::text::HasRoom(
          cache_slot,
          dict->DecodeCapacity() + entries * sizeof(duckdb::string_t))) {
      return false;
    }
    const auto& tokens = dict->Tokens();
    auto& automaton = model->contains;
    constexpr uint32_t kCodes = uint32_t{1} << 16;
    if (!automaton.Matches(key, kCodes)) {
      automaton.Reset(key, kCodes);
    }
    const auto final = automaton.Final();
    const auto runs = dict->Runs();
    accept.assign(entries, 0);
    const auto* firsts = runs.firsts;
    const auto walk = [&](auto&& id_at) IRS_FORCE_INLINE {
      uint64_t e = 0;
      const auto end = firsts[entries];
      for (auto t = firsts[0]; t < end; ++t) {
        if (automaton.Step(0, id_at(t), tokens) == 0) [[likely]] {
          continue;
        }
        while (firsts[e + 1] <= t) {
          ++e;
        }
        const auto stop = firsts[e + 1];
        uint8_t s = 0;
        auto u = t;
        for (; u < stop; ++u) {
          s = automaton.Step(s, id_at(u), tokens);
          if (s == final || s == 0) {
            break;
          }
        }
        if (s == final) {
          accept[e] = 1;
          t = stop - 1;
        } else {
          t = std::min(u, stop - 1);
        }
      }
    };
    if (runs.ids != nullptr) {
      walk([&](uint64_t t) { return static_cast<uint32_t>(runs.ids[t]); });
    } else if (tokens.Bits() == 16) {
      walk([&](uint64_t t) {
        uint16_t code;
        std::memcpy(&code, runs.stream + 2 * t, sizeof(code));
        return uint32_t{code};
      });
    } else {
      const unsigned bits = tokens.Bits();
      const uint32_t mask = (uint32_t{1} << bits) - 1;
      walk([&](uint64_t t) {
        const auto bit = t * bits;
        uint32_t word;
        std::memcpy(&word, runs.stream + bit / 8, sizeof(word));
        return (word >> (bit % 8)) & mask;
      });
    }
    return true;
  }

  void Judge(const duckdb::TableFilter& filter,
             duckdb::TableFilterState& filter_state, bool dense) {
    if (std::vector<uint8_t> accept;
        Resolve(*filter.Cast<duckdb::ExpressionFilter>().expr, accept)) {
      std::vector<uint32_t> accepted;
      for (uint64_t e = 0; e < entries; ++e) {
        if (accept[e] != 0) {
          accepted.push_back(static_cast<uint32_t>(e));
        }
      }
      accepted.push_back(0);
      duckdb::SelectionVector list{accepted.data(), accepted.size()};
      verdicts.Accept(list, accepted.size() - 1,
                      static_cast<uint32_t>(entries));
      return;
    }
    if (full || dense || entries < irs::codecs::text::kLazyFilterEntries) {
      FilterEveryEntry(filter_state);
      return;
    }
    verdicts.Defer(static_cast<uint32_t>(entries));
  }

  void FilterEveryEntry(duckdb::TableFilterState& filter_state) {
    EnsureDictionary();
    duckdb::SelectionVector picked;
    idx_t approved = entries;
    duckdb::ColumnSegment::FilterSelection(picked, dictionary->data,
                                           filter_state, entries, approved);
    verdicts.Accept(picked, approved, static_cast<uint32_t>(entries));
  }

  void FilterTouchedEntries(const duckdb::SelectionVector& codes,
                            duckdb::SelectionVector& rows, idx_t& count,
                            duckdb::TableFilterState& filter_state) {
    if (const auto pending = verdicts.Unfiltered(codes, rows, count);
        !pending.empty()) {
      EnsureVector();
      if (!full && ready.empty()) {
        ready.assign(entries, 0);
      }
      duckdb::Vector candidates{type, pending.size()};
      auto* out =
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(candidates);
      for (size_t i = 0; i < pending.size(); ++i) {
        EnsureEntry(pending[i]);
        out[i] = values[pending[i]];
      }
      duckdb::SelectionVector kept;
      idx_t kept_count = pending.size();
      duckdb::ColumnSegment::FilterSelection(kept, candidates, filter_state,
                                             pending.size(), kept_count);
      verdicts.AcceptPending(kept, kept_count);
    }
    count = verdicts.KeepAccepted(codes, rows, count);
    if (verdicts.MostlyFiltered(static_cast<uint32_t>(entries))) {
      FilterEveryEntry(filter_state);
    }
  }

  void ScanFiltered(duckdb::Vector& result,
                    const duckdb::SelectionVector& codes, idx_t count,
                    const duckdb::SelectionVector& rows, idx_t row_count) {
    EnsureVector();
    if (!full && ready.empty()) {
      ready.assign(entries, 0);
    }
    for (idx_t i = 0; i < row_count; ++i) {
      EnsureEntry(codes.get_index(rows.get_index(i)));
    }
    irs::codecs::text::ReferenceOnce(heap_reference, dictionary->data, result);
    auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
    auto& validity = duckdb::FlatVector::ValidityMutable(result);
    validity.SetAllInvalid(count);
    for (idx_t i = 0; i < row_count; ++i) {
      const auto row = rows.get_index(i);
      out[row] = values[codes.get_index(row)];
      validity.SetValid(row);
    }
  }

  duckdb::SelectionVector& CodeSel(idx_t count) {
    if (!code_sel || code_sel_size < count) {
      code_sel_size = std::max<idx_t>(count, STANDARD_VECTOR_SIZE);
      code_sel = duckdb::make_buffer<duckdb::SelectionVector>(code_sel_size);
    }
    return *code_sel;
  }

  const duckdb::SelectionVector& Codes(idx_t start, idx_t count) {
    auto& sel = CodeSel(count);
    codes.Read(start, count, sel.data());
    return sel;
  }

  const duckdb::SelectionVector& Codes(idx_t start, idx_t span,
                                       const duckdb::SelectionVector& rows,
                                       idx_t count) {
    auto& sel = CodeSel(span);
    auto* out = sel.data();
    codes.Read(start, span, out);
    for (idx_t i = 0; i < count; ++i) {
      out[i] = out[rows.get_index(i)];
    }
    return sel;
  }

  void WriteCodes(duckdb::Vector& result, idx_t result_offset,
                  const duckdb::SelectionVector& sel, idx_t count) {
    if (!full) {
      EnsureVector();
      if (ready.empty()) {
        ready.assign(entries, 0);
      }
      touched += count;
      for (idx_t i = 0; i < count; ++i) {
        EnsureEntry(sel.get_index(i));
      }
    }
    irs::codecs::text::ReferenceOnce(heap_reference, dictionary->data, result);
    auto writer = duckdb::FlatVector::Writer<duckdb::string_t>(result, count,
                                                               result_offset);
    for (idx_t i = 0; i < count; ++i) {
      writer.WriteStringRef(values[sel.get_index(i)]);
    }
  }

  duckdb::BufferHandle handle;
  std::shared_ptr<const ModelScan> model;
  duckdb::LogicalType type;
  uint64_t part = 0;
  ReadContext::CacheSlot cache_slot;
  std::optional<DictionaryReader> dict;
  uint64_t entries = 0;
  PartCodes codes;
  duckdb::buffer_ptr<duckdb::DictionaryEntry> dictionary;
  duckdb::string_t* values = nullptr;
  bool full = false;
  uint64_t touched = 0;
  uint32_t recycle = 0;
  ScratchVector<uint8_t> ready;
  ScratchVector<uint64_t> offsets;
  duckdb::buffer_ptr<duckdb::SelectionVector> code_sel;
  idx_t code_sel_size = 0;
  irs::codecs::text::HeapReference heap_reference;
  irs::codecs::text::FilterVerdicts verdicts;

  static constexpr size_t kInKeys = 16;
  static constexpr uint32_t kRecycle = 256;
};

std::unique_ptr<SegmentScanState> InitTextScan(const ColumnSegment& segment) {
  return std::make_unique<TextScan>(segment);
}

void ScanText(const ColumnSegment&, ColumnScanState& state, idx_t count,
              duckdb::Vector& result, idx_t result_offset,
              duckdb::ScanVectorType scan_type) {
  auto& s = state.scan_state->Cast<TextScan>();
  if (!s.full && (s.touched + count) * 4 < s.entries) {
    const auto& codes = s.Codes(state.GetPositionInSegment(), count);
    s.WriteCodes(result, result_offset, codes, count);
    return;
  }
  s.EnsureDictionary();
  const auto& sel = s.Codes(state.GetPositionInSegment(), count);
  if (scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR &&
      count == STANDARD_VECTOR_SIZE) {
    result.Dictionary(s.dictionary, sel, count);
    return;
  }
  s.WriteCodes(result, result_offset, sel, count);
}

void SelectText(const ColumnSegment&, ColumnScanState& state,
                idx_t vector_count, duckdb::Vector& result, idx_t result_offset,
                const duckdb::SelectionVector& sel, idx_t sel_count,
                duckdb::ScanVectorType scan_type) {
  auto& s = state.scan_state->Cast<TextScan>();
  const auto start = state.GetPositionInSegment();
  if (!s.full && sel_count * 4 < vector_count) {
    s.WriteRows(result, sel_count, [&](idx_t i) {
      return std::pair{start + sel.get_index(i), result_offset + i};
    });
    return;
  }
  s.EnsureDictionary();
  const auto& codes = s.Codes(start, vector_count, sel, sel_count);
  if (scan_type == duckdb::ScanVectorType::SCAN_FLAT_VECTOR) {
    s.WriteCodes(result, result_offset, codes, sel_count);
    return;
  }
  result.Dictionary(s.dictionary, codes, sel_count);
}

void FilterText(const ColumnSegment&, ColumnScanState& state,
                idx_t vector_count, duckdb::Vector& result,
                duckdb::SelectionVector& sel, idx_t& sel_count,
                const duckdb::TableFilter& filter,
                duckdb::TableFilterState& filter_state) {
  auto& s = state.scan_state->Cast<TextScan>();
  const bool dense = sel_count * 4 >= vector_count;
  if (s.verdicts.Empty()) {
    s.Judge(filter, filter_state, dense);
  } else if (s.verdicts.Lazy() && dense) {
    s.FilterEveryEntry(filter_state);
  }
  if (!s.verdicts.Lazy() && s.verdicts.Matches() == 0) {
    sel_count = 0;
    return;
  }
  const auto& codes = s.Codes(state.GetPositionInSegment(), vector_count);
  if (s.verdicts.Lazy()) {
    s.FilterTouchedEntries(codes, sel, sel_count, filter_state);
  } else if (s.verdicts.Matches() != s.entries) {
    sel_count = s.verdicts.KeepAccepted(codes, sel, sel_count);
  }
  if (state.values_unused) {
    duckdb::FlatVector::ValidityMutable(result).SetAllInvalid(vector_count);
    return;
  }
  if (s.full || (!s.verdicts.Lazy() && s.verdicts.Matches() * 4 >= s.entries)) {
    s.EnsureDictionary();
    result.Dictionary(s.dictionary, codes, vector_count);
    return;
  }
  s.ScanFiltered(result, codes, vector_count, sel, sel_count);
}

void FetchText(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t result_offset) {
  auto& fetch = state.GetOrCreateSegmentState<TextScan>(
    [&] { return std::make_unique<TextScan>(segment); });
  fetch.WriteRows(result, count, [&](idx_t i) {
    return std::pair{static_cast<uint64_t>(rows[i]),
                     result_offset + result_sel.get_index(i)};
  });
}

duckdb::InsertionOrderPreservingMap<std::string> TextInfo(
  const ColumnSegment& segment) {
  auto handle = segment.Pin();
  const uint8_t* p = handle.Ptr();
  const auto blob = GetBlob(p);
  const auto* d = reinterpret_cast<const uint8_t*>(blob.data());
  const auto store = static_cast<Store>(d[0]);
  const auto* q = d + 1;
  const auto entries = GetVarint(q);
  const auto layout = *q;
  duckdb::InsertionOrderPreservingMap<std::string> info;
  info["store"] = store == Store::OnPair ? "onpair"
                  : store == Store::Fsst ? "fsst"
                  : store == Store::Rlz  ? "rlz"
                                         : "other";
  info["layout"] = layout == 1 ? "indexed" : layout == 2 ? "paged" : "packed";
  info["entries"] = std::to_string(entries);
  const auto codes = static_cast<Codes>(*p);
  info["codes"] = codes == Codes::Identity  ? "identity"
                  : codes == Codes::Repeats ? "repeats"
                  : codes == Codes::Ints    ? "ints_" + DescribeInts(p + 1)
                  : codes == Codes::Leaf    ? "leaf"
                                            : "other";
  return info;
}

constexpr CompressionFunction kTextCompress{
  .compress = CompressText,
};

constexpr DecompressionFunction kTextDecompression{
  .init_scan = InitTextScan,
  .scan = ScanText,
  .select = SelectText,
  .filter = FilterText,
  .fetch_rows = FetchText,
  .get_segment_info = TextInfo,
};

template<duckdb::CompressionType kType>
constexpr Codec kText{
  .type = kType,
  .compression = {&kTextCompress, 1},
  .decompression = kTextDecompression,
};

}  // namespace
}  // namespace irs::codecs::preset
namespace irs::codecs {

const Codec* PresetTextCodec(duckdb::CompressionType type) {
  return type == duckdb::CompressionType::COMPRESSION_BEST_SIZE
           ? &preset::kText<duckdb::CompressionType::COMPRESSION_BEST_SIZE>
           : &preset::kText<duckdb::CompressionType::COMPRESSION_BEST_SPEED>;
}

}  // namespace irs::codecs
