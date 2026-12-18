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

#include <absl/container/flat_hash_map.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdio>
#include <numeric>
#include <stdexcept>
#include <string>
#include <vector>

#include "codec_x.h"
#include "iresearch/formats/column/codecs/text/onpair.hpp"
#include "iresearch/utils/down_cast.hpp"

#define ZSTD_STATIC_LINKING_ONLY
#include <brotli/decode.h>
#include <brotli/encode.h>
#include <fsst.h>
#include <lz4.h>
#include <lz4hc.h>
#include <zstd.h>

namespace codec_x {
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

struct Dictionary {
  std::vector<std::string_view> values;
  std::vector<uint32_t> codes;
};

Dictionary Build(std::span<const std::string_view> rows, bool sorted) {
  Dictionary d;
  absl::flat_hash_map<std::string_view, uint32_t> ids;
  d.codes.reserve(rows.size());
  for (const auto& v : rows) {
    const auto [it, inserted] =
      ids.try_emplace(v, static_cast<uint32_t>(d.values.size()));
    if (inserted) {
      d.values.push_back(v);
    }
    d.codes.push_back(it->second);
  }
  if (sorted) {
    std::vector<uint32_t> order(d.values.size());
    std::iota(order.begin(), order.end(), 0);
    std::ranges::sort(
      order, [&](uint32_t a, uint32_t b) { return d.values[a] < d.values[b]; });
    std::vector<uint32_t> rank(order.size());
    std::vector<std::string_view> values(order.size());
    for (uint32_t r = 0; r < order.size(); ++r) {
      rank[order[r]] = r;
      values[r] = d.values[order[r]];
    }
    for (auto& c : d.codes) {
      c = rank[c];
    }
    d.values = std::move(values);
  }
  return d;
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

std::string BrotliWhole(std::string_view data, int quality) {
  auto* s = BrotliEncoderCreateInstance(nullptr, nullptr, nullptr);
  const auto lgwin =
    std::clamp(static_cast<int>(std::bit_width(data.size())) + 1, 10, 30);
  BrotliEncoderSetParameter(s, BROTLI_PARAM_QUALITY, quality);
  BrotliEncoderSetParameter(s, BROTLI_PARAM_LARGE_WINDOW, lgwin > 24);
  BrotliEncoderSetParameter(s, BROTLI_PARAM_LGWIN, lgwin);
  BrotliEncoderSetParameter(s, BROTLI_PARAM_MODE, BROTLI_MODE_TEXT);
  BrotliEncoderSetParameter(s, BROTLI_PARAM_SIZE_HINT,
                            static_cast<uint32_t>(data.size()));
  std::string out(data.size() + (data.size() >> 2) + 1024, '\0');
  size_t in_left = data.size();
  const auto* in = reinterpret_cast<const uint8_t*>(data.data());
  size_t out_left = out.size();
  auto* dst = reinterpret_cast<uint8_t*>(out.data());
  const auto ok = BrotliEncoderCompressStream(
    s, BROTLI_OPERATION_FINISH, &in_left, &in, &out_left, &dst, nullptr);
  const bool done = ok && BrotliEncoderIsFinished(s);
  BrotliEncoderDestroyInstance(s);
  if (!done) {
    throw std::runtime_error{"brotli compress"};
  }
  out.resize(out.size() - out_left);
  return out;
}

void UnBrotli(std::string_view frame, char* dst, size_t size) {
  auto* s = BrotliDecoderCreateInstance(nullptr, nullptr, nullptr);
  BrotliDecoderSetParameter(s, BROTLI_DECODER_PARAM_LARGE_WINDOW, 1);
  size_t in_left = frame.size();
  const auto* in = reinterpret_cast<const uint8_t*>(frame.data());
  size_t out_left = size;
  auto* out = reinterpret_cast<uint8_t*>(dst);
  const auto r =
    BrotliDecoderDecompressStream(s, &in_left, &in, &out_left, &out, nullptr);
  BrotliDecoderDestroyInstance(s);
  if (r != BROTLI_DECODER_RESULT_SUCCESS || out_left != 0) {
    throw std::runtime_error{"brotli decompress"};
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
                      duckdb_fsst_encoder_t* fsst = nullptr) {
  std::vector<uint64_t> lengths(values.size());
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
    std::vector<int64_t> offsets(sizes.size() + 1, 0);
    for (size_t i = 0; i < sizes.size(); ++i) {
      offsets[i + 1] = offsets[i] + static_cast<int64_t>(sizes[i]);
    }
    std::string leaf;
    AutoScratch scratch;
    EncodeIntsAuto(offsets, kSpeedInts, scratch, leaf, nullptr);
    PutBlob(out, leaf);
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
      PutBlob(out, BrotliWhole(Concat(values), c.level));
      break;
    case Store::Lz4:
      PutBlob(out, Lz4Whole(Concat(values), c.level));
      break;
    case Store::Fsst: {
      std::vector<size_t> lens(values.size());
      std::vector<unsigned char*> strs(values.size());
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
      std::string packed(7 + 2 * raw + 8, '\0');
      std::vector<size_t> out_lens(values.size());
      std::vector<unsigned char*> out_strs(values.size());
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
      std::vector<uint64_t> encoded(out_lens.begin(), out_lens.end());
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
      std::vector<duckdb::string_t> entries;
      entries.reserve(values.size());
      for (const auto& v : values) {
        entries.emplace_back(v.data(), static_cast<uint32_t>(v.size()));
      }
      irs::codecs::text::onpair::Codec own;
      if (shared == nullptr) {
        own.Train(entries, raw, c.onpair_bits);
      }
      const auto& codec = shared != nullptr ? *shared : own;
      std::vector<uint16_t> codes(raw + 1);
      std::vector<uint32_t> counts(values.size());
      codec.Encode(entries, codes, counts);
      std::string table;
      if (shared == nullptr) {
        codec.Export(table);
      }
      PutBlob(out, table);
      const auto coding = indexed ? uint8_t{0} : c.token_coding;
      out.push_back(static_cast<char>(coding));
      if (coding == 0) {
        std::string stream;
        BitWriter w{stream};
        uint64_t region = 0;
        for (size_t e = 0; e < values.size(); ++e) {
          for (uint32_t t = 0; t < counts[e]; ++t) {
            w.Put(codes[region + t], codec.Bits());
          }
          region += values[e].size();
        }
        w.Finish();
        if (indexed) {
          PutVarint(out, raw);
        }
        put_sizes(std::vector<uint64_t>{counts.begin(), counts.end()});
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
      std::ranges::stable_sort(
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
        } else if (_store == Store::Brotli) {
          UnBrotli(frame, _bytes.data(), raw);
        } else {
          UnLz4(frame, _bytes.data(), raw);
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

  void DecodePagedTokens() {
    std::vector<uint64_t> counts(_count);
    DecodeLeaf(_counts_in, counts);
    std::vector<uint64_t> ids(_token_total);
    DecodeLeaf(_latents_in, ids);
    uint64_t total = 0;
    for (const auto id : ids) {
      if (id >= _table->Size()) {
        throw std::runtime_error{"onpair: token out of range"};
      }
      total += _table->Length(id);
    }
    _bytes.resize(total + irs::codecs::text::onpair::kMaxToken);
    _offsets.resize(_count + 1);
    _lengths.resize(_count);
    uint64_t off = 0;
    uint64_t t = 0;
    for (size_t e = 0; e < _count; ++e) {
      _offsets[e] = off;
      const auto n = _table->DecodeIds(std::span{ids}.subspan(t, counts[e]),
                                       _bytes.data() + off);
      _lengths[e] = n;
      off += n;
      t += counts[e];
    }
    _offsets[_count] = off;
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

  void DecodeOffsets(std::string_view blob, std::vector<uint64_t>& out) {
    DecodeInts(_offset_scratch, reinterpret_cast<const uint8_t*>(blob.data()),
               {reinterpret_cast<int64_t*>(out.data()), out.size()});
  }

  // Indexed layout: one entry without touching the others. Decoded bytes go
  // to an arena that lives as long as the reader.
  std::string_view Lookup(uint64_t code) {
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
  std::vector<uint64_t> _ids;
  std::vector<uint64_t> _ends;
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
    const auto it = std::ranges::find(cache, code);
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
                             uint64_t next_new, std::string& out) {
  if (c.codes == Codes::SpeedAuto || c.codes == Codes::SpeedInts ||
      c.codes == Codes::SizeInts) {
    std::vector<uint64_t> positions;
    std::vector<uint64_t> repeated;
    auto expected = next_new;
    bool fits = !c.sorted;
    for (size_t i = 0; fits && i < codes.size(); ++i) {
      if (codes[i] == expected) {
        ++expected;
      } else if (codes[i] < expected) {
        positions.push_back(i);
        repeated.push_back(codes[i]);
      } else {
        fits = false;
      }
    }
    if (fits && positions.empty()) {
      out.push_back(static_cast<char>(Codes::Identity));
      PutVarint(out, next_new);
      return "identity";
    }
    std::string bp;
    bp.push_back(static_cast<char>(Codes::Leaf));
    EncodeLeaf(Leaf::Bitpack, std::vector<uint64_t>{codes.begin(), codes.end()},
               bp);
    std::string rep;
    if (fits) {
      rep.push_back(static_cast<char>(Codes::Repeats));
      PutVarint(rep, next_new);
      PutVarint(rep, positions.size());
      EncodeLeaf(Leaf::Bitpack, positions, rep);
      EncodeLeaf(Leaf::Bitpack, repeated, rep);
    }
    std::string ints;
    static thread_local std::string ints_name;
    if (c.codes == Codes::SpeedInts || c.codes == Codes::SizeInts) {
      ints.push_back(static_cast<char>(Codes::Ints));
      AutoScratch scratch;
      AutoChoice choice;
      EncodeIntsAuto(std::vector<int64_t>{codes.begin(), codes.end()},
                     c.codes == Codes::SpeedInts ? kSpeedInts : kSizeInts,
                     scratch, ints, &choice);
      ints_name = "ints:" + choice.name;
    }
    const std::array<std::pair<const std::string*, std::string_view>, 3>
      candidates{std::pair{&bp, std::string_view{"bp"}},
                 std::pair{&rep, std::string_view{"repeats"}},
                 std::pair{&ints, std::string_view{ints_name}}};
    const auto* best = &candidates[0];
    for (const auto& candidate : candidates) {
      if (!candidate.first->empty() &&
          candidate.first->size() < best->first->size()) {
        best = &candidate;
      }
    }
    out += *best->first;
    return best->second;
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
      const auto best = std::ranges::min_element(
        costs, {}, [](const auto& kv) { return kv.second; });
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
  absl::flat_hash_map<uint32_t, uint32_t> last;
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

struct TextState : State {
  std::unique_ptr<DictionaryReader> shared;
  std::unique_ptr<DictionaryReader> block_dict;
  size_t block_dict_of = SIZE_MAX;
  std::vector<uint64_t> codes;
  size_t codes_of = SIZE_MAX;
  std::vector<uint64_t> scratch;
  size_t repeats_of = SIZE_MAX;
  uint64_t repeats_first = 0;
  std::vector<uint64_t> repeat_positions;
  std::vector<uint64_t> repeat_codes;
};

std::string StoreName(const Config& c) {
  const std::string_view indexed = c.indexed ? "i" : "";
  switch (c.store) {
    case Store::Rlz:
      return c.rlz_entropy ? "rlze" : "rlz";
    case Store::Front:
      return "front" + std::to_string(c.chunk);
    case Store::Raw:
      return std::string{"raw"} + std::string{indexed};
    case Store::Zstd:
      return "zstd" + std::to_string(c.level);
    case Store::Ref:
      return "ref" + std::to_string(c.level) + "c" + std::to_string(c.chunk) +
             "r" + std::to_string(c.ref_mib);
    case Store::Fsst:
      return std::string{"fsst"} + std::string{indexed};
    case Store::Brotli:
      return "brotli" + std::to_string(c.level);
    case Store::Lz4:
      return "lz4hc" + std::to_string(c.level);
    case Store::OnPair:
      return std::string{"onpair"} +
             (c.onpair_bits == irs::codecs::text::onpair::kDictionaryBits
                ? std::string{}
                : std::to_string(c.onpair_bits)) +
             (c.token_coding == 0
                ? std::string{}
                : std::string{"r"} + std::string{LeafName(static_cast<Leaf>(
                                       c.token_coding - 1))}) +
             std::string{indexed};
  }
  return "?";
}

class DictionaryArm final : public TextArm {
 public:
  explicit DictionaryArm(Config c) : _c{c} {
    _name =
      std::string{"x:t_"} + (c.scope == Scope::Segment ? "seg" : "rg") +
      (c.sorted ? "_s_" : "_f_") + StoreName(c) + "_" +
      (c.codes == Codes::Recency ? "rec_" : "") +
      (c.codes == Codes::Mtf ? "mtf" + std::to_string(c.cache) + "_" : "") +
      (c.codes == Codes::MtfRuns ? "mtfr" + std::to_string(c.cache) + "_"
                                 : "") +
      (c.codes == Codes::Auto        ? std::string{"auto"}
       : c.codes == Codes::SpeedAuto ? std::string{"sa"}
                                     : std::string{LeafName(c.leaf)});
    if (c.lambda >= 0) {
      char buf[32];
      std::snprintf(buf, sizeof(buf), "_l%g", c.lambda);
      _name += buf;
    }
  }

  std::string_view Name() const override { return _name; }

  Encoded Encode(const TextColumn& column, uint32_t block_rows) const override {
    Encoded e;
    const std::span<const std::string_view> rows{column.values};
    if (_c.scope == Scope::Segment) {
      const auto d = Build(rows, _c.sorted);
      EncodeDictionary(_c, d.values, e.shared);
      uint64_t next_new = 0;
      for (size_t begin = 0; begin < rows.size(); begin += block_rows) {
        const auto n = std::min<size_t>(block_rows, rows.size() - begin);
        const auto codes = std::span{d.codes}.subspan(begin, n);
        auto& block = e.blocks.emplace_back();
        e.chosen[std::string{EncodeCodes(_c, codes, next_new, block)}] += n;
        for (const auto code : codes) {
          next_new = std::max<uint64_t>(next_new, code + 1);
        }
      }
      return e;
    }
    for (size_t begin = 0; begin < rows.size(); begin += block_rows) {
      const auto n = std::min<size_t>(block_rows, rows.size() - begin);
      const auto d = Build(rows.subspan(begin, n), _c.sorted);
      auto& block = e.blocks.emplace_back();
      std::string dict;
      EncodeDictionary(_c, d.values, dict);
      PutBlob(block, dict);
      e.chosen[std::string{EncodeCodes(_c, d.codes, 0, block)}] += n;
    }
    return e;
  }

  std::unique_ptr<State> Open(const Encoded& e) const override {
    auto s = std::make_unique<TextState>();
    if (_c.scope == Scope::Segment) {
      s->shared = std::make_unique<DictionaryReader>(e.shared);
    }
    return s;
  }

  void Decode(State& state, const Encoded& e, size_t block,
              std::span<std::string_view> out, std::string&) const override {
    auto& s = static_cast<TextState&>(state);
    auto& dict = Load(s, e, block);
    dict.DecodeAll();
    for (size_t i = 0; i < out.size(); ++i) {
      out[i] = dict.Decoded(s.codes[i]);
    }
  }

  uint64_t CountEq(State& state, const Encoded& e, size_t block,
                   std::string_view value) const override {
    auto& s = static_cast<TextState&>(state);
    auto& dict = Dict(s, e, block);
    uint64_t code = dict.Size();
    if (_c.sorted) {
      uint64_t lo = 0;
      uint64_t hi = dict.Size();
      while (lo < hi) {
        const auto mid = (lo + hi) / 2;
        if (dict.Value(mid) < value) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      if (lo < dict.Size() && dict.Value(lo) == value) {
        code = lo;
      }
    } else {
      dict.DecodeAll();
      for (uint64_t i = 0; i < dict.Size(); ++i) {
        if (dict.Decoded(i) == value) {
          code = i;
          break;
        }
      }
    }
    if (code == dict.Size()) {
      return 0;
    }
    Load(s, e, block);
    return static_cast<uint64_t>(
      std::ranges::count(std::span{s.codes}.first(e.RowsIn(block)), code));
  }

  std::string_view Get(State& state, const Encoded& e, size_t block,
                       uint32_t row) const override {
    auto& s = static_cast<TextState&>(state);
    auto& dict = Load(s, e, block);
    return dict.Value(s.codes[row]);
  }

  void Gather(State& state, const Encoded& e, size_t block,
              std::span<const uint32_t> rows,
              std::span<std::string_view> out) const override {
    auto& s = static_cast<TextState&>(state);
    const auto* codes = CodesOf(e, block);
    if (s.codes_of != block && rows.size() * 16 < e.RowsIn(block)) {
      const auto model = static_cast<Codes>(codes[0]);
      if (model == Codes::Identity) {
        const auto* p = codes + 1;
        const auto first = GetVarint(p);
        auto& dict = Dict(s, e, block);
        for (size_t i = 0; i < rows.size(); ++i) {
          out[i] = dict.Value(first + rows[i]);
        }
        return;
      }
      if (model == Codes::Leaf &&
          static_cast<Leaf>(codes[1]) == Leaf::Bitpack) {
        auto& dict = Dict(s, e, block);
        for (size_t i = 0; i < rows.size(); ++i) {
          out[i] = dict.Value(GetLeaf(codes + 1, e.RowsIn(block), rows[i]));
        }
        return;
      }
      if (model == Codes::Repeats) {
        if (s.repeats_of != block) {
          const auto* p = codes + 1;
          s.repeats_first = GetVarint(p);
          const auto k = GetVarint(p);
          s.repeat_positions.resize(k);
          s.repeat_codes.resize(k);
          p += DecodeLeaf(p, s.repeat_positions);
          DecodeLeaf(p, s.repeat_codes);
          s.repeats_of = block;
        }
        auto& dict = Dict(s, e, block);
        for (size_t i = 0; i < rows.size(); ++i) {
          const auto it =
            std::ranges::lower_bound(s.repeat_positions, uint64_t{rows[i]});
          const auto before =
            static_cast<uint64_t>(it - s.repeat_positions.begin());
          const auto code = it != s.repeat_positions.end() && *it == rows[i]
                              ? s.repeat_codes[before]
                              : s.repeats_first + rows[i] - before;
          out[i] = dict.Value(code);
        }
        return;
      }
    }
    auto& dict = Load(s, e, block);
    if (rows.size() * e.blocks.size() >= dict.Size()) {
      dict.DecodeAll();
      for (size_t i = 0; i < rows.size(); ++i) {
        out[i] = dict.Decoded(s.codes[rows[i]]);
      }
      return;
    }
    for (size_t i = 0; i < rows.size(); ++i) {
      out[i] = dict.Value(s.codes[rows[i]]);
    }
  }

  bool DecodeCodes(State& state, const Encoded& e, size_t block,
                   std::span<uint32_t> out) const override {
    auto& s = static_cast<TextState&>(state);
    Dict(s, e, block).DecodeAll();
    s.codes.resize(out.size() + 4);
    ReadCodes(CodesOf(e, block), std::span{s.codes}.first(out.size()),
              s.scratch);
    s.codes_of = block;
    for (size_t i = 0; i < out.size(); ++i) {
      out[i] = static_cast<uint32_t>(s.codes[i]);
    }
    return true;
  }

 private:
  const uint8_t* CodesOf(const Encoded& e, size_t block) const {
    const auto* p = reinterpret_cast<const uint8_t*>(e.blocks[block].data());
    if (_c.scope == Scope::RowGroup) {
      GetBlob(p);
    }
    return p;
  }

  DictionaryReader& Dict(TextState& s, const Encoded& e, size_t block) const {
    if (_c.scope == Scope::Segment) {
      return *s.shared;
    }
    if (s.block_dict_of != block) {
      const auto* p = reinterpret_cast<const uint8_t*>(e.blocks[block].data());
      s.block_dict = std::make_unique<DictionaryReader>(GetBlob(p));
      s.block_dict_of = block;
    }
    return *s.block_dict;
  }

  DictionaryReader& Load(TextState& s, const Encoded& e, size_t block) const {
    auto& dict = Dict(s, e, block);
    if (s.codes_of != block) {
      s.codes.resize(e.RowsIn(block) + 4);
      ReadCodes(CodesOf(e, block), std::span{s.codes}.first(e.RowsIn(block)),
                s.scratch);
      s.codes_of = block;
    }
    return dict;
  }

  Config _c;
  std::string _name;
};

// Main's flush logic with a shared model: one OnPair table per segment trained
// on a sample; each row group cut into column blocks once their estimated
// encoded size reaches `target`; every column block has its own dictionary
// (the strings its rows use, encoded with the shared table) and codes.
// Block: [column blocks varint] per column block [rows varint] [bytes varint],
// then the column blocks: [dictionary blob] [codes].
struct ColumnBlockState : State {
  struct Repeats {
    uint64_t first = UINT64_MAX;
    std::vector<uint64_t> positions;
    std::vector<uint64_t> codes;
  };
  irs::codecs::text::onpair::Table table;
  RlzReference ref;
  duckdb_fsst_decoder_t fsst{};
  size_t parsed = SIZE_MAX;
  std::vector<uint32_t> starts;
  std::vector<std::string_view> parts;
  std::vector<std::unique_ptr<DictionaryReader>> dicts;
  std::vector<std::vector<uint64_t>> codes;
  std::vector<const uint8_t*> code_ptrs;
  std::vector<bool> ready;
  std::vector<Repeats> repeats;
  std::vector<std::unique_ptr<IntReader>> ints;
  std::vector<std::unique_ptr<LeafCursor>> code_leaves;
  std::vector<uint8_t> code_access;
  std::vector<uint64_t> code_first;
  std::vector<uint64_t> scratch;
  std::vector<uint64_t> picked;
  std::vector<uint32_t> local;
  std::vector<int64_t> int_codes;
};

class ColumnBlockArm final : public TextArm {
 public:
  ColumnBlockArm(Config c, uint32_t target) : _c{c}, _target{target} {
    _name =
      "x:t_cb" + std::to_string(target >> 10) + (c.indexed ? "i" : "") +
      (c.store == Store::Rlz
         ? (c.rlz_tokens    ? (c.rlz_entropy ? "_rlzte" : "_rlzt")
            : c.rlz_entropy ? "_rlze"
            : c.rlz_raw     ? "_rlzr"
                            : "_rlz")
         : "") +
      (c.store == Store::Rlz && (c.ref_mib != 4 || c.ref_div != 1)
         ? "_ref" + std::to_string((size_t{c.ref_mib} << 10) / c.ref_div) + "k"
         : std::string{}) +
      (c.fast_reference ? "_fr" : "") +
      (c.rlz_byte_page != 0 ? "_bp" + std::to_string(c.rlz_byte_page)
                            : std::string{}) +
      (c.store == Store::Fsst ? std::string{c.own_table ? "_fsstb" : "_fsst"} +
                                  (c.fsst_page != 0 ? "h" : "")
                              : std::string{}) +
      (c.store == Store::OnPair && c.onpair_bits != 16
         ? "_op" + std::to_string(c.onpair_bits)
         : std::string{}) +
      (c.token_coding == 0              ? ""
       : c.token_coding == kPagedTokens ? "_rfsep"
                                        : "_rfse") +
      (c.codes == Codes::SpeedAuto   ? "_sa"
       : c.codes == Codes::SpeedInts ? "_si"
       : c.codes == Codes::SizeInts  ? "_szi"
                                     : "_auto");
  }

  std::string_view Name() const override { return _name; }

  Encoded Encode(const TextColumn& column, uint32_t block_rows) const override {
    Encoded e;
    const std::span<const std::string_view> rows{column.values};
    irs::codecs::text::onpair::Codec codec;
    RlzReference ref;
    const bool rlz = _c.store == Store::Rlz;
    const bool fsst = _c.store == Store::Fsst;
    std::unique_ptr<duckdb_fsst_encoder_t, decltype(&duckdb_fsst_destroy)>
      encoder{nullptr, &duckdb_fsst_destroy};
    RlzParams params;
    params.entropy = _c.rlz_entropy;
    params.raw_literals = _c.rlz_raw;
    params.reference = (size_t{_c.ref_mib} << 20) / _c.ref_div;
    params.reference_entropy = !_c.fast_reference;
    double bytes_per_raw = 1;
    {
      absl::flat_hash_map<std::string_view, uint32_t> seen;
      std::vector<duckdb::string_t> sample;
      std::vector<std::string_view> views;
      uint64_t raw = 0;
      uint64_t total = 0;
      for (const auto& v : rows) {
        total += v.size();
      }
      const auto stride =
        std::max<uint64_t>(1, total / std::max<uint64_t>(1, kSampleBytes));
      for (size_t i = 0; i < rows.size(); i += stride) {
        if (seen.try_emplace(rows[i], 0).second) {
          sample.emplace_back(rows[i].data(),
                              static_cast<uint32_t>(rows[i].size()));
          views.push_back(rows[i]);
          raw += rows[i].size();
        }
      }
      if (rlz) {
        params.scale = static_cast<double>(stride);
        ref = BuildRlzReference(views, params);
        if (_c.rlz_tokens) {
          codec.Train(sample, raw, 16);
          params.literals = &codec;
          std::string blob;
          ref.Export(blob);
          PutBlob(e.shared, blob);
          blob.clear();
          codec.Export(blob);
          PutBlob(e.shared, blob);
        } else {
          ref.Export(e.shared);
        }
        uint64_t probe_raw = 0;
        size_t probe = 0;
        while (probe < views.size() && probe_raw < (2 << 20)) {
          probe_raw += views[probe++].size();
        }
        const auto bytes =
          EncodeRlz(std::span{views}.first(probe), params, ref).size();
        bytes_per_raw = probe_raw == 0 ? 1.0
                                       : static_cast<double>(bytes) /
                                           static_cast<double>(probe_raw);
      } else if (fsst) {
        std::vector<size_t> lens(views.size());
        std::vector<unsigned char*> strs(views.size());
        uint64_t probe_raw = 0;
        size_t probe = 0;
        for (size_t i = 0; i < views.size(); ++i) {
          lens[i] = views[i].size();
          strs[i] = reinterpret_cast<unsigned char*>(
            const_cast<char*>(views[i].data()));
          if (probe_raw < (2 << 20)) {
            probe_raw += views[i].size();
            probe = i + 1;
          }
        }
        encoder.reset(
          duckdb_fsst_create(views.size(), lens.data(), strs.data(), 0));
        if (!_c.own_table) {
          e.shared.resize(FSST_MAXHEADER);
          e.shared.resize(duckdb_fsst_export(
            encoder.get(), reinterpret_cast<unsigned char*>(e.shared.data())));
        }
        std::string packed(7 + 2 * probe_raw + 8, '\0');
        std::vector<size_t> out_lens(probe);
        std::vector<unsigned char*> out_strs(probe);
        const auto done = duckdb_fsst_compress(
          encoder.get(), probe, lens.data(), strs.data(), packed.size(),
          reinterpret_cast<unsigned char*>(packed.data()), out_lens.data(),
          out_strs.data());
        const auto bytes =
          std::accumulate(out_lens.begin(), out_lens.begin() + done, size_t{0});
        bytes_per_raw =
          probe_raw == 0 || done != probe
            ? 1.0
            : static_cast<double>(bytes) / static_cast<double>(probe_raw);
      } else {
        codec.Train(sample, raw, _c.onpair_bits);
        codec.Export(e.shared);
        std::vector<uint16_t> tokens(raw + 1);
        std::vector<uint32_t> counts(sample.size());
        codec.Encode(sample, tokens, counts);
        uint64_t used = 0;
        for (const auto n : counts) {
          used += n;
        }
        bytes_per_raw = raw == 0 ? 1.0
                                 : static_cast<double>(used) * codec.Bits() /
                                     8 / static_cast<double>(raw);
      }
    }
    auto inner = _c;
    inner.store = rlz ? Store::Rlz : fsst ? Store::Fsst : Store::OnPair;
    auto* shared_fsst = fsst && !_c.own_table ? encoder.get() : nullptr;
    for (size_t begin = 0; begin < rows.size(); begin += block_rows) {
      const auto end = std::min<size_t>(rows.size(), begin + block_rows);
      std::vector<std::string> parts;
      std::vector<uint32_t> part_rows;
      absl::flat_hash_map<std::string_view, uint32_t> ids;
      std::vector<std::string_view> values;
      std::vector<uint32_t> codes;
      double estimate = 0;
      const auto seal = [&] {
        auto& part = parts.emplace_back();
        std::string dict;
        EncodeDictionary(inner, values, dict,
                         (rlz && !_c.rlz_tokens) || fsst ? nullptr : &codec,
                         rlz ? &ref : nullptr, shared_fsst);
        PutBlob(part, dict);
        e.chosen[std::string{EncodeCodes(inner, codes, 0, part)}] +=
          codes.size();
        part_rows.push_back(static_cast<uint32_t>(codes.size()));
        ids.clear();
        values.clear();
        codes.clear();
        estimate = 0;
      };
      for (auto row = begin; row < end; ++row) {
        const auto [it, fresh] =
          ids.try_emplace(rows[row], static_cast<uint32_t>(values.size()));
        if (fresh) {
          values.push_back(rows[row]);
          estimate += static_cast<double>(rows[row].size()) * bytes_per_raw;
        }
        codes.push_back(it->second);
        const auto code_bits = std::bit_width(values.size());
        if (estimate + static_cast<double>(codes.size() * code_bits) / 8 >=
            _target) {
          seal();
        }
      }
      if (!codes.empty()) {
        seal();
      }
      auto& block = e.blocks.emplace_back();
      PutVarint(block, parts.size());
      for (size_t i = 0; i < parts.size(); ++i) {
        PutVarint(block, part_rows[i]);
        PutVarint(block, parts[i].size());
      }
      for (const auto& part : parts) {
        block += part;
      }
      e.chosen["column blocks"] += parts.size();
    }
    return e;
  }

  void Forget(State& state) const override {
    irs::utils::downCast<ColumnBlockState>(state).parsed = SIZE_MAX;
  }

  std::unique_ptr<State> Open(const Encoded& e) const override {
    auto s = std::make_unique<ColumnBlockState>();
    bool ok = true;
    if (_c.store == Store::Rlz) {
      if (_c.rlz_tokens) {
        const auto* p = reinterpret_cast<const uint8_t*>(e.shared.data());
        ok = s->ref.Open(GetBlob(p)) && s->table.Open(GetBlob(p));
      } else {
        ok = s->ref.Open(e.shared);
      }
    } else if (_c.store == Store::Fsst) {
      if (!e.shared.empty()) {
        const auto read = duckdb_fsst_import(
          &s->fsst, reinterpret_cast<const unsigned char*>(e.shared.data()),
          e.shared.size());
        ok = read != 0 && read != DUCKDB_FSST_IMPORT_VERSION_MISMATCH &&
             read != DUCKDB_FSST_IMPORT_OUT_OF_BOUNDS;
      }
    } else {
      ok = s->table.Open(e.shared);
    }
    if (!ok) {
      throw std::runtime_error{"shared model"};
    }
    return s;
  }

  void Decode(State& state, const Encoded& e, size_t block,
              std::span<std::string_view> out, std::string&) const override {
    auto& s = static_cast<ColumnBlockState&>(state);
    Parse(s, e, block);
    for (size_t part = 0; part < s.parts.size(); ++part) {
      auto& dict = Load(s, part);
      dict.DecodeAll();
      const uint64_t* codes = s.codes[part].data();
      const size_t begin = s.starts[part];
      const size_t n = s.starts[part + 1] - begin;
      auto* to = out.data() + begin;
      for (size_t j = 0; j < n; ++j) {
        to[j] = dict.Decoded(codes[j]);
      }
    }
  }

  bool DecodeCodes(State& state, const Encoded& e, size_t block,
                   std::span<uint32_t> out) const override {
    auto& s = static_cast<ColumnBlockState&>(state);
    Parse(s, e, block);
    for (size_t part = 0; part < s.parts.size(); ++part) {
      Load(s, part).DecodeAll();
      const uint64_t* codes = s.codes[part].data();
      const size_t begin = s.starts[part];
      const size_t n = s.starts[part + 1] - begin;
      auto* to = out.data() + begin;
      for (size_t j = 0; j < n; ++j) {
        to[j] = static_cast<uint32_t>(codes[j]);
      }
    }
    return true;
  }

  uint64_t CountEq(State& state, const Encoded& e, size_t block,
                   std::string_view value) const override {
    auto& s = static_cast<ColumnBlockState&>(state);
    Parse(s, e, block);
    uint64_t n = 0;
    for (size_t part = 0; part < s.parts.size(); ++part) {
      auto& dict = Load(s, part);
      dict.DecodeAll();
      for (uint64_t code = 0; code < dict.Size(); ++code) {
        if (dict.Decoded(code) == value) {
          n += static_cast<uint64_t>(std::ranges::count(s.codes[part], code));
          break;
        }
      }
    }
    return n;
  }

  std::string_view Get(State& state, const Encoded& e, size_t block,
                       uint32_t row) const override {
    auto& s = static_cast<ColumnBlockState&>(state);
    Parse(s, e, block);
    const auto part = static_cast<size_t>(
      std::ranges::upper_bound(s.starts, row) - s.starts.begin() - 1);
    auto& dict = Dict(s, part);
    return dict.Value(CodeAt(s, part, row - s.starts[part]));
  }

  // Per column block: rows one by one when few are touched, else the whole
  // column block's codes and dictionary at once.
  void Gather(State& state, const Encoded& e, size_t block,
              std::span<const uint32_t> rows,
              std::span<std::string_view> out) const override {
    auto& s = static_cast<ColumnBlockState&>(state);
    Parse(s, e, block);
    for (size_t i = 0; i < rows.size();) {
      const auto part = static_cast<size_t>(
        std::ranges::upper_bound(s.starts, rows[i]) - s.starts.begin() - 1);
      auto end = i;
      while (end < rows.size() && rows[end] < s.starts[part + 1]) {
        ++end;
      }
      auto& dict = Dict(s, part);
      const uint64_t touched = end - i;
      const uint64_t part_rows = s.starts[part + 1] - s.starts[part];
      const bool subset = dict.Subsettable() && touched * 4 < dict.Size() * 3 &&
                          touched * 10 >= dict.Size() * 3;
      if (!subset && touched * dict.RowCost() >= part_rows + dict.Size() * 30) {
        Load(s, part).DecodeAll();
        for (; i < end; ++i) {
          out[i] = dict.Decoded(s.codes[part][rows[i] - s.starts[part]]);
        }
        continue;
      }
      auto& picked = s.picked;
      picked.resize(touched);
      if (subset && touched * 4 >= part_rows) {
        Load(s, part);
        for (auto j = i; j < end; ++j) {
          picked[j - i] = s.codes[part][rows[j] - s.starts[part]];
        }
      } else {
        auto& local = s.local;
        local.resize(touched);
        for (auto j = i; j < end; ++j) {
          local[j - i] = rows[j] - s.starts[part];
        }
        CodesOf(s, part, local, picked);
      }
      if (subset) {
        dict.Subset(picked, out.subspan(i, touched));
      } else {
        for (size_t j = 0; j < touched; ++j) {
          out[i + j] = dict.Value(picked[j]);
        }
      }
      i = end;
    }
  }

 private:
  static constexpr uint64_t kSampleBytes = 16 << 20;

  void Parse(ColumnBlockState& s, const Encoded& e, size_t block) const {
    if (s.parsed == block) {
      return;
    }
    const auto* p = reinterpret_cast<const uint8_t*>(e.blocks[block].data());
    const auto n = GetVarint(p);
    s.starts.assign(n + 1, 0);
    std::vector<uint64_t> sizes(n);
    for (size_t i = 0; i < n; ++i) {
      s.starts[i + 1] = s.starts[i] + static_cast<uint32_t>(GetVarint(p));
      sizes[i] = GetVarint(p);
    }
    s.parts.resize(n);
    for (size_t i = 0; i < n; ++i) {
      s.parts[i] = Rest(p, sizes[i]);
      p += sizes[i];
    }
    s.dicts.clear();
    s.dicts.resize(n);
    if (s.codes.size() < n) {
      s.codes.resize(n);
    }
    s.code_ptrs.assign(n, nullptr);
    s.ready.assign(n, false);
    s.repeats.clear();
    s.repeats.resize(n);
    s.ints.clear();
    s.ints.resize(n);
    s.code_leaves.clear();
    s.code_leaves.resize(n);
    s.code_access.assign(n, 0);
    s.code_first.assign(n, 0);
    s.parsed = block;
  }

  // The column block's dictionary, opened without decoding its entries.
  DictionaryReader& Dict(ColumnBlockState& s, size_t part) const {
    if (!s.dicts[part]) {
      const auto* p = reinterpret_cast<const uint8_t*>(s.parts[part].data());
      s.dicts[part] = std::make_unique<DictionaryReader>(GetBlob(p), &s.table,
                                                         &s.ref, &s.fsst);
      s.code_ptrs[part] = p;
    }
    return *s.dicts[part];
  }

  // The column block's dictionary and every code of its rows.
  DictionaryReader& Load(ColumnBlockState& s, size_t part) const {
    auto& dict = Dict(s, part);
    if (!s.ready[part]) {
      const auto rows = s.starts[part + 1] - s.starts[part];
      auto& codes = s.codes[part];
      codes.resize(rows + 4);
      ReadCodes(s.code_ptrs[part], std::span{codes}.first(rows), s.scratch);
      codes.resize(rows);
      s.ready[part] = true;
    }
    return dict;
  }

  // One row's code: direct for identity and bit-packed codes, a search of
  // the repeat list for Repeats, else the whole column block's codes.
  enum class Access : uint8_t {
    Unknown,
    Identity,
    Leaf,
    Repeats,
    Ints,
    Load,
  };

  Access Prepare(ColumnBlockState& s, size_t part) const {
    const auto* p = s.code_ptrs[part];
    const auto rows = s.starts[part + 1] - s.starts[part];
    switch (static_cast<Codes>(*p)) {
      case Codes::Identity:
        ++p;
        s.code_first[part] = GetVarint(p);
        return Access::Identity;
      case Codes::Leaf:
        if (static_cast<Leaf>(p[1]) != Leaf::Bitpack) {
          return Access::Load;
        }
        s.code_leaves[part] = std::make_unique<LeafCursor>();
        s.code_leaves[part]->Open(p + 1, 0);
        return Access::Leaf;
      case Codes::Repeats: {
        auto& rep = s.repeats[part];
        ++p;
        rep.first = GetVarint(p);
        const auto k = GetVarint(p);
        rep.positions.resize(k);
        rep.codes.resize(k);
        p += DecodeLeaf(p, rep.positions);
        DecodeLeaf(p, rep.codes);
        return Access::Repeats;
      }
      case Codes::Ints:
        s.ints[part] = std::make_unique<IntReader>();
        s.ints[part]->Open(p + 1, rows);
        return Access::Ints;
      default:
        return Access::Load;
    }
  }

  void CodesOf(ColumnBlockState& s, size_t part, std::span<const uint32_t> rows,
               std::span<uint64_t> out) const {
    if (!s.ready[part] && s.code_access[part] == 0) {
      s.code_access[part] = static_cast<uint8_t>(Prepare(s, part));
    }
    const auto access = static_cast<Access>(s.code_access[part]);
    if (!s.ready[part]) {
      switch (access) {
        case Access::Identity:
          for (size_t j = 0; j < rows.size(); ++j) {
            out[j] = s.code_first[part] + rows[j];
          }
          return;
        case Access::Leaf:
          for (size_t j = 0; j < rows.size(); ++j) {
            out[j] = s.code_leaves[part]->At(rows[j]);
          }
          return;
        case Access::Repeats: {
          const auto& rep = s.repeats[part];
          if (rows.size() * 8 < rep.positions.size()) {
            break;
          }
          size_t p = 0;
          for (size_t j = 0; j < rows.size(); ++j) {
            const uint64_t r = rows[j];
            while (p < rep.positions.size() && rep.positions[p] < r) {
              ++p;
            }
            out[j] = p < rep.positions.size() && rep.positions[p] == r
                       ? rep.codes[p]
                       : rep.first + r - p;
          }
          return;
        }
        case Access::Ints: {
          auto& values = s.int_codes;
          values.resize(rows.size());
          s.ints[part]->Gather(rows, values);
          for (size_t j = 0; j < rows.size(); ++j) {
            out[j] = static_cast<uint64_t>(values[j]);
          }
          return;
        }
        case Access::Unknown:
        case Access::Load:
          Load(s, part);
          break;
      }
    }
    for (size_t j = 0; j < rows.size(); ++j) {
      out[j] = CodeAt(s, part, rows[j]);
    }
  }

  uint64_t CodeAt(ColumnBlockState& s, size_t part, uint32_t row) const {
    if (s.ready[part]) {
      return s.codes[part][row];
    }
    auto access = static_cast<Access>(s.code_access[part]);
    if (access == Access::Unknown) {
      access = Prepare(s, part);
      s.code_access[part] = static_cast<uint8_t>(access);
    }
    switch (access) {
      case Access::Identity:
        return s.code_first[part] + row;
      case Access::Leaf:
        return s.code_leaves[part]->At(row);
      case Access::Repeats: {
        const auto& rep = s.repeats[part];
        const auto it = std::ranges::lower_bound(rep.positions, uint64_t{row});
        const auto before = static_cast<uint64_t>(it - rep.positions.begin());
        return it != rep.positions.end() && *it == row
                 ? rep.codes[before]
                 : rep.first + row - before;
      }
      case Access::Ints:
        return static_cast<uint64_t>(s.ints[part]->Get(row));
      case Access::Unknown:
      case Access::Load:
        break;
    }
    Load(s, part);
    return s.codes[part][row];
  }

  Config _c;
  uint32_t _target;
  std::string _name;
};

[[maybe_unused]] const bool kRegistered = [] {
  for (const auto& [target, coding, codes] :
       {std::tuple{512U << 10, uint8_t{0}, Codes::SpeedAuto},
        std::tuple{2048U << 10, uint8_t{0}, Codes::SpeedAuto},
        std::tuple{512U << 10, uint8_t{3}, Codes::Auto},
        std::tuple{2048U << 10, uint8_t{3}, Codes::Auto}}) {
    for (const bool indexed : {false, true}) {
      if (indexed && coding != 0) {
        continue;
      }
      Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                       .sorted = false,
                                                       .store = Store::OnPair,
                                                       .level = 0,
                                                       .codes = codes,
                                                       .leaf = Leaf::BinsHuf,
                                                       .lambda = 0,
                                                       .indexed = indexed,
                                                       .onpair_bits = 16,
                                                       .token_coding = coding},
                                                target));
    }
  }
  for (const auto& [entropy, codes] :
       {std::pair{false, Codes::SpeedAuto}, std::pair{true, Codes::Auto},
        std::pair{true, Codes::SizeInts}}) {
    Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                     .sorted = false,
                                                     .store = Store::Rlz,
                                                     .level = 0,
                                                     .codes = codes,
                                                     .leaf = Leaf::BinsHuf,
                                                     .lambda = 0,
                                                     .rlz_entropy = entropy},
                                              512U << 10));
  }
  Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                   .sorted = false,
                                                   .store = Store::Rlz,
                                                   .level = 0,
                                                   .codes = Codes::SizeInts,
                                                   .leaf = Leaf::BinsHuf,
                                                   .lambda = 0,
                                                   .rlz_entropy = true,
                                                   .fast_reference = true},
                                            512U << 10));
  for (const uint8_t coding : {uint8_t{3}, kPagedTokens}) {
    Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                     .sorted = false,
                                                     .store = Store::OnPair,
                                                     .level = 0,
                                                     .codes = Codes::SizeInts,
                                                     .leaf = Leaf::BinsHuf,
                                                     .lambda = 0,
                                                     .onpair_bits = 16,
                                                     .token_coding = coding},
                                              512U << 10));
  }
  for (const bool indexed : {false, true}) {
    Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                     .sorted = false,
                                                     .store = Store::OnPair,
                                                     .level = 0,
                                                     .codes = Codes::SpeedInts,
                                                     .leaf = Leaf::BinsHuf,
                                                     .lambda = 0,
                                                     .indexed = indexed,
                                                     .onpair_bits = 16},
                                              512U << 10));
    for (const bool own : {false, true}) {
      Register(
        std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                .sorted = false,
                                                .store = Store::Fsst,
                                                .level = 0,
                                                .codes = Codes::SpeedInts,
                                                .leaf = Leaf::BinsHuf,
                                                .lambda = 0,
                                                .indexed = indexed,
                                                .own_table = own},
                                         512U << 10));
    }
  }
  for (const bool raw : {false, true}) {
    Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                     .sorted = false,
                                                     .store = Store::Rlz,
                                                     .level = 0,
                                                     .codes = Codes::SpeedInts,
                                                     .leaf = Leaf::BinsHuf,
                                                     .lambda = 0,
                                                     .rlz_entropy = false,
                                                     .rlz_raw = raw},
                                              512U << 10));
  }
  Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                   .sorted = false,
                                                   .store = Store::Rlz,
                                                   .level = 0,
                                                   .codes = Codes::SpeedInts,
                                                   .leaf = Leaf::BinsHuf,
                                                   .lambda = 0,
                                                   .rlz_entropy = false,
                                                   .rlz_tokens = true},
                                            512U << 10));
  for (const uint32_t page : {64, 128}) {
    Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                     .sorted = false,
                                                     .store = Store::Rlz,
                                                     .level = 0,
                                                     .codes = Codes::SpeedInts,
                                                     .leaf = Leaf::BinsHuf,
                                                     .lambda = 0,
                                                     .rlz_entropy = false,
                                                     .rlz_byte_page = page},
                                              512U << 10));
  }
  for (const uint32_t div : {4, 8}) {
    Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                     .sorted = false,
                                                     .store = Store::Rlz,
                                                     .level = 0,
                                                     .codes = Codes::SpeedInts,
                                                     .leaf = Leaf::BinsHuf,
                                                     .lambda = 0,
                                                     .rlz_entropy = false,
                                                     .ref_div = div},
                                              512U << 10));
  }
  for (const uint8_t bits : {12, 14}) {
    Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                     .sorted = false,
                                                     .store = Store::OnPair,
                                                     .level = 0,
                                                     .codes = Codes::SpeedInts,
                                                     .leaf = Leaf::BinsHuf,
                                                     .lambda = 0,
                                                     .indexed = true,
                                                     .onpair_bits = bits},
                                              512U << 10));
  }
  for (const bool own : {false, true}) {
    Register(std::make_unique<ColumnBlockArm>(Config{.scope = Scope::RowGroup,
                                                     .sorted = false,
                                                     .store = Store::Fsst,
                                                     .level = 0,
                                                     .codes = Codes::Auto,
                                                     .leaf = Leaf::BinsHuf,
                                                     .lambda = 0,
                                                     .fsst_page = 4096,
                                                     .own_table = own},
                                              512U << 10));
  }
  for (const auto scope : {Scope::Segment, Scope::RowGroup}) {
    for (const auto& [store, level] :
         {std::pair{Store::Raw, 0}, std::pair{Store::Zstd, 3},
          std::pair{Store::Zstd, 19}, std::pair{Store::Ref, 19},
          std::pair{Store::Fsst, 0}}) {
      Register(std::make_unique<DictionaryArm>(
        Config{scope, true, store, level, Codes::Leaf, Leaf::BinsHuf}));
    }
  }
  for (const bool sorted : {false, true}) {
    for (const auto leaf : {Leaf::Bitpack, Leaf::BinsHuf, Leaf::BinsFse}) {
      if (!(sorted && leaf == Leaf::BinsHuf)) {
        Register(std::make_unique<DictionaryArm>(
          Config{Scope::Segment, sorted, Store::Zstd, 19, Codes::Leaf, leaf}));
      }
      Register(std::make_unique<DictionaryArm>(
        Config{Scope::Segment, sorted, Store::Zstd, 19, Codes::Recency, leaf}));
    }
  }
  Register(std::make_unique<DictionaryArm>(Config{
    Scope::RowGroup, false, Store::Zstd, 19, Codes::Recency, Leaf::BinsFse}));
  for (const auto scope : {Scope::Segment, Scope::RowGroup}) {
    for (const uint8_t cache : {4, 16}) {
      for (const auto leaf : {Leaf::BinsHuf, Leaf::BinsFse}) {
        Register(std::make_unique<DictionaryArm>(
          Config{scope, false, Store::Zstd, 19, Codes::Mtf, leaf, cache}));
      }
    }
    for (const auto leaf : {Leaf::Bitpack, Leaf::BinsFse}) {
      Register(std::make_unique<DictionaryArm>(
        Config{scope, false, Store::Zstd, 19, Codes::MtfRuns, leaf, 4}));
    }
    for (const int level : {3, 9, 12, 15, 17, 19, 22}) {
      Register(std::make_unique<DictionaryArm>(Config{
        scope, false, Store::Zstd, level, Codes::MtfRuns, Leaf::BinsHuf, 4}));
    }
    for (const int level : {12, 19}) {
      Register(std::make_unique<DictionaryArm>(Config{
        scope, false, Store::Zstd, level, Codes::Auto, Leaf::BinsHuf, 4}));
    }
    for (const double lambda : {0.0, 0.05, 0.2, 1.0, 5.0}) {
      Register(std::make_unique<DictionaryArm>(Config{.scope = scope,
                                                      .sorted = false,
                                                      .store = Store::Zstd,
                                                      .level = 19,
                                                      .codes = Codes::Auto,
                                                      .leaf = Leaf::BinsHuf,
                                                      .lambda = lambda}));
    }
    for (const auto& [store, level] :
         {std::pair{Store::Raw, 0}, std::pair{Store::Fsst, 0},
          std::pair{Store::OnPair, 0}, std::pair{Store::Zstd, 3}}) {
      Register(std::make_unique<DictionaryArm>(
        Config{scope, false, store, level, Codes::Leaf, Leaf::Bitpack}));
    }
    for (const auto store : {Store::Raw, Store::Fsst, Store::OnPair}) {
      Register(std::make_unique<DictionaryArm>(Config{.scope = scope,
                                                      .sorted = false,
                                                      .store = store,
                                                      .level = 0,
                                                      .codes = Codes::Leaf,
                                                      .leaf = Leaf::Bitpack,
                                                      .indexed = true}));
    }
    for (const bool indexed : {false, true}) {
      Register(std::make_unique<DictionaryArm>(Config{.scope = scope,
                                                      .sorted = false,
                                                      .store = Store::OnPair,
                                                      .level = 0,
                                                      .codes = Codes::Leaf,
                                                      .leaf = Leaf::Bitpack,
                                                      .indexed = indexed,
                                                      .onpair_bits = 16}));
    }
    for (const uint8_t bits : {12, 16}) {
      for (const uint8_t coding : {1, 2, 3}) {
        Register(
          std::make_unique<DictionaryArm>(Config{.scope = scope,
                                                 .sorted = false,
                                                 .store = Store::OnPair,
                                                 .level = 0,
                                                 .codes = Codes::Leaf,
                                                 .leaf = Leaf::Bitpack,
                                                 .onpair_bits = bits,
                                                 .token_coding = coding}));
      }
    }
    for (const uint32_t restart : {16U, 128U, 1U << 30}) {
      Register(std::make_unique<DictionaryArm>(Config{.scope = scope,
                                                      .sorted = true,
                                                      .store = Store::Front,
                                                      .level = 0,
                                                      .codes = Codes::Leaf,
                                                      .leaf = Leaf::Bitpack,
                                                      .chunk = restart}));
    }
    for (const auto& [store, bits, indexed] :
         {std::tuple{Store::OnPair, uint8_t{16}, true},
          std::tuple{Store::OnPair, uint8_t{12}, true},
          std::tuple{Store::Raw, uint8_t{12}, true},
          std::tuple{Store::Zstd, uint8_t{12}, false}}) {
      Register(std::make_unique<DictionaryArm>(
        Config{.scope = scope,
               .sorted = false,
               .store = store,
               .level = store == Store::Zstd ? 19 : 0,
               .codes = Codes::SpeedAuto,
               .leaf = Leaf::Bitpack,
               .indexed = indexed,
               .onpair_bits = bits}));
    }
    for (const auto& [store, level] :
         {std::pair{Store::Brotli, 5}, std::pair{Store::Brotli, 11},
          std::pair{Store::Lz4, 9}, std::pair{Store::Lz4, 12}}) {
      for (const bool sorted : {false, true}) {
        Register(std::make_unique<DictionaryArm>(Config{
          scope, sorted, store, level, Codes::MtfRuns, Leaf::BinsHuf, 4}));
      }
    }
  }
  for (const auto codes : {Codes::Mtf, Codes::MtfRuns}) {
    Register(std::make_unique<DictionaryArm>(
      Config{Scope::Segment, false, Store::Ref, 19, codes, Leaf::BinsFse, 4}));
  }
  for (const auto& [chunk, ref_mib] :
       {std::pair{16U, 4U}, std::pair{64U, 4U}, std::pair{256U, 4U},
        std::pair{64U, 1U}, std::pair{64U, 16U}}) {
    Register(std::make_unique<DictionaryArm>(
      Config{Scope::Segment, true, Store::Ref, 19, Codes::MtfRuns,
             Leaf::BinsHuf, 4, chunk, ref_mib}));
  }
  Register(std::make_unique<DictionaryArm>(
    Config{Scope::RowGroup, true, Store::Ref, 19, Codes::MtfRuns, Leaf::BinsHuf,
           4, 64, 1}));
  return true;
}();

}  // namespace
}  // namespace codec_x
