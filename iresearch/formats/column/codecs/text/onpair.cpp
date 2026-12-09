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

#include "iresearch/formats/column/codecs/text/onpair.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstring>
#include <duckdb/common/helper.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <limits>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/bytes/byte_codec.hpp"
#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/frame_meta.hpp"
#include "iresearch/formats/column/codecs/text/dictionary_scan.tpp"
#include "iresearch/formats/column/codecs/text/plain_scan.tpp"
#include "iresearch/formats/column/codecs/text/segment_rows.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.hpp"
#include "iresearch/formats/column/codecs/text/string_tuning.hpp"
#include "iresearch/formats/column/codecs/tuning.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace irs::codecs::text::onpair {
namespace {

template<typename Rows>
class CompressionState final : public SortedCompressionState<Rows> {
  using Base = SortedCompressionState<Rows>;

 public:
  static constexpr ByteCodec kCodec = ByteCodec::OnPair;

  CompressionState(ColumnDataCheckpointData& data, DedupScratch& dedup)
    : Base{kCodec, data.type, dedup, data.tuning.strings,
           data.params.segment_target} {}

  void FinalizeCompress();

 private:
  using Base::_frames;
  using Base::_out;
  using Base::_rows;
  using Base::_target;
  using Base::Written;

  void Pack(std::span<const duckdb::string_t> entries,
            std::span<const uint32_t> lengths, size_t first, size_t end,
            uint64_t region);

  Codec _codec;
  std::string _side;
  std::vector<uint16_t> _codes;
};

std::string_view SymbolTable(const Header& h,
                             duckdb::const_data_ptr_t base) noexcept {
  return {reinterpret_cast<const char*>(base + h.off_symtab), h.symtab_size};
}

FrameMeta TokenFrame(const FrameMeta& m, uint8_t bits) noexcept {
  const auto stream = m.comp_len < kPadding ? 0 : m.comp_len - kPadding;
  return {m.first_entry, m.raw_len, 0,
          static_cast<uint32_t>(uint64_t{stream} * 8 / bits)};
}

template<typename Out>
IRS_FORCE_INLINE std::string_view DecodeEntry(
  const Table& table, ChainGroups& groups, PackedReader& counts,
  const FrameMeta& m, uint32_t f, uint32_t e, const char* data, Out& out) {
  const auto tokens = TokenFrame(m, table.Bits());
  const auto first = groups.EntryOffset(counts, tokens, f, e);
  const uint64_t count = counts.At(e);
  if (first + count > tokens.comp_len) [[unlikely]] {
    ThrowCorrupted("text", "entry is inconsistent");
  }
  const auto capacity = table.Capacity(count);
  auto* at = Reserve(out, capacity);
  const auto n =
    table.Decode(reinterpret_cast<const uint8_t*>(data) + m.comp_off, first,
                 count, at, capacity);
  if constexpr (std::is_same_v<Out, duckdb::ArenaAllocator>) {
    out.ShrinkHead(capacity - n);
  }
  return {at, n};
}

struct Fetch;

struct Scan : EntryScan {
  static constexpr ByteCodec kCodec = ByteCodec::OnPair;
  using Fetch = onpair::Fetch;

  template<typename Frames>
  Scan(const ColumnSegment&, const Frames& s) : EntryScan{s} {
    if (!table.Open(SymbolTable(s.header, s.base))) [[unlikely]] {
      ThrowCorrupted("text", "symbol table is inconsistent");
    }
  }

  template<typename Frames>
  void DecodeFrame(Frames& s, uint32_t f, char* out) {
    const auto& m = s.frames[f];
    const auto tokens = TokenFrame(m, table.Bits());
    const auto* stream =
      reinterpret_cast<const uint8_t*>(s.Data()) + m.comp_off;
    const auto end = s.FrameEnd(f);
    uint64_t token = 0;
    uint64_t off = 0;
    for (auto e = m.first_entry; e < end; ++e) {
      const uint64_t count = s.length_reader.At(e);
      if (token + count > tokens.comp_len) [[unlikely]] {
        ThrowCorrupted("text", "entry is inconsistent");
      }
      const auto n =
        table.Decode(stream, token, count, out + off, m.raw_len - off);
      const std::string_view v{out + off, n};
      s.Keep(e, v);
      off += n;
      token += count;
    }
    if (off != m.raw_len) [[unlikely]] {
      ThrowCorrupted("text", "frame is inconsistent");
    }
  }

  template<typename Frames, typename Out>
  std::string_view Decode(Frames& s, uint32_t e, uint32_t f, Out& out) {
    return DecodeEntry(table, groups, s.length_reader, s.frames[f], f, e,
                       s.Data(), out);
  }

  uint64_t HeapBytes() const noexcept {
    return entry_heap_bytes + table.Bytes();
  }

  Table table;
};

struct Fetch {
  void Reset(const Header&, duckdb::data_ptr_t) {
    groups.Clear();
    walked = 0;
  }

  uint64_t Walked() const noexcept { return walked; }

  uint64_t DecodedBytes() const noexcept { return 0; }

  void Emit(const ColumnSegment&, const Header& h, duckdb::data_ptr_t base,
            PackedReader& counts, uint32_t lo, const FrameMeta& f,
            uint32_t entry, duckdb::Vector& result, duckdb::idx_t result_idx,
            bool) {
    if (groups.Empty()) {
      Open(h, base);
    }
    const auto value =
      DecodeEntry(table, groups, counts, f, lo, entry,
                  reinterpret_cast<const char*>(base + h.off_data), buf);
    ++walked;
    auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
    out[result_idx] =
      duckdb::StringVector::AddStringOrBlob(result, value.data(), value.size());
  }

  void Open(const Header& h, duckdb::const_data_ptr_t base) {
    if (!table.Open(SymbolTable(h, base))) [[unlikely]] {
      ThrowCorrupted("text", "symbol table is inconsistent");
    }
    groups.Reset(h, base);
  }

  Table table;
  ChainGroups groups;
  std::string buf;
  uint64_t walked = 0;
};

constexpr double kTrainFraction = 0.15;
constexpr auto kPrefixes = [] {
  std::array<unsigned __int128, kMaxToken + 1> masks{};
  for (size_t len = 1; len <= kMaxToken; ++len) {
    masks[len] = ~static_cast<unsigned __int128>(0) << (8 * (kMaxToken - len));
  }
  return masks;
}();
constexpr uint64_t kTrainMinBytes = 64 * 1024;
constexpr uint8_t kMinThreshold = 2;
constexpr uint32_t kSingles = 256;
constexpr uint64_t kSign = uint64_t{1} << 63;

uint32_t PairKey(uint32_t left, uint32_t right) noexcept {
  return (left << 16) | right;
}

class Controller {
 public:
  Controller(uint32_t capacity, uint64_t budget) noexcept
    : _capacity{capacity},
      _budget{budget},
      _interval{std::max<uint32_t>(capacity / 128, 64)},
      _next{_interval} {}

  uint8_t Threshold() const noexcept { return _threshold; }

  bool Scan(uint64_t bytes) noexcept {
    _scanned += bytes;
    return _scanned > _budget;
  }

  void Created() noexcept {
    if (++_created < _next) {
      return;
    }
    const auto entries = _created - _created_at;
    const auto bytes = _scanned - _scanned_at;
    SDB_ASSERT(bytes > 0 && _capacity > _created);
    const double recent =
      static_cast<double>(entries) / static_cast<double>(bytes);
    const uint64_t entries_left = _capacity - _created;
    const uint64_t bytes_left = _budget > _scanned ? _budget - _scanned : 1;
    const double target =
      static_cast<double>(entries_left) / static_cast<double>(bytes_left);
    const double ratio = recent / target;
    if (ratio > 2.0) {
      SDB_ASSERT(_threshold < std::numeric_limits<uint8_t>::max());
      ++_threshold;
    } else if (ratio < 0.5 && _threshold > kMinThreshold) {
      --_threshold;
    }
    _created_at = _created;
    _scanned_at = _scanned;
    _next = _created + _interval;
  }

 private:
  uint32_t _capacity;
  uint64_t _budget;
  uint32_t _interval;
  uint32_t _next;
  uint32_t _created = 0;
  uint32_t _created_at = 0;
  uint64_t _scanned = 0;
  uint64_t _scanned_at = 0;
  uint8_t _threshold = kMinThreshold;
};

}  // namespace

bool Table::Open(std::string_view table) {
  if (table.size() < kSymbolTableHeader) {
    return false;
  }
  _bits = static_cast<uint8_t>(table[0]);
  const auto count =
    duckdb::Load<uint32_t>(reinterpret_cast<duckdb::const_data_ptr_t>(
      table.data() + sizeof(uint32_t)));
  if (_bits == 0 || _bits > 16 || count == 0 ||
      count > (uint64_t{1} << _bits)) {
    return false;
  }
  const auto rest = table.substr(kSymbolTableHeader);
  const auto nibbles = (uint64_t{count} + 1) / 2;
  if (rest.size() < nibbles) {
    return false;
  }
  const auto bytes = rest.substr(nibbles);
  _tokens.resize(count);
  auto* tokens = _tokens.data();
  const auto* lengths = reinterpret_cast<const uint8_t*>(rest.data());
  uint32_t at = 0;
  uint32_t t = 0;
  for (; t + 1 < count; t += 2) {
    const uint32_t packed = lengths[t / 2];
    const uint32_t lo = (packed & 0xF) + 1;
    const uint32_t hi = (packed >> 4) + 1;
    tokens[t] = at | (lo << 24);
    tokens[t + 1] = (at + lo) | (hi << 24);
    at += lo + hi;
  }
  if (t < count) {
    const uint32_t len = (lengths[t / 2] & 0xF) + 1;
    tokens[t] = at | (len << 24);
    at += len;
  }
  if (at != bytes.size()) {
    return false;
  }
  _bytes.resize_and_overwrite(bytes.size() + kMaxToken,
                              [&](char* out, size_t size) {
                                std::memcpy(out, bytes.data(), bytes.size());
                                std::memset(out + bytes.size(), 0, kMaxToken);
                                return size;
                              });
  _count = count;
  _mask = static_cast<uint32_t>((uint64_t{1} << _bits) - 1);
  return true;
}

void Table::Corrupted() { ThrowCorrupted("text", "entry is inconsistent"); }

Codec::Codec() = default;

void Codec::Reset() {
  _ids.clear();
  _keys.clear();
  _lens.clear();
  _pairs.clear();
  if (!_lengths) {
    _lengths = std::make_unique<std::array<uint16_t, 65536>>();
  }
  _lengths->fill(0);
  for (uint32_t b = 0; b < kSingles; ++b) {
    Insert(Key{b} << 120, 1);
  }
}

uint32_t Codec::Insert(Key key, uint32_t len) {
  const auto id = static_cast<uint32_t>(_keys.size());
  [[maybe_unused]] const auto [it, fresh] = _ids.try_emplace(
    Token{static_cast<uint64_t>(key >> 64), static_cast<uint64_t>(key), len},
    id);
  SDB_ASSERT(fresh);
  _keys.push_back(key);
  _lens.push_back(static_cast<uint8_t>(len));
  if (len > 1) {
    (*_lengths)[static_cast<uint32_t>(key >> 120) |
                ((static_cast<uint32_t>(key >> 112) & 0xFF) << 8)] |=
      static_cast<uint16_t>(1u << (len - 1));
  }
  return id;
}

Codec::Match Codec::Longest(const char* rest, size_t left) const {
  if (left > 1) {
    uint32_t lengths = (*_lengths)[static_cast<uint8_t>(rest[0]) |
                                   (static_cast<uint8_t>(rest[1]) << 8)] &
                       ((1u << std::min<size_t>(left, kMaxToken)) - 1);
    if (lengths > 1) {
      const auto key = KeyOf({rest, std::min<size_t>(left, kMaxToken)});
      do {
        const auto len = static_cast<uint32_t>(std::bit_width(lengths));
        const auto prefix = key & kPrefixes[len];
        if (const auto it =
              _ids.find(Token{static_cast<uint64_t>(prefix >> 64),
                              static_cast<uint64_t>(prefix), len});
            it != _ids.end()) {
          return {it->second, len};
        }
        lengths &= ~(1u << (len - 1));
      } while (lengths > 1);
    }
  }
  return {static_cast<uint8_t>(rest[0]), 1};
}

void Codec::Train(std::span<const duckdb::string_t> entries, uint64_t raw,
                  uint8_t bits) {
  Reset();
  const uint32_t cap = uint32_t{1} << bits;
  const uint64_t budget = std::min(
    raw, std::max<uint64_t>(
           static_cast<uint64_t>(static_cast<double>(raw) * kTrainFraction),
           kTrainMinBytes));
  Controller ctrl{cap - kSingles, budget};
  const uint64_t stride = std::max<uint64_t>(1, budget == 0 ? 1 : raw / budget);
  bool stop = false;
  for (uint64_t start = 0; start < stride && !stop; ++start) {
    for (uint64_t i = start; i < entries.size() && !stop; i += stride) {
      const auto& row = entries[i];
      const size_t size = row.GetSize();
      if (size == 0) {
        continue;
      }
      const char* data = row.GetData();
      auto prev = Longest(data, size);
      size_t pos = prev.len;
      if (ctrl.Scan(prev.len)) {
        stop = true;
        break;
      }
      while (pos < size) {
        const auto cur = Longest(data + pos, size - pos);
        if (ctrl.Scan(cur.len)) {
          stop = true;
          break;
        }
        const auto pair_len = prev.len + cur.len;
        if (pair_len <= kMaxToken) {
          const auto key = PairKey(prev.id, cur.id);
          auto& count = _pairs[key];
          SDB_ASSERT(count < std::numeric_limits<uint8_t>::max());
          ++count;
          if (count >= ctrl.Threshold()) {
            const auto id =
              Insert(KeyOf({data + pos - prev.len, pair_len}), pair_len);
            if (_keys.size() == cap) {
              stop = true;
              break;
            }
            ctrl.Created();
            _pairs.erase(key);
            prev = {id, pair_len};
            pos += cur.len;
            continue;
          }
        }
        prev = cur;
        pos += cur.len;
      }
    }
  }
  Finalize();
}

void Codec::Finalize() {
  const auto n = static_cast<uint32_t>(_keys.size());
  _order.resize(n);
  std::iota(_order.begin(), _order.end(), 0);
  absl::c_sort(_order, [&](uint32_t a, uint32_t b) {
    return _keys[a] != _keys[b] ? _keys[a] < _keys[b] : _lens[a] < _lens[b];
  });
  {
    std::vector<Key> keys(n);
    std::vector<uint8_t> lens(n);
    for (uint32_t t = 0; t < n; ++t) {
      keys[t] = _keys[_order[t]];
      lens[t] = _lens[_order[t]];
    }
    _keys = std::move(keys);
    _lens = std::move(lens);
  }
  _ids.clear();
  _pairs.clear();
  _bits = static_cast<uint8_t>(std::max<int>(1, std::bit_width(n - 1)));
  std::vector<uint32_t> firsts(65537, 0);
  for (uint32_t t = 0; t < n; ++t) {
    ++firsts[static_cast<uint32_t>(_keys[t] >> 112) + 1];
  }
  for (uint32_t p = 1; p < firsts.size(); ++p) {
    firsts[p] += firsts[p - 1];
  }
  const auto blocks = (n + kBlockKeys - 1) / kBlockKeys;
  _blocks.resize(blocks);
  for (auto& block : _blocks) {
    block.hi.fill(~uint64_t{0} ^ kSign);
    block.lo.fill(~uint64_t{0} ^ kSign);
  }
  for (uint32_t t = 0; t < n; ++t) {
    auto& block = _blocks[t / kBlockKeys];
    block.hi[t % kBlockKeys] = static_cast<uint64_t>(_keys[t] >> 64) ^ kSign;
    block.lo[t % kBlockKeys] = static_cast<uint64_t>(_keys[t]) ^ kSign;
  }
  _samples.resize(blocks);
  for (uint32_t b = 0; b < blocks; ++b) {
    _samples[b] = _keys[b * kBlockKeys];
  }
  _first_blocks.resize(firsts.size());
  for (size_t p = 0; p < firsts.size(); ++p) {
    _first_blocks[p] =
      static_cast<uint16_t>(firsts[p] == 0 ? 0 : (firsts[p] - 1) / kBlockKeys);
  }
  _paths.resize(n);
  _parents.resize(n);
  _stack.clear();
  const auto starts_with = [&](uint32_t t, uint32_t s) {
    return _lens[s] <= _lens[t] && (_keys[t] & kPrefixes[_lens[s]]) == _keys[s];
  };
  for (uint32_t t = 0; t < n; ++t) {
    while (!_stack.empty() && !starts_with(t, _stack.back())) {
      _stack.pop_back();
    }
    const auto own = static_cast<uint16_t>(1u << (_lens[t] - 1));
    if (_stack.empty()) {
      _parents[t] = static_cast<uint16_t>(t);
      _paths[t] = own;
    } else {
      _parents[t] = static_cast<uint16_t>(_stack.back());
      _paths[t] = _paths[_stack.back()] | own;
    }
    _stack.push_back(t);
  }
}

uint32_t Codec::Resolve(uint32_t q, uint32_t len) const noexcept {
  while (_lens[q] > len) {
    q = _parents[q];
  }
  return q;
}

Codec::Key Codec::KeyOf(std::string_view bytes) noexcept {
  if (bytes.size() >= kMaxToken) {
    return (Key{absl::big_endian::Load64(bytes.data())} << 64) |
           absl::big_endian::Load64(bytes.data() + 8);
  }
  char buf[kMaxToken] = {};
  std::memcpy(buf, bytes.data(), bytes.size());
  return (Key{absl::big_endian::Load64(buf)} << 64) |
         absl::big_endian::Load64(buf + 8);
}

void Codec::Encode(std::span<const duckdb::string_t> entries,
                   std::span<uint16_t> codes,
                   std::span<uint32_t> counts) const {
  constexpr size_t kLanes = 64;
  constexpr auto kShuffles = [] {
    std::array<std::array<uint8_t, kMaxToken>, kMaxToken + 1> shuffles{};
    for (size_t left = 0; left <= kMaxToken; ++left) {
      shuffles[left].fill(0x80);
      for (size_t i = 0; i < left; ++i) {
        shuffles[left][kMaxToken - 1 - i] =
          static_cast<uint8_t>(kMaxToken - left + i);
      }
    }
    return shuffles;
  }();
  struct alignas(kMaxToken) Tail {
    char bytes[kMaxToken];
  };
  std::array<Tail, kLanes> tails;
  std::array<const char*, kLanes> pos;
  std::array<const char*, kLanes> end;
  std::array<uint16_t*, kLanes> out;
  std::array<uint16_t*, kLanes> begin;
  std::array<uint32_t, kLanes> entry;
  alignas(32) std::array<uint64_t, kLanes> hi;
  alignas(32) std::array<uint64_t, kLanes> low;
  alignas(32) std::array<uint32_t, kLanes> lo;
  alignas(32) std::array<uint32_t, kLanes> n;
  const auto* samples = _samples.data();
  const auto* blocks = _blocks.data();
  const auto* first_blocks = _first_blocks.data();
  const auto* paths = _paths.data();
  const auto last = static_cast<uint32_t>(_keys.size() - 1);
  const auto rank = [](const Block& block, Key query) IRS_FORCE_INLINE {
#if defined(__AVX2__)
    const auto qh = _mm256_set1_epi64x(
      static_cast<int64_t>(static_cast<uint64_t>(query >> 64) ^ kSign));
    const auto ql = _mm256_set1_epi64x(
      static_cast<int64_t>(static_cast<uint64_t>(query) ^ kSign));
    const auto greater = [&](size_t at) IRS_FORCE_INLINE {
      const auto h = _mm256_load_si256(
        reinterpret_cast<const __m256i*>(block.hi.data() + at));
      const auto l = _mm256_load_si256(
        reinterpret_cast<const __m256i*>(block.lo.data() + at));
      return static_cast<unsigned>(_mm256_movemask_pd(_mm256_castsi256_pd(
        _mm256_or_si256(_mm256_cmpgt_epi64(h, qh),
                        _mm256_and_si256(_mm256_cmpeq_epi64(h, qh),
                                         _mm256_cmpgt_epi64(l, ql))))));
    };
    return static_cast<uint32_t>(kBlockKeys) -
           static_cast<uint32_t>(std::popcount(greater(0) | (greater(4) << 4)));
#else
    uint32_t r = 0;
    for (size_t i = 0; i < kBlockKeys; ++i) {
      const auto key = (Key{block.hi[i] ^ kSign} << 64) | (block.lo[i] ^ kSign);
      r += key <= query ? 1 : 0;
    }
    return r;
#endif
  };
  size_t next = 0;
  uint64_t offset = 0;
  const auto take = [&](size_t k) {
    while (next < entries.size()) {
      if (next + kLanes < entries.size()) {
        __builtin_prefetch(entries[next + kLanes].GetData());
      }
      const auto& value = entries[next];
      const auto size = value.GetSize();
      auto* at = codes.data() + offset;
      offset += size;
      if (size == 0) {
        counts[next++] = 0;
        continue;
      }
      if (size >= kMaxToken) {
        pos[k] = value.GetData();
      } else {
        pos[k] = tails[k].bytes + kMaxToken - size;
        std::memcpy(tails[k].bytes + kMaxToken - size, value.GetData(), size);
      }
      end[k] = pos[k] + size;
      out[k] = at;
      begin[k] = at;
      entry[k] = static_cast<uint32_t>(next++);
      return true;
    }
    return false;
  };
  const auto load = [&](size_t k) {
    const auto left = static_cast<size_t>(end[k] - pos[k]);
    const auto* from = left < kMaxToken ? end[k] - kMaxToken : pos[k];
    __builtin_prefetch(from + 64);
    const auto bytes = std::bit_cast<simd::U64x2>(simd::Lookup16(
      simd::Load<simd::U8x16>(from),
      simd::Load<simd::U8x16>(kShuffles[std::min(left, kMaxToken)].data())));
    hi[k] = bytes[1];
    low[k] = bytes[0];
    const auto prefix = static_cast<uint32_t>(bytes[1] >> 48);
    lo[k] = first_blocks[prefix];
    n[k] = first_blocks[prefix + 1] + 1U - first_blocks[prefix];
  };
  uint64_t active = 0;
  for (size_t k = 0; k < kLanes; ++k) {
    if (take(k)) {
      active |= uint64_t{1} << k;
      load(k);
    } else {
      hi[k] = 0;
      low[k] = 0;
      lo[k] = 0;
      n[k] = 1;
    }
  }
#if defined(__AVX2__)
  const auto* words = reinterpret_cast<const long long*>(samples);
  const auto sign = _mm256_set1_epi64x(std::numeric_limits<int64_t>::min());
  const auto pick = _mm256_setr_epi32(0, 2, 4, 6, 0, 2, 4, 6);
#endif
  while (active != 0) {
    uint64_t done = 0;
#if defined(__AVX2__)
    const auto ones = _mm_set1_epi32(1);
    for (size_t k = 0; k < kLanes; k += 4) {
      auto at = _mm_load_si128(reinterpret_cast<const __m128i*>(&lo[k]));
      auto count = _mm_load_si128(reinterpret_cast<const __m128i*>(&n[k]));
      const auto half = _mm_srli_epi32(count, 1);
      const auto mid = _mm_add_epi32(at, half);
      const auto index = _mm_slli_epi32(mid, 1);
      const auto key_lo =
        _mm256_xor_si256(_mm256_i32gather_epi64(words, index, 8), sign);
      const auto key_hi =
        _mm256_xor_si256(_mm256_i32gather_epi64(words + 1, index, 8), sign);
      const auto query_hi = _mm256_xor_si256(
        _mm256_load_si256(reinterpret_cast<const __m256i*>(&hi[k])), sign);
      const auto query_lo = _mm256_xor_si256(
        _mm256_load_si256(reinterpret_cast<const __m256i*>(&low[k])), sign);
      const auto le = _mm256_or_si256(
        _mm256_cmpgt_epi64(query_hi, key_hi),
        _mm256_andnot_si256(_mm256_cmpgt_epi64(key_lo, query_lo),
                            _mm256_cmpeq_epi64(query_hi, key_hi)));
      const auto take_mid =
        _mm256_castsi256_si128(_mm256_permutevar8x32_epi32(le, pick));
      at = _mm_blendv_epi8(at, mid, take_mid);
      count = _mm_sub_epi32(count, half);
      _mm_store_si128(reinterpret_cast<__m128i*>(&lo[k]), at);
      _mm_store_si128(reinterpret_cast<__m128i*>(&n[k]), count);
      done |= static_cast<uint64_t>(
                _mm_movemask_ps(_mm_castsi128_ps(_mm_cmpeq_epi32(count, ones))))
              << k;
    }
#else
    for (size_t k = 0; k < kLanes; ++k) {
      const auto half = n[k] / 2;
      const auto query = (Key{hi[k]} << 64) | low[k];
      lo[k] = samples[lo[k] + half] <= query ? lo[k] + half : lo[k];
      n[k] -= half;
      done |= uint64_t{n[k] == 1} << k;
    }
#endif
    done &= active;
    while (done != 0) {
      const auto k = static_cast<size_t>(std::countr_zero(done));
      done &= done - 1;
      const auto query = (Key{hi[k]} << 64) | low[k];
      const auto& block = blocks[lo[k]];
      const auto slot = rank(block, query) - 1;
      SDB_ASSERT(slot < kBlockKeys);
      const auto q = std::min<uint32_t>(
        lo[k] * static_cast<uint32_t>(kBlockKeys) + slot, last);
      const auto diff =
        ((Key{block.hi[slot] ^ kSign} << 64) | (block.lo[slot] ^ kSign)) ^
        query;
      const auto common =
        diff == 0 ? kMaxToken : static_cast<size_t>(std::countl_zero(diff) / 8);
      const auto left = static_cast<size_t>(end[k] - pos[k]);
      const auto fits =
        static_cast<uint32_t>(paths[q]) & ((1u << std::min(common, left)) - 1);
      const auto len = static_cast<uint32_t>(std::bit_width(fits));
      *out[k]++ = static_cast<uint16_t>(Resolve(q, len));
      pos[k] += len;
      if (pos[k] == end[k]) {
        counts[entry[k]] = static_cast<uint32_t>(out[k] - begin[k]);
        if (!take(k)) {
          active &= ~(uint64_t{1} << k);
          lo[k] = 0;
          n[k] = 1;
          continue;
        }
      }
      load(k);
    }
  }
}

void Codec::ReleaseTraining() noexcept {
  _ids = {};
  _lengths.reset();
  _order = {};
  _pairs = {};
  _stack = {};
}

void Codec::Export(std::string& table) const {
  table.assign(kSymbolTableHeader, '\0');
  table[0] = static_cast<char>(_bits);
  duckdb::Store<uint32_t>(
    static_cast<uint32_t>(_lens.size()),
    duckdb::data_ptr_cast(table.data() + sizeof(uint32_t)));
  const auto nibbles = (_lens.size() + 1) / 2;
  const auto at = table.size();
  table.resize(at + nibbles, '\0');
  for (size_t t = 0; t < _lens.size(); ++t) {
    table[at + t / 2] =
      static_cast<char>(static_cast<uint8_t>(table[at + t / 2]) |
                        ((_lens[t] - 1) << (4 * (t % 2))));
  }
  for (size_t t = 0; t < _lens.size(); ++t) {
    char bytes[kMaxToken];
    absl::big_endian::Store64(bytes, static_cast<uint64_t>(_keys[t] >> 64));
    absl::big_endian::Store64(bytes + 8, static_cast<uint64_t>(_keys[t]));
    table.append(bytes, _lens[t]);
  }
}

namespace {

template<typename Rows>
void CompressionState<Rows>::FinalizeCompress() {
  this->Sort();
  const auto lengths = _rows.Lengths();
  const auto rows = _rows.View();
  const auto entries = rows.entries;
  const auto first_entry = rows.first_entry;
  _codec.Train(entries, rows.raw);
  uint64_t total = 0;
  for (const auto& entry : entries) {
    total += entry.GetSize();
  }
  _codes.resize(total);
  _codec.Encode(entries, _codes, lengths);
  _frames.clear();
  uint32_t max_codes = 0;
  uint64_t frame_raw = 0;
  size_t frame_first = 0;
  uint64_t frame_region = 0;
  uint64_t region = 0;
  const auto close = [&](size_t end) {
    const auto at = Written();
    Pack(entries, lengths, frame_first, end, frame_region);
    _frames.emplace_back(static_cast<uint32_t>(frame_first + first_entry),
                         static_cast<uint32_t>(frame_raw),
                         static_cast<uint32_t>(at),
                         static_cast<uint32_t>(Written() - at));
  };
  for (size_t i = 0; i < entries.size(); ++i) {
    const auto size = entries[i].GetSize();
    if (frame_raw != 0 && frame_raw + size > kFsstFrameRawBytes) {
      close(i);
      frame_raw = 0;
      frame_first = i;
      frame_region = region;
    }
    max_codes = std::max(max_codes, lengths[i]);
    frame_raw += size;
    region += size;
  }
  if (!entries.empty()) {
    close(entries.size());
  }
  _codec.Export(_side);
  RecordRatio(this->History(), rows.raw, Written() + _side.size(), _target);
  _rows.Write(
    {
      .codec = kCodec,
      .frames = _frames,
      .max_length = max_codes,
      .symtab = _side,
    },
    *_out);
}

template<typename Rows>
void CompressionState<Rows>::Pack(std::span<const duckdb::string_t> entries,
                                  std::span<const uint32_t> lengths,
                                  size_t first, size_t end, uint64_t region) {
  const auto bits = _codec.Bits();
  uint64_t count = 0;
  for (auto e = first; e < end; ++e) {
    count += lengths[e];
  }
  const uint64_t bytes = (count * bits + 7) / 8;
  auto* out = _out->bytes.Extend(bytes + kPadding);
  uint64_t acc = 0;
  uint32_t fill = 0;
  for (auto e = first; e < end; ++e) {
    const auto* codes = _codes.data() + region;
    for (uint32_t c = 0; c < lengths[e]; ++c) {
      acc |= uint64_t{codes[c]} << fill;
      fill += bits;
      while (fill >= 8) {
        *out++ = static_cast<char>(acc & 0xFF);
        acc >>= 8;
        fill -= 8;
      }
    }
    region += entries[e].GetSize();
  }
  if (fill != 0) {
    *out++ = static_cast<char>(acc & 0xFF);
  }
  std::memset(out, 0, kPadding);
}

}  // namespace
}  // namespace irs::codecs::text::onpair
namespace irs::codecs {

constinit const Codec kOnPairCodec =
  text::StringCodec<text::PlainScan<text::onpair::Scan>,
                    text::onpair::CompressionState<text::PlainRows>>();

constinit const Codec kDictOnPairCodec =
  text::StringCodec<text::DictionaryScan<text::onpair::Scan>,
                    text::onpair::CompressionState<text::DictionaryRows>>();

}  // namespace irs::codecs
