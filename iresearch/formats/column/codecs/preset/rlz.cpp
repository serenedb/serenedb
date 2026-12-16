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
#include <absl/strings/str_split.h>
#include <immintrin.h>

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <exception>
#include <queue>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#include "iresearch/formats/column/codecs/preset/preset.hpp"
#include "iresearch/formats/column/codecs/text/onpair.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>

namespace irs::codecs::preset {

char* Arena::Allocate(size_t size, size_t slack) {
  const auto need = size + slack;
  while (_chunk < _chunks.size() && _used + need > _sizes[_chunk]) {
    ++_chunk;
    _used = 0;
  }
  if (_chunk == _chunks.size()) {
    const auto bytes = std::max(kChunk, need);
    _chunks.push_back(std::make_unique<char[]>(bytes));
    _sizes.push_back(bytes);
    _used = 0;
  }
  auto* at = _chunks[_chunk].get() + _used;
  _used += size;
  return at;
}

namespace {

constexpr uint8_t kVersion = 5;
constexpr uint64_t kMinLen = 3;
constexpr size_t kSlack = 32;
constexpr uint32_t kEmpty = UINT32_MAX;
constexpr size_t kSelfMin = 32;
constexpr size_t kNice = 128;
constexpr size_t kAhead = 4;
constexpr size_t kGram = 8;
constexpr size_t kPiece = 256;
constexpr size_t kExtend = 4;
constexpr size_t kGap = 16;
constexpr uint64_t kGramBudget = uint64_t{16} << 20;
constexpr size_t kMinReference = 256;
constexpr double kSeqBits = 3;
constexpr uint64_t kBitpackWindow = 32;

uint64_t Load64(const void* p) noexcept {
  uint64_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

uint32_t Load32(const void* p) noexcept {
  uint32_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

double Bits(uint64_t v) noexcept {
  return static_cast<double>(std::bit_width(v));
}

uint64_t NearOf(uint32_t bits) noexcept {
  return bits == 0 ? 0 : (uint64_t{1} << std::min(bits, 30U)) - 1;
}

size_t MatchLength(const uint8_t* a, const uint8_t* b, size_t limit) noexcept {
  for (size_t n = 0; n < limit; n += 8) {
    const auto x = Load64(a + n) ^ Load64(b + n);
    if (x != 0) {
      return std::min<size_t>(n + std::countr_zero(x) / 8, limit);
    }
  }
  return limit;
}

uint32_t GramHash(const uint8_t* p, unsigned k, unsigned bits) noexcept {
  constexpr uint64_t kMul = 0x9E3779B97F4A7C15ULL;
  if (k <= 8) {
    return static_cast<uint32_t>(((Load64(p) << (64 - 8 * k)) * kMul) >>
                                 (64 - bits));
  }
  const auto high = Load64(p + 8) << (128 - 8 * k);
  return static_cast<uint32_t>(
    ((Load64(p) * kMul) ^ (high * 0xC2B2AE3D27D4EB4FULL)) >> (64 - bits));
}

class Matcher {
 public:
  void Init(unsigned k, unsigned chain, size_t capacity) {
    _k = k;
    _chain = chain;
    _bits = std::clamp<unsigned>(std::bit_width(capacity), 10, 22);
    _head.assign(size_t{1} << _bits, kEmpty);
    _next.resize(std::max<size_t>(capacity, 1));
  }

  void Bind(const uint8_t* data, size_t size) noexcept {
    _data = data;
    _size = size;
  }

  size_t Positions() const noexcept { return _size >= _k ? _size - _k + 1 : 0; }

  void Insert(size_t pos) noexcept {
    auto& head = _head[Hash(_data + pos)];
    _next[pos] = head;
    head = static_cast<uint32_t>(pos);
  }

  void Erase(size_t count) noexcept {
    for (size_t pos = 0; pos < count; ++pos) {
      _head[Hash(_data + pos)] = kEmpty;
    }
  }

  unsigned K() const noexcept { return _k; }

  template<typename Visit>
  size_t Find(const uint8_t* target, size_t avail, Visit&& visit) const {
    if (avail < _k) {
      return 0;
    }
    size_t best = 0;
    auto p = _head[Hash(target)];
    for (unsigned walk = 0; p != kEmpty && walk < _chain;
         ++walk, p = _next[p]) {
      if (_data[p] != target[0]) {
        continue;
      }
      const auto len =
        MatchLength(_data + p, target, std::min<size_t>(avail, _size - p));
      if (len < _k) {
        continue;
      }
      visit(p, len);
      best = std::max(best, len);
      if (len >= kNice || len == avail) {
        break;
      }
    }
    return best;
  }

 private:
  uint32_t Hash(const uint8_t* p) const noexcept {
    return GramHash(p, _k, _bits);
  }

  const uint8_t* _data = nullptr;
  size_t _size = 0;
  unsigned _k = 5;
  unsigned _chain = 32;
  unsigned _bits = 10;
  std::vector<uint32_t> _head;
  std::vector<uint32_t> _next;
};

class Index {
 public:
  void Build(const uint8_t* data, size_t size, unsigned k, unsigned chain) {
    _data = data;
    _size = size;
    _k = k;
    _chain = chain;
    const auto positions = std::min<size_t>(size >= k ? size - k + 1 : 0,
                                            size_t{1} << kPositionBits);
    _bits = static_cast<unsigned>(std::max<int>(
      kMinRowBits,
      static_cast<int>(std::bit_width(positions / kRowSlots)) - 1));
    _rows.assign(size_t{1} << _bits, Row{});
    std::vector<uint8_t> fill(_rows.size(), 0);
    for (size_t p = 0; p < positions; ++p) {
      const auto h = GramHash(data + p, _k, _bits + kTagBits);
      const auto r = h >> kTagBits;
      if (fill[r] < kRowSlots) {
        _rows[r].slots[fill[r]++] =
          kValid | ((h & kTagMask) << kPositionBits) | static_cast<uint32_t>(p);
      }
    }
  }

  unsigned K() const noexcept { return _k; }

  void Prefetch(const uint8_t* target) const noexcept {
    __builtin_prefetch(_rows.data() +
                       (GramHash(target, _k, _bits + kTagBits) >> kTagBits));
  }

  template<typename Visit>
  size_t Find(const uint8_t* target, size_t avail, Visit&& visit) const {
    if (avail < _k) {
      return 0;
    }
    const auto h = GramHash(target, _k, _bits + kTagBits);
    const auto& row = _rows[h >> kTagBits];
    const auto key = _mm256_set1_epi32(
      static_cast<int>(kValid | ((h & kTagMask) << kPositionBits)));
    const auto high = _mm256_set1_epi32(static_cast<int>(~kPositionMask));
    const auto* v = reinterpret_cast<const __m256i*>(row.slots.data());
    const auto lo =
      _mm256_cmpeq_epi32(_mm256_and_si256(_mm256_load_si256(v), high), key);
    const auto hi =
      _mm256_cmpeq_epi32(_mm256_and_si256(_mm256_load_si256(v + 1), high), key);
    auto hits =
      static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(lo))) |
      (static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(hi))) << 8);
    size_t best = 0;
    for (unsigned walk = 0; hits != 0 && walk < _chain; ++walk) {
      const auto p = row.slots[std::countr_zero(hits)] & kPositionMask;
      hits &= hits - 1;
      const auto len =
        MatchLength(_data + p, target, std::min<size_t>(avail, _size - p));
      if (len < _k) {
        continue;
      }
      visit(p, len);
      best = std::max(best, len);
      if (len >= kNice || len == avail) {
        break;
      }
    }
    return best;
  }

 private:
  static constexpr unsigned kRowSlots = 16;
  static constexpr unsigned kMinRowBits = 4;
  static constexpr unsigned kTagBits = 8;
  static constexpr unsigned kPositionBits = 23;
  static constexpr uint32_t kTagMask = (uint32_t{1} << kTagBits) - 1;
  static constexpr uint32_t kPositionMask = (uint32_t{1} << kPositionBits) - 1;
  static constexpr uint32_t kValid = uint32_t{1} << 31;

  struct alignas(64) Row {
    std::array<uint32_t, kRowSlots> slots{};
  };

  const uint8_t* _data = nullptr;
  size_t _size = 0;
  unsigned _k = 5;
  unsigned _chain = 32;
  unsigned _bits = kMinRowBits;
  std::vector<Row> _rows;
};

struct Pick {
  uint64_t addr = 0;
  size_t len = 0;
  double value = 0;
};

struct Streams {
  std::vector<uint64_t> lits;
  std::vector<uint64_t> lens;
  std::vector<uint64_t> offs;
  std::string bytes;
  uint64_t near = 0;
  uint64_t intra = 0;
  uint64_t copied = 0;
};

unsigned MinMatch(const RlzParams& params) noexcept {
  return std::clamp<unsigned>(params.min_match, 4, 8);
}

std::vector<Index> Levels(const RlzParams& params, std::string_view ref) {
  std::vector<unsigned> ks;
  if (params.deep) {
    ks = {16, 8};
  }
  if (ks.empty() || ks.back() != MinMatch(params)) {
    ks.push_back(MinMatch(params));
  }
  std::vector<Index> levels(ks.size());
  for (size_t level = 0; level < ks.size(); ++level) {
    levels[level].Build(reinterpret_cast<const uint8_t*>(ref.data()),
                        ref.size(), ks[level], params.chain);
  }
  return levels;
}

struct Prices {
  std::array<double, 256> lit{};
  std::array<double, 256> len{};
  std::array<double, 65> near{};
  std::vector<double> far;
  unsigned shift = 0;
  double intra = 0;
  double seq = kSeqBits;

  double Len(size_t n) const noexcept {
    const auto v = n - kMinLen;
    return v < 255 ? len[v] : len[255] + 2 * Bits(v - 255);
  }
  double Near(uint64_t d) const noexcept { return near[std::bit_width(d)]; }
  double Far(uint64_t addr, uint64_t ref_size) const noexcept {
    return addr < ref_size ? far[addr >> shift] : intra;
  }
};

double Cost(uint64_t count, double total) noexcept {
  return std::log2((total + 1) / (static_cast<double>(count) + 0.5));
}

Prices ModelPrices(std::span<const std::string_view> values, uint64_t ref_size,
                   size_t capacity, uint64_t far, bool hot) {
  Prices p;
  std::array<uint64_t, 256> counts{};
  uint64_t total = 0;
  for (const auto& v : values) {
    for (const auto c : v) {
      ++counts[static_cast<uint8_t>(c)];
    }
    total += v.size();
  }
  for (size_t b = 0; b < 256; ++b) {
    p.lit[b] =
      std::clamp(Cost(counts[b], static_cast<double>(total)), 1.0, 16.0);
  }
  for (size_t v = 0; v < p.len.size(); ++v) {
    p.len[v] = 1 + 2 * Bits(v);
  }
  for (size_t k = 0; k < p.near.size(); ++k) {
    p.near[k] = 1 + 1.5 * static_cast<double>(k);
  }
  const auto far_bits = 1 + Bits(ref_size + capacity + far);
  const auto width = static_cast<unsigned>(std::bit_width(ref_size));
  p.shift = width > 12 ? width - 12 : 0;
  p.far.resize((ref_size >> p.shift) + 1);
  for (size_t b = 0; b < p.far.size(); ++b) {
    p.far[b] = hot ? std::min(far_bits, 4 + Bits(b << p.shift)) : far_bits;
  }
  p.intra = far_bits;
  return p;
}

void Calibrate(Prices& p, const Streams& s, uint64_t ref_size, uint64_t far,
               size_t capacity) {
  std::array<uint64_t, 256> bytes{};
  for (const auto c : s.bytes) {
    ++bytes[static_cast<uint8_t>(c)];
  }
  const auto literals = static_cast<double>(s.bytes.size());
  for (size_t b = 0; b < 256; ++b) {
    p.lit[b] = std::min(Cost(bytes[b], literals), 16.0);
  }
  const auto matches = static_cast<double>(s.lens.size());
  std::array<uint64_t, 256> lens{};
  for (const auto v : s.lens) {
    ++lens[std::min<uint64_t>(v, 255)];
  }
  for (size_t v = 0; v < 256; ++v) {
    p.len[v] = Cost(lens[v], matches);
  }
  std::array<uint64_t, 65> near{};
  std::vector<uint64_t> buckets(p.far.size());
  uint64_t intra = 0;
  for (const auto latent : s.offs) {
    if (latent < far) {
      const auto d = UnZigZag(latent);
      ++near[std::bit_width(static_cast<uint64_t>(d < 0 ? -d : d))];
    } else if (latent - far < ref_size) {
      ++buckets[(latent - far) >> p.shift];
    } else {
      ++intra;
    }
  }
  for (size_t k = 0; k < near.size(); ++k) {
    p.near[k] = Cost(near[k], matches) + static_cast<double>(k);
  }
  for (size_t b = 0; b < buckets.size(); ++b) {
    p.far[b] = Cost(buckets[b], matches) + p.shift;
  }
  p.intra = Cost(intra, matches) + Bits(capacity);
  std::array<uint64_t, 512> entries{};
  for (const auto v : s.lits) {
    ++entries[std::min<uint64_t>(v, 511)];
  }
  double h = 0;
  const auto n = static_cast<double>(s.lits.size());
  for (const auto c : entries) {
    if (c != 0) {
      const auto q = static_cast<double>(c) / n;
      h -= q * std::log2(q);
    }
  }
  p.seq = h;
}

class Parser {
 public:
  Parser(const RlzParams& params, std::string_view ref,
         std::span<const Index> levels, size_t capacity, const Prices& prices,
         bool self)
    : _ref{reinterpret_cast<const uint8_t*>(ref.data())},
      _ref_size{ref.size()},
      _refs{levels},
      _prices{prices},
      _near{NearOf(params.near_bits)},
      _far{2 * NearOf(params.near_bits) + 1},
      _window{params.window},
      _lazy{params.lazy},
      _optimal{params.optimal},
      _self{self},
      _skip{params.skip} {
    if (_self) {
      _selfs.Init(MinMatch(params), params.chain, capacity);
    }
    _buf.reserve(capacity + kSlack);
  }

  void Parse(std::string_view value, Streams& out) {
    if (_inserted != 0) {
      _selfs.Erase(_inserted);
      _inserted = 0;
    }
    _buf.assign(value);
    _buf.append(kSlack, '\0');
    const auto end = value.size();
    const auto* s = reinterpret_cast<const uint8_t*>(_buf.data());
    _litsum.resize(end + 1);
    _litsum[0] = 0;
    for (size_t j = 0; j < end; ++j) {
      _litsum[j + 1] = _litsum[j] + _prices.lit[s[j]];
    }
    const bool self = _self && end >= kSelfMin;
    _insertable = 0;
    if (self) {
      _selfs.Bind(s, end);
      _insertable = _selfs.Positions();
    }
    _have_prev = false;
    _prev_end = 0;
    if (_optimal) {
      ParseOptimal(s, end, self, out);
      return;
    }
    size_t pos = 0;
    size_t lit_start = 0;
    size_t misses = 0;
    while (pos + kMinLen <= end) {
      Insert(pos);
      for (const auto& level : _refs) {
        level.Prefetch(s + pos + kAhead);
      }
      auto pick = Best(s, end, pos, lit_start, self);
      if (pick.len == 0) {
        pos += 1 + (misses++ >> std::min(_skip, 63U));
        continue;
      }
      misses = 0;
      for (int step = 0; _lazy && step < 2 && pos + 1 + kMinLen <= end;
           ++step) {
        Insert(pos + 1);
        const auto next = Best(s, end, pos + 1, lit_start, self);
        if (next.value <= pick.value + _prices.lit[s[pos]]) {
          break;
        }
        ++pos;
        pick = next;
      }
      while (pos > lit_start && Extends(pick.addr, s, pos)) {
        --pos;
        --pick.addr;
        ++pick.len;
      }
      Emit(s, lit_start, pos - lit_start, pick, out);
      pos += pick.len;
      lit_start = pos;
    }
    out.lits.push_back((static_cast<uint64_t>(end - lit_start) << 1) | 1);
    out.bytes.append(reinterpret_cast<const char*>(s) + lit_start,
                     end - lit_start);
  }

 private:
  struct Node {
    double cost = 0;
    uint64_t addr = 0;
    uint64_t prev_end = 0;
    uint32_t from = 0;
    uint32_t len = 0;
    uint32_t lit_start = 0;
    bool have_prev = false;
  };

  struct Candidate {
    uint64_t addr = 0;
    size_t len = 0;
    double cost = 0;
  };

  void Insert(size_t upto) {
    for (upto = std::min(upto, _insertable); _inserted < upto; ++_inserted) {
      _selfs.Insert(_inserted);
    }
  }

  void Relax(size_t to, const Node& node) {
    if (node.cost < _nodes[to].cost) {
      _nodes[to] = node;
    }
  }

  void ParseOptimal(const uint8_t* s, size_t end, bool self, Streams& out) {
    constexpr size_t kShortLen = 32;
    constexpr size_t kSkipSearch = 24;
    constexpr size_t kCarry = 8;
    _nodes.assign(end + 1, Node{.cost = 1e300});
    _nodes[0] = Node{};
    _carry.clear();
    for (size_t j = 0; j < end; ++j) {
      const auto cur = _nodes[j];
      Relax(j + 1, Node{.cost = cur.cost + _prices.lit[s[j]],
                        .prev_end = cur.prev_end,
                        .from = static_cast<uint32_t>(j),
                        .lit_start = cur.lit_start,
                        .have_prev = cur.have_prev});
      if (j + kMinLen > end) {
        continue;
      }
      Insert(j);
      const auto expected = cur.prev_end + (j - cur.lit_start);
      const bool near = cur.have_prev && _near != 0;
      _cands.clear();
      size_t carried = 0;
      for (const auto& c : _carry) {
        if (c.len > kMinLen) {
          _cands.push_back(
            {c.addr + 1, c.len - 1, OffsetBits(c.addr + 1, expected, near)});
          carried = std::max(carried, c.len - 1);
        }
      }
      if (carried < kSkipSearch) {
        Collect(s, end, j, expected, cur.prev_end, near, self,
                [&](uint64_t addr, size_t len, double cost) {
                  _cands.push_back({addr, len, cost});
                });
      }
      absl::c_sort(_cands, [](const Candidate& a, const Candidate& b) {
        return a.cost < b.cost;
      });
      size_t covered = kMinLen - 1;
      for (const auto& c : _cands) {
        if (c.len <= covered) {
          continue;
        }
        const auto base = cur.cost + _prices.seq + c.cost;
        for (auto l = covered + 1; l <= c.len; ++l) {
          if (l > kShortLen && l != c.len) {
            l = c.len - 1;
            continue;
          }
          Relax(j + l, Node{.cost = base + _prices.Len(l),
                            .addr = c.addr,
                            .prev_end = c.addr + l,
                            .from = static_cast<uint32_t>(j),
                            .len = static_cast<uint32_t>(l),
                            .lit_start = static_cast<uint32_t>(j + l),
                            .have_prev = true});
        }
        covered = c.len;
      }
      absl::c_sort(_cands, [](const Candidate& a, const Candidate& b) {
        return a.len > b.len;
      });
      _carry.assign(_cands.begin(),
                    _cands.begin() + std::min(_cands.size(), kCarry));
    }
    _path.clear();
    for (auto t = end; t != 0; t = _nodes[t].from) {
      if (_nodes[t].len != 0) {
        _path.push_back(static_cast<uint32_t>(t));
      }
    }
    size_t lit_start = 0;
    for (auto it = _path.rbegin(); it != _path.rend(); ++it) {
      const auto& node = _nodes[*it];
      Emit(s, lit_start, node.from - lit_start, Pick{node.addr, node.len, 0},
           out);
      lit_start = *it;
    }
    out.lits.push_back((static_cast<uint64_t>(end - lit_start) << 1) | 1);
    out.bytes.append(reinterpret_cast<const char*>(s) + lit_start,
                     end - lit_start);
  }

  size_t Length(uint64_t addr, const uint8_t* s, size_t end,
                size_t pos) const noexcept {
    if (addr < _ref_size) {
      return MatchLength(_ref + addr, s + pos,
                         std::min<size_t>(end - pos, _ref_size - addr));
    }
    const auto j = addr - _ref_size;
    return j < pos ? MatchLength(s + j, s + pos, end - pos) : 0;
  }

  bool Extends(uint64_t addr, const uint8_t* s, size_t pos) const noexcept {
    if (addr < _ref_size) {
      return addr != 0 && _ref[addr - 1] == s[pos - 1];
    }
    const auto j = addr - _ref_size;
    return j != 0 && s[j - 1] == s[pos - 1];
  }

  double OffsetBits(uint64_t addr, uint64_t expected,
                    bool near) const noexcept {
    auto cost = _prices.Far(addr, _ref_size);
    if (near) {
      const auto d = addr > expected ? addr - expected : expected - addr;
      if (d <= _near) {
        cost = std::min(cost, _prices.Near(d));
      }
    }
    return cost;
  }

  template<typename Visit>
  void Collect(const uint8_t* s, size_t end, size_t pos, uint64_t expected,
               uint64_t prev_end, bool near, bool self, Visit&& visit) const {
    const auto avail = end - pos;
    size_t longest = 0;
    const auto consider = [&](uint64_t addr, size_t len) {
      if (len >= kMinLen) {
        longest = std::max(longest, len);
        visit(addr, len, OffsetBits(addr, expected, near));
      }
    };
    if (near) {
      consider(expected, Length(expected, s, end, pos));
      if (prev_end != expected) {
        consider(prev_end, Length(prev_end, s, end, pos));
      }
      if (_window != 0 && avail >= kMinLen) {
        const auto head = Load32(s + pos) & 0xFFFFFF;
        const auto lo = expected > _window ? expected - _window : 0;
        for (auto q = lo; q <= expected + _window; ++q) {
          const uint8_t* src;
          if (q < _ref_size) {
            src = _ref + q;
          } else if (q - _ref_size < pos) {
            src = s + (q - _ref_size);
          } else {
            break;
          }
          if ((Load32(src) & 0xFFFFFF) == head) {
            consider(q, Length(q, s, end, pos));
          }
        }
      }
      if (longest >= kNice || longest == avail) {
        return;
      }
    }
    size_t found = 0;
    for (const auto& level : _refs) {
      found = std::max(found, level.Find(s + pos, avail, consider));
      if (found >= level.K()) {
        break;
      }
    }
    if (self) {
      _selfs.Find(s + pos, avail,
                  [&](size_t p, size_t len) { consider(_ref_size + p, len); });
    }
  }

  Pick Best(const uint8_t* s, size_t end, size_t pos, size_t lit_start,
            bool self) const {
    Pick best;
    Collect(s, end, pos, _prev_end + (pos - lit_start), _prev_end,
            _have_prev && _near != 0, self,
            [&](uint64_t addr, size_t len, double cost) {
              const auto value = _litsum[pos + len] - _litsum[pos] - cost -
                                 _prices.Len(len) - _prices.seq;
              if (value > best.value) {
                best = {addr, len, value};
              }
            });
    return best;
  }

  void Emit(const uint8_t* s, size_t lit_start, size_t ll, const Pick& pick,
            Streams& out) {
    out.lits.push_back(static_cast<uint64_t>(ll) << 1);
    out.bytes.append(reinterpret_cast<const char*>(s) + lit_start, ll);
    out.lens.push_back(pick.len - kMinLen);
    const auto delta = static_cast<int64_t>(pick.addr - (_prev_end + ll));
    const auto mag = static_cast<uint64_t>(delta < 0 ? -delta : delta);
    if (_have_prev && _near != 0 && mag <= _near &&
        _prices.Near(mag) <= _prices.Far(pick.addr, _ref_size)) {
      out.offs.push_back(ZigZag(delta));
      ++out.near;
    } else {
      out.offs.push_back(_far + pick.addr);
    }
    out.intra += pick.addr >= _ref_size ? 1 : 0;
    out.copied += pick.len;
    _prev_end = pick.addr + pick.len;
    _have_prev = true;
  }

  const uint8_t* _ref;
  size_t _ref_size;
  std::span<const Index> _refs;
  const Prices& _prices;
  uint64_t _near;
  uint64_t _far;
  uint64_t _window;
  bool _lazy;
  bool _optimal;
  bool _self;
  uint32_t _skip;
  Matcher _selfs;
  std::string _buf;
  std::vector<double> _litsum;
  size_t _inserted = 0;
  size_t _insertable = 0;
  bool _have_prev = false;
  uint64_t _prev_end = 0;
  std::vector<Node> _nodes;
  std::vector<Candidate> _cands;
  std::vector<Candidate> _carry;
  std::vector<uint32_t> _path;
};

unsigned SampleBits(uint64_t raw) noexcept {
  unsigned bits = 0;
  while ((raw >> bits) > kGramBudget) {
    ++bits;
  }
  return bits;
}

bool Sampled(uint64_t gram, unsigned sample) noexcept {
  return sample == 0 || ((gram * 0x9E3779B97F4A7C15ULL) >> (64 - sample)) == 0;
}

void GramsOf(std::string_view s, unsigned sample, std::vector<uint64_t>& out) {
  out.clear();
  for (size_t j = 0; j + kGram <= s.size(); ++j) {
    const auto g = Load64(s.data() + j);
    if (Sampled(g, sample)) {
      out.push_back(g);
    }
  }
  absl::c_sort(out);
  out.erase(std::ranges::unique(out).begin(), out.end());
}

std::string CoverageReference(std::span<const std::string_view> values,
                              uint64_t raw, size_t target, double cover,
                              bool segments, bool hot) {
  const auto sample = SampleBits(raw);
  const auto scale = static_cast<double>(uint64_t{1} << sample);
  containers::FlatHashMap<uint64_t, uint32_t> counts;
  std::vector<uint64_t> grams;
  for (const auto& v : values) {
    GramsOf(v, sample, grams);
    for (const auto g : grams) {
      ++counts[g];
    }
  }
  struct Piece {
    uint32_t value;
    uint32_t offset;
    uint32_t size;
  };
  std::vector<Piece> pieces;
  for (uint32_t i = 0; i < values.size(); ++i) {
    const auto v = values[i];
    const auto n = v.size();
    if (!segments) {
      for (size_t off = 0; off < n; off += kPiece) {
        pieces.push_back({i, static_cast<uint32_t>(off),
                          static_cast<uint32_t>(std::min(kPiece, n - off))});
      }
      continue;
    }
    size_t first = SIZE_MAX;
    size_t last = 0;
    const auto flush = [&] {
      if (first == SIZE_MAX) {
        return;
      }
      const auto begin = first > kExtend ? first - kExtend : 0;
      const auto end = std::min(n, last + kGram + kExtend);
      pieces.push_back(
        {i, static_cast<uint32_t>(begin), static_cast<uint32_t>(end - begin)});
      first = SIZE_MAX;
    };
    for (size_t j = 0; j + kGram <= n; ++j) {
      const auto g = Load64(v.data() + j);
      if (!Sampled(g, sample)) {
        continue;
      }
      if (const auto it = counts.find(g);
          it == counts.end() || it->second < 2) {
        continue;
      }
      if (first != SIZE_MAX && j - last > kGap) {
        flush();
      }
      if (first == SIZE_MAX) {
        first = j;
      }
      last = j;
    }
    flush();
  }
  const auto density = [&](const Piece& c) {
    GramsOf(values[c.value].substr(c.offset, c.size), sample, grams);
    double score = 0;
    for (const auto g : grams) {
      if (const auto it = counts.find(g); it != counts.end()) {
        score += it->second - 1.0;
      }
    }
    return score * scale / c.size;
  };
  std::priority_queue<std::pair<double, uint32_t>> heap;
  for (uint32_t c = 0; c < pieces.size(); ++c) {
    if (const auto d = density(pieces[c]); d > 0 && d >= cover) {
      heap.emplace(d, c);
    }
  }
  std::vector<uint32_t> chosen;
  size_t total = 0;
  while (!heap.empty() && total < target) {
    const auto c = heap.top().second;
    heap.pop();
    const auto d = density(pieces[c]);
    if (d <= 0 || d < cover) {
      continue;
    }
    if (!heap.empty() && d < heap.top().first) {
      heap.emplace(d, c);
      continue;
    }
    chosen.push_back(c);
    total += pieces[c].size;
    for (const auto g : grams) {
      if (const auto it = counts.find(g); it != counts.end()) {
        it->second = 1;
      }
    }
  }
  if (!hot) {
    absl::c_sort(chosen);
  }
  std::string ref;
  ref.reserve(total + kSlack);
  for (const auto c : chosen) {
    ref += values[pieces[c].value].substr(pieces[c].offset, pieces[c].size);
  }
  return ref;
}

std::string SampledReference(std::span<const std::string_view> values,
                             uint64_t raw, size_t target) {
  const auto rate = static_cast<double>(target) / static_cast<double>(raw);
  std::string ref;
  ref.reserve(target + target / 8 + kSlack);
  double credit = 0;
  for (const auto& v : values) {
    credit += rate * static_cast<double>(v.size());
    if (credit >= static_cast<double>(v.size())) {
      ref += v;
      credit -= static_cast<double>(v.size());
    }
  }
  return ref;
}

void PutInts(std::span<const uint64_t> v, bool entropy, uint32_t page,
             std::string& out) {
  if (!entropy) {
    EncodeLeaf(Leaf::Bitpack, v, out);
    return;
  }
  std::string huf;
  EncodeLeaf(Leaf::BinsHuf, v, huf, page);
  std::string fse;
  EncodeLeaf(Leaf::BinsFse, v, fse, page);
  out += huf.size() <= fse.size() ? huf : fse;
}

void PutLiterals(std::string_view bytes, bool entropy, uint32_t page, bool raw,
                 std::string& out) {
  const std::span<const uint8_t> b{
    reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()};
  if (raw) {
    EncodeBytes(ByteCoder::Raw, b, out);
    return;
  }
  std::string huf;
  EncodePagedBytes(ByteCoder::Huf, b, page, huf);
  if (entropy) {
    std::string fse;
    EncodePagedBytes(ByteCoder::Fse, b, page, fse);
    if (fse.size() < huf.size()) {
      out += fse;
      return;
    }
  }
  out += huf;
}

struct Sizes {
  uint64_t lits = 0;
  uint64_t lens = 0;
  uint64_t offs = 0;
  uint64_t bytes = 0;
};

Sizes PutStreams(const Streams& s, bool entropy, uint32_t page,
                 uint32_t byte_page, std::string& out, bool raw = false) {
  PutVarint(out, s.lits.size());
  PutVarint(out, s.lens.size());
  PutVarint(out, s.bytes.size());
  Sizes sizes;
  auto at = out.size();
  PutInts(s.lits, entropy, page, out);
  sizes.lits = out.size() - at;
  at = out.size();
  PutInts(s.lens, entropy, page, out);
  sizes.lens = out.size() - at;
  at = out.size();
  PutInts(s.offs, entropy, page, out);
  sizes.offs = out.size() - at;
  at = out.size();
  PutLiterals(s.bytes, entropy, byte_page, raw, out);
  sizes.bytes = out.size() - at;
  return sizes;
}

struct Section {
  uint64_t entries = 0;
  uint64_t matches = 0;
  uint64_t literals = 0;
  std::vector<uint64_t> lits;
  std::vector<uint64_t> lens;
  std::vector<uint64_t> offs;
  std::string bytes;
};

const uint8_t* ReadStreams(const uint8_t* p, Section& s, bool bytes = true) {
  s.lits.resize(s.entries + 8);
  p += DecodeLeaf(p, std::span{s.lits}.first(s.entries));
  s.lens.resize(s.matches + 8);
  p += DecodeLeaf(p, std::span{s.lens}.first(s.matches));
  s.offs.resize(s.matches + 8);
  p += DecodeLeaf(p, std::span{s.offs}.first(s.matches));
  if (bytes) {
    s.bytes.resize(s.literals + kSlack);
    p +=
      DecodeBytes(p, {reinterpret_cast<uint8_t*>(s.bytes.data()), s.literals});
  }
  return p;
}

struct Source {
  const char* ref;
  uint64_t ref_size;
  uint64_t min;
  uint64_t far;
};

void WildCopy(char* dst, const char* src, uint64_t n) noexcept {
  for (uint64_t i = 0; i < n; i += 16) {
    std::memcpy(dst + i, src + i, 16);
  }
}

uint64_t Assemble(const Source& src, const char* base, const uint64_t* lits,
                  uint64_t entries, const uint64_t* lens, const uint64_t* offs,
                  const char*& literals, char*& out) {
  uint64_t prev_end = 0;
  for (uint64_t t = 0; t < entries; ++t) {
    const auto ll = lits[t] >> 1;
    WildCopy(out, literals, ll);
    out += ll;
    literals += ll;
    if ((lits[t] & 1) != 0) {
      return t + 1;
    }
    const auto len = lens[t] + src.min;
    const auto latent = offs[t];
    const auto addr =
      latent >= src.far
        ? latent - src.far
        : prev_end + ll + static_cast<uint64_t>(UnZigZag(latent));
    if (addr < src.ref_size) {
      if (len > src.ref_size - addr) {
        throw std::runtime_error{"rlz: copy past the reference"};
      }
      WildCopy(out, src.ref + addr, len);
    } else {
      const auto j = addr - src.ref_size;
      const auto at = static_cast<uint64_t>(out - base);
      if (j >= at) {
        throw std::runtime_error{"rlz: copy from ahead"};
      }
      const auto dist = at - j;
      if (dist >= 16) {
        WildCopy(out, base + j, len);
      } else {
        for (uint64_t x = 0; x < len; ++x) {
          out[x] = out[x - dist];
        }
      }
    }
    out += len;
    prev_end = addr + len;
  }
  throw std::runtime_error{"rlz: unterminated string"};
}

uint64_t Total(const Section& s, uint64_t min) {
  auto total = s.matches * min;
  for (uint64_t t = 0; t < s.entries; ++t) {
    total += s.lits[t] >> 1;
  }
  for (uint64_t t = 0; t < s.matches; ++t) {
    total += s.lens[t];
  }
  return total;
}

}  // namespace

struct RlzIndex {
  unsigned k = 0;
  unsigned chain = 0;
  bool deep = false;
  std::vector<Index> levels;
};

RlzReference BuildRlzReference(std::span<const std::string_view> sample,
                               const RlzParams& params) {
  uint64_t raw = 0;
  for (const auto& v : sample) {
    raw += v.size();
  }
  const auto scale = std::max(params.scale, 1.0);
  const auto target = std::min<uint64_t>(
    {params.reference,
     static_cast<uint64_t>(static_cast<double>(raw) * scale / 4), raw});
  RlzReference ref;
  ref._params = params;
  ref._hot = params.hot && params.select != RlzSelect::Sampled;
  if (target >= kMinReference) {
    ref._bytes =
      params.select == RlzSelect::Sampled
        ? SampledReference(sample, raw, target)
        : CoverageReference(sample, raw, target, params.cover / scale,
                            params.select == RlzSelect::Segments, params.hot);
  }
  ref._size = ref._bytes.size();
  ref._bytes.append(kSlack, '\0');
  return ref;
}

void RlzReference::Export(std::string& out) const {
  out.push_back(static_cast<char>(kVersion));
  PutVarint(out, _size);
  out.push_back(static_cast<char>(kMinLen));
  out.push_back(static_cast<char>(std::min(_params.near_bits, 30U)));
  out.push_back(static_cast<char>(_hot ? 1 : 0));
  if (_size == 0) {
    return;
  }
  const std::array<std::string_view, 1> whole{Bytes()};
  const auto far = 2 * NearOf(_params.near_bits) + 1;
  auto prices = ModelPrices(whole, 0, _size, far, false);
  Parser parser{_params, {}, {}, _size, prices, true};
  Streams self;
  parser.Parse(Bytes(), self);
  for (uint32_t pass = 1; pass < _params.passes; ++pass) {
    Calibrate(prices, self, 0, far, _size);
    self = Streams{};
    parser.Parse(Bytes(), self);
  }
  PutStreams(self, _params.entropy && _params.reference_entropy, 0, 0, out);
}

bool RlzReference::Open(std::string_view blob) {
  if (blob.empty()) {
    return false;
  }
  const auto* p = reinterpret_cast<const uint8_t*>(blob.data());
  if (*p++ != kVersion) {
    return false;
  }
  _size = GetVarint(p);
  const uint64_t min = *p++;
  const auto near_bits = *p++;
  _params.near_bits = near_bits;
  _hot = *p++ != 0;
  _index.reset();
  _bytes.assign(_size + kSlack, '\0');
  if (_size == 0) {
    return true;
  }
  Section s;
  s.entries = GetVarint(p);
  s.matches = GetVarint(p);
  s.literals = GetVarint(p);
  ReadStreams(p, s);
  if (Total(s, min) != _size) {
    throw std::runtime_error{"rlz: reference size mismatch"};
  }
  const Source src{nullptr, 0, min, 2 * NearOf(near_bits) + 1};
  const char* literals = s.bytes.data();
  char* out = _bytes.data();
  if (Assemble(src, _bytes.data(), s.lits.data(), s.entries, s.lens.data(),
               s.offs.data(), literals, out) != s.entries) {
    throw std::runtime_error{"rlz: reference entries mismatch"};
  }
  return true;
}

std::string EncodeRlz(std::span<const std::string_view> values,
                      const RlzParams& params, const RlzReference& ref,
                      RlzStats* stats) {
  if (params.group == 0) {
    throw std::invalid_argument{"rlz: group must be positive"};
  }
  uint64_t raw = 0;
  size_t longest = 0;
  for (const auto& v : values) {
    raw += v.size();
    longest = std::max(longest, v.size());
  }
  auto& index = ref._index;
  if (ref._size != 0 &&
      (!index || index->k != MinMatch(params) || index->chain != params.chain ||
       index->deep != params.deep)) {
    index = std::make_shared<RlzIndex>();
    index->k = MinMatch(params);
    index->chain = params.chain;
    index->deep = params.deep;
    index->levels = Levels(params, ref.Bytes());
  }
  const auto ref_size = ref._size;
  std::string out;
  out.push_back(static_cast<char>(kVersion));
  PutVarint(out, values.size());
  PutVarint(out, params.group);
  out.push_back(static_cast<char>(kMinLen));
  out.push_back(static_cast<char>(std::min(params.near_bits, 30U)));
  PutVarint(out, ref_size);
  out.push_back(static_cast<char>(params.literals != nullptr));
  const auto far = 2 * NearOf(params.near_bits) + 1;
  auto prices = ModelPrices(values, ref_size, longest, far, ref._hot);
  Parser parser{params,
                ref.Bytes(),
                ref_size == 0 ? std::span<const Index>{}
                              : std::span<const Index>{index->levels},
                longest,
                prices,
                params.self};
  const auto groups = PageCount(values.size(), params.group);
  Streams streams;
  std::vector<uint64_t> entry_steps;
  std::vector<uint64_t> byte_steps;
  std::vector<uint64_t> literal_sizes;
  for (uint32_t pass = 0; pass < std::max(params.passes, 1U); ++pass) {
    if (pass != 0) {
      Calibrate(prices, streams, ref_size, far, longest);
      streams = Streams{};
    }
    entry_steps.assign(groups, 0);
    byte_steps.assign(groups, 0);
    literal_sizes.assign(values.size(), 0);
    for (size_t i = 0; i < values.size(); ++i) {
      const auto g = i / params.group;
      const auto entries = streams.lits.size();
      const auto bytes = streams.bytes.size();
      parser.Parse(values[i], streams);
      entry_steps[g] += streams.lits.size() - entries;
      byte_steps[g] += streams.bytes.size() - bytes;
      literal_sizes[i] = streams.bytes.size() - bytes;
    }
  }
  Sizes sizes;
  if (params.literals == nullptr) {
    sizes = PutStreams(streams, params.entropy, params.page, params.byte_page,
                       out, params.raw_literals);
  } else {
    PutVarint(out, streams.lits.size());
    PutVarint(out, streams.lens.size());
    PutVarint(out, streams.bytes.size());
    auto at = out.size();
    PutInts(streams.lits, params.entropy, params.page, out);
    sizes.lits = out.size() - at;
    at = out.size();
    PutInts(streams.lens, params.entropy, params.page, out);
    sizes.lens = out.size() - at;
    at = out.size();
    PutInts(streams.offs, params.entropy, params.page, out);
    sizes.offs = out.size() - at;
    at = out.size();
    std::vector<duckdb::string_t> strings;
    strings.reserve(values.size());
    uint64_t pos = 0;
    for (const auto n : literal_sizes) {
      strings.emplace_back(streams.bytes.data() + pos,
                           static_cast<uint32_t>(n));
      pos += n;
    }
    std::vector<uint16_t> codes(streams.bytes.size() + 1);
    std::vector<uint32_t> counts(values.size());
    params.literals->Encode(strings, codes, counts);
    std::vector<uint16_t> tokens;
    byte_steps.assign(groups, 0);
    pos = 0;
    for (size_t i = 0; i < values.size(); ++i) {
      tokens.insert(tokens.end(), codes.begin() + static_cast<ptrdiff_t>(pos),
                    codes.begin() + static_cast<ptrdiff_t>(pos + counts[i]));
      pos += literal_sizes[i];
      byte_steps[i / params.group] += counts[i];
    }
    PutVarint(out, tokens.size());
    std::string packed;
    {
      BitWriter w{packed};
      for (const auto token : tokens) {
        w.Put(token, params.literals->Bits());
      }
      w.Finish();
    }
    packed.append(8, '\0');
    PutVarint(out, packed.size());
    out += packed;
    EncodeLeaf(Leaf::Bitpack,
               std::vector<uint64_t>{counts.begin(), counts.end()}, out);
    sizes.bytes = out.size() - at;
  }
  const auto index_at = out.size();
  PutSteps(entry_steps, out);
  PutSteps(byte_steps, out);
  if (stats != nullptr) {
    stats->raw = raw;
    stats->ref_raw = ref_size;
    stats->ref_bytes = 0;
    stats->lits_bytes = sizes.lits;
    stats->lens_bytes = sizes.lens;
    stats->offs_bytes = sizes.offs;
    stats->literal_raw = streams.bytes.size();
    stats->literal_bytes = sizes.bytes;
    stats->index_bytes = out.size() - index_at;
    stats->matches = streams.lens.size();
    stats->near = streams.near;
    stats->intra = streams.intra;
    stats->copied = streams.copied;
  }
  return out;
}

bool RlzReader::Open(std::string_view blob, const RlzReference& ref,
                     const irs::codecs::text::onpair::Table* literals) {
  if (blob.empty()) {
    return false;
  }
  const auto* p = reinterpret_cast<const uint8_t*>(blob.data());
  if (*p++ != kVersion) {
    return false;
  }
  _count = GetVarint(p);
  _group = GetVarint(p);
  _min = *p++;
  _far = 2 * NearOf(*p++) + 1;
  _ref_size = GetVarint(p);
  if (_ref_size != ref.Size()) {
    return false;
  }
  _tokens = *p++ != 0;
  if (_tokens && literals == nullptr) {
    return false;
  }
  _table = literals;
  _ref = ref._bytes.data();
  _entries = GetVarint(p);
  _matches = GetVarint(p);
  _literals = GetVarint(p);
  const auto open = [&](LeafCursor& leaf) {
    const auto page =
      p[0] == static_cast<uint8_t>(Leaf::Bitpack) ? kBitpackWindow : 0;
    return leaf.Open(p, page);
  };
  _lits_in = p;
  _packed = p[0] == static_cast<uint8_t>(Leaf::Bitpack);
  p = open(_lits);
  _lens_in = p;
  p = open(_lens);
  _offs_in = p;
  p = open(_offs);
  _bytes_in = p;
  _raw_literals = nullptr;
  if (_tokens) {
    _token_count = GetVarint(p);
    const auto packed = GetVarint(p);
    _token_data = p;
    p += packed;
    p = _token_counts.Open(p, 0);
  } else {
    p = _bytes.Open(p, 0, false);
    _raw_literals = reinterpret_cast<const char*>(_bytes.Raw());
    if (_raw_literals == nullptr) {
      _page_buf.assign(_bytes.PageSize() + kSlack, 0);
    }
  }
  _byte_page_of = SIZE_MAX;
  const auto groups = PageCount(_count, _group);
  p = GetStarts(p, groups, 0, _entry_starts);
  GetStarts(p, groups, 0, _byte_starts);
  return true;
}

std::span<const uint64_t> RlzReader::Window(LeafCursor& leaf, uint64_t at,
                                            uint64_t want) {
  const auto page = leaf.PageSize();
  const auto off = at % page;
  return leaf.Prefix(at / page, off + want).subspan(off);
}

void RlzReader::Range(LeafCursor& leaf, uint64_t begin, uint64_t end,
                      std::vector<uint64_t>& out) {
  out.clear();
  while (begin < end) {
    const auto w = Window(leaf, begin, end - begin);
    const auto take = std::min<uint64_t>(w.size(), end - begin);
    out.insert(out.end(), w.begin(), w.begin() + take);
    begin += take;
  }
}

void RlzReader::Literals(uint64_t begin, uint64_t size, char* out) {
  if (_raw_literals != nullptr) {
    std::memcpy(out, _raw_literals + begin, size);
    return;
  }
  const auto page = _bytes.PageSize();
  while (size != 0) {
    const auto k = begin / page;
    const auto at = begin % page;
    const auto take = std::min<uint64_t>(size, page - at);
    if (_byte_page_of != k) {
      _bytes.Start(k, _page_buf.data());
      _byte_page_of = k;
    }
    _bytes.Advance(at + take);
    std::memcpy(out, _page_buf.data() + at, take);
    out += take;
    begin += take;
    size -= take;
  }
}

std::string_view RlzReader::Get(uint64_t i, Arena& arena) {
  if (i >= _count) {
    throw std::out_of_range{"rlz: string index"};
  }
  const auto g = i / _group;
  const auto first = g * _group;
  auto e = _entry_starts[g];
  auto b = _byte_starts[g];
  std::span<const uint64_t> window;
  uint64_t window_at = 0;
  const auto next = [&] {
    if (e - window_at >= window.size()) {
      if (e >= _entries) {
        throw std::runtime_error{"rlz: entries overrun"};
      }
      window = Window(_lits, e, 64);
      window_at = e;
    }
    return window[e++ - window_at];
  };
  for (auto skip = i - first; skip != 0;) {
    const auto v = next();
    b += v >> 1;
    skip -= v & 1;
  }
  const auto s = e - i;
  _l.clear();
  uint64_t literal = 0;
  for (;;) {
    const auto v = next();
    _l.push_back(v);
    literal += v >> 1;
    if ((v & 1) != 0) {
      break;
    }
  }
  const auto m = _l.size() - 1;
  Range(_lens, s, s + m, _n);
  Range(_offs, s, s + m, _o);
  auto size = literal + m * _min;
  for (const auto n : _n) {
    size += n;
  }
  if (_literal_buf.size() < literal + kSlack) {
    _literal_buf.resize(literal + kSlack);
  }
  if (_tokens) {
    auto t = _byte_starts[g];
    for (auto x = first; x < i; ++x) {
      t += _token_counts.At(x);
    }
    const std::array<uint64_t, 2> ends{t, t + _token_counts.At(i)};
    std::array<uint64_t, 2> offsets;
    _table->DecodeEntries(_token_data, ends, _literal_buf.data(),
                          offsets.data());
    if (offsets[1] != literal) {
      throw std::runtime_error{"rlz: literal tokens mismatch"};
    }
  } else {
    Literals(b, literal, _literal_buf.data());
  }
  auto* out = arena.Allocate(size, kSlack);
  const Source src{_ref, _ref_size, _min, _far};
  const char* literals = _literal_buf.data();
  char* end = out;
  Assemble(src, out, _l.data(), _l.size(), _n.data(), _o.data(), literals, end);
  return {out, size};
}

void RlzReader::DecodeAll(std::string& bytes, std::vector<uint64_t>& offsets) {
  Section s;
  s.entries = _entries;
  s.matches = _matches;
  s.literals = _literals;
  ReadStreams(_lits_in, s, !_tokens);
  if (_tokens) {
    s.bytes.resize(s.literals + kSlack + irs::codecs::text::onpair::kMaxToken);
    const std::array<uint64_t, 2> ends{0, _token_count};
    std::array<uint64_t, 2> decoded;
    _table->DecodeEntries(_token_data, ends, s.bytes.data(), decoded.data());
    if (decoded[1] != s.literals) {
      throw std::runtime_error{"rlz: literal tokens mismatch"};
    }
  }
  const auto total = Total(s, _min);
  offsets.resize(_count + 1);
  std::exception_ptr error;
  bytes.resize_and_overwrite(total + kSlack, [&](char* data, size_t) {
    try {
      const char* literals = s.bytes.data();
      const uint64_t* lens = s.lens.data();
      const uint64_t* offs = s.offs.data();
      const uint64_t* const lens_end = lens + _matches;
      char* out = data;
      char* base = out;
      uint64_t prev_end = 0;
      uint64_t i = 0;
      offsets[0] = 0;
      for (uint64_t t = 0; t < _entries; ++t) {
        const auto v = s.lits[t];
        const auto ll = v >> 1;
        WildCopy(out, literals, ll);
        out += ll;
        literals += ll;
        if ((v & 1) != 0) {
          offsets[++i] = static_cast<uint64_t>(out - data);
          base = out;
          prev_end = 0;
          continue;
        }
        if (lens == lens_end) {
          throw std::runtime_error{"rlz: stream size mismatch"};
        }
        const auto len = *lens++ + _min;
        const auto latent = *offs++;
        const auto addr =
          latent >= _far
            ? latent - _far
            : prev_end + ll + static_cast<uint64_t>(UnZigZag(latent));
        if (addr < _ref_size) {
          if (len > _ref_size - addr) {
            throw std::runtime_error{"rlz: copy past the reference"};
          }
          WildCopy(out, _ref + addr, len);
        } else {
          const auto j = addr - _ref_size;
          const auto at = static_cast<uint64_t>(out - base);
          if (j >= at) {
            throw std::runtime_error{"rlz: copy from ahead"};
          }
          const auto dist = at - j;
          if (dist >= 16) {
            WildCopy(out, base + j, len);
          } else {
            for (uint64_t x = 0; x < len; ++x) {
              out[x] = out[x - dist];
            }
          }
        }
        out += len;
        prev_end = addr + len;
      }
      if (i != _count || offsets[_count] != total || lens != lens_end) {
        throw std::runtime_error{"rlz: stream size mismatch"};
      }
    } catch (...) {
      error = std::current_exception();
      return size_t{0};
    }
    return static_cast<size_t>(total);
  });
  if (error) {
    std::rethrow_exception(error);
  }
}

}  // namespace irs::codecs::preset
