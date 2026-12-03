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
#include <immintrin.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <string>
#include <vector>

#include "iresearch/formats/column/codecs/numeric/numeric_kernels.hpp"
#include "iresearch/formats/column/codecs/preset/preset.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace irs::codecs::preset {
namespace {

enum class Kind : uint8_t {
  For,
  Delta,
  Rle,
  Dict,
  Lookback,
  DictFreq,
  Frame,
  Local,
  Split,
};

constexpr std::array<int64_t, 4> kSplitModuli{86400, 86400'000, 86400'000'000,
                                              86400'000'000'000};

constexpr std::array<uint8_t, 4> kFrameLogs{5, 6, 7, 8};
constexpr uint8_t kFrameLog = 7;
constexpr std::array<uint8_t, 3> kLocalLogs{6, 7, 8};
constexpr uint8_t kLocalLog = 7;
constexpr uint64_t kWindow = 65536;
constexpr uint64_t kDeltaGcdSpan = uint64_t{1} << 62;
constexpr unsigned kRecentBits = 14;
constexpr uint64_t kDirectSpan = 4;

unsigned RecentBits(size_t values, unsigned cap) noexcept {
  return static_cast<unsigned>(std::clamp(
    static_cast<int>(std::bit_width(values)) - 2, 4, static_cast<int>(cap)));
}

class Recent {
 public:
  Recent() = default;

  void Reset(unsigned bits) {
    _bits = bits;
    if (_buckets.size() < size_t{1} << bits) {
      _buckets.resize(size_t{1} << bits);
    }
    NextEpoch();
  }

  void NextEpoch() noexcept {
    if (++_epoch == 0) {
      for (auto& b : _buckets) {
        b.epoch.fill(0);
      }
      _epoch = 1;
    }
  }

  uint32_t Swap(int64_t value, uint32_t pos) noexcept {
    auto& b = _buckets[static_cast<size_t>(
      (static_cast<uint64_t>(value) * 0x9E3779B97F4A7C15ULL) >> (64 - _bits))];
    size_t slot = 0;
    uint32_t oldest = UINT32_MAX;
    for (size_t k = 0; k < kWays; ++k) {
      if (b.epoch[k] == _epoch && b.value[k] == value) {
        const auto last = b.pos[k];
        b.pos[k] = pos;
        return last;
      }
      const auto age = b.epoch[k] == _epoch ? b.pos[k] : 0;
      if (age < oldest) {
        oldest = age;
        slot = k;
      }
    }
    b.value[slot] = value;
    b.pos[slot] = pos;
    b.epoch[slot] = _epoch;
    return kMissing;
  }

  static constexpr uint32_t kMissing = UINT32_MAX;

 private:
  static constexpr size_t kWays = 4;
  struct alignas(64) Bucket {
    std::array<int64_t, kWays> value{};
    std::array<uint32_t, kWays> pos{};
    std::array<uint32_t, kWays> epoch{};
  };
  unsigned _bits = 0;
  uint32_t _epoch = 0;
  std::vector<Bucket> _buckets;
};

struct SortItem {
  uint64_t key;
  uint32_t id;
};

const SortItem* SortItems(std::vector<SortItem>& a, std::vector<SortItem>& b,
                          uint64_t lo, uint64_t hi) {
  constexpr unsigned kDigit = 11;
  constexpr uint64_t kMask = (uint64_t{1} << kDigit) - 1;
  const auto d = a.size();
  b.resize(d);
  auto* from = a.data();
  auto* to = b.data();
  if (d < 64) {
    std::stable_sort(from, from + d, [](const SortItem& x, const SortItem& y) {
      return x.key < y.key;
    });
    return from;
  }
  const auto bits = static_cast<unsigned>(std::bit_width(lo ^ hi));
  std::array<uint32_t, (size_t{1} << kDigit) + 1> counts;
  for (unsigned shift = 0; shift < bits; shift += kDigit) {
    counts.fill(0);
    for (size_t i = 0; i < d; ++i) {
      ++counts[((from[i].key >> shift) & kMask) + 1];
    }
    for (size_t c = 1; c < counts.size(); ++c) {
      counts[c] += counts[c - 1];
    }
    for (size_t i = 0; i < d; ++i) {
      to[counts[(from[i].key >> shift) & kMask]++] = from[i];
    }
    std::swap(from, to);
  }
  return from;
}

void SortDict(std::vector<int64_t>& dict, std::vector<uint32_t>& remap,
              std::vector<SortItem>& a, std::vector<SortItem>& b) {
  constexpr uint64_t kSign = uint64_t{1} << 63;
  const auto d = dict.size();
  remap.resize(d);
  a.resize(d);
  auto lo = std::numeric_limits<uint64_t>::max();
  uint64_t hi = 0;
  for (size_t i = 0; i < d; ++i) {
    const auto key = static_cast<uint64_t>(dict[i]) ^ kSign;
    a[i] = {key, static_cast<uint32_t>(i)};
    lo = std::min(lo, key);
    hi = std::max(hi, key);
  }
  const auto* sorted = SortItems(a, b, lo, hi);
  for (size_t k = 0; k < d; ++k) {
    remap[sorted[k].id] = static_cast<uint32_t>(k);
    dict[k] = static_cast<int64_t>(sorted[k].key ^ kSign);
  }
}

void OrderByCount(std::span<const uint32_t> counts,
                  std::vector<uint32_t>& order, std::vector<SortItem>& a,
                  std::vector<SortItem>& b) {
  const auto d = counts.size();
  a.resize(d);
  order.resize(d);
  auto lo = std::numeric_limits<uint64_t>::max();
  uint64_t hi = 0;
  for (size_t i = 0; i < d; ++i) {
    const uint64_t key = std::numeric_limits<uint32_t>::max() - counts[i];
    a[i] = {key, static_cast<uint32_t>(i)};
    lo = std::min(lo, key);
    hi = std::max(hi, key);
  }
  const auto* sorted = SortItems(a, b, lo, hi);
  for (size_t k = 0; k < d; ++k) {
    order[k] = sorted[k].id;
  }
}

struct EncodeScratch {
  Recent recent;
  std::vector<int64_t> runs;
  std::vector<uint64_t> lengths;
  std::vector<uint64_t> distances;
  std::vector<uint32_t> remap;
  std::vector<SortItem> items;
  std::vector<SortItem> spare;
};

EncodeScratch& EncoderOf(AutoScratch& s);

template<typename Fn>
void ForEachRun(std::span<const int64_t> values, Fn&& fn) {
  const auto n = values.size();
  if (n == 0) {
    return;
  }
  const auto* v = values.data();
  size_t start = 0;
  size_t i = 1;
  for (; i + 8 <= n; i += 8) {
    const auto a = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(v + i));
    const auto b =
      _mm256_loadu_si256(reinterpret_cast<const __m256i*>(v + i - 1));
    const auto c =
      _mm256_loadu_si256(reinterpret_cast<const __m256i*>(v + i + 4));
    const auto d =
      _mm256_loadu_si256(reinterpret_cast<const __m256i*>(v + i + 3));
    auto same =
      static_cast<unsigned>(
        _mm256_movemask_pd(_mm256_castsi256_pd(_mm256_cmpeq_epi64(a, b)))) |
      static_cast<unsigned>(
        _mm256_movemask_pd(_mm256_castsi256_pd(_mm256_cmpeq_epi64(c, d))))
        << 4;
    for (auto edges = ~same & 0xFFU; edges != 0; edges &= edges - 1) {
      const auto at = i + static_cast<size_t>(std::countr_zero(edges));
      fn(v[start], at - start);
      start = at;
    }
  }
  for (; i < n; ++i) {
    if (v[i] != v[i - 1]) {
      fn(v[start], i - start);
      start = i;
    }
  }
  fn(v[start], n - start);
}

std::string_view KindName(Kind kind) {
  switch (kind) {
    case Kind::For:
      return "for";
    case Kind::Delta:
      return "delta";
    case Kind::Rle:
      return "rle";
    case Kind::Dict:
      return "dict";
    case Kind::Lookback:
      return "lookback";
    case Kind::DictFreq:
      return "dictf";
    case Kind::Frame:
      return "frame";
    case Kind::Local:
      return "local";
    case Kind::Split:
      return "split";
  }
  return "?";
}

enum class Values : uint8_t {
  For,
  Delta,
  Best,
};

struct Plan {
  std::span<const Leaf> first;
  std::span<const Leaf> second;
  Values values = Values::For;
  bool sampled = false;
  uint32_t page = 0;
  uint8_t frame = 0;
  const AutoParams* params = nullptr;
  AutoScratch* scratch = nullptr;
};

char PageLog(uint32_t page, uint64_t count) {
  return static_cast<char>(page != 0 && count > page ? std::countr_zero(page)
                                                     : 0);
}

uint64_t PageOf(uint8_t log, uint64_t count) {
  return log == 0 ? std::max<uint64_t>(count, 1) : uint64_t{1} << log;
}

struct Block {
  Kind kind = Kind::For;
  std::string bytes;
  std::vector<std::string> parts;

  std::string Name() const {
    std::string name{KindName(kind)};
    if (absl::c_all_of(parts,
                       [&](const auto& part) { return part == parts[0]; })) {
      return name + "_" + parts[0];
    }
    for (size_t i = 0; i < parts.size(); ++i) {
      name += i == 0 ? "_" : "+";
      name += parts[i];
    }
    return name;
  }
};

Leaf PutLatents(std::span<const uint64_t> latents, std::span<const Leaf> leaves,
                bool sampled, uint32_t page, std::string& out) {
  const auto encode = sampled ? EncodeLeafSampled : EncodeLeaf;
  if (leaves.size() == 1) {
    encode(leaves[0], latents, out, page);
    return leaves[0];
  }
  std::string best;
  auto chosen = leaves[0];
  for (const auto leaf : leaves) {
    std::string candidate;
    encode(leaf, latents, candidate, page);
    if (best.empty() || candidate.size() < best.size()) {
      best = std::move(candidate);
      chosen = leaf;
    }
  }
  out += best;
  return chosen;
}

bool Divides(std::span<const int64_t> values, uint64_t base, uint64_t g) {
  const auto shift = static_cast<unsigned>(std::countr_zero(g));
  const auto odd = g >> shift;
  auto inverse = odd;
  for (int i = 0; i < 5; ++i) {
    inverse *= 2 - odd * inverse;
  }
  const auto limit = std::numeric_limits<uint64_t>::max() / odd;
  const auto mask = (uint64_t{1} << shift) - 1;
  uint64_t low = 0;
  uint64_t over = 0;
  for (const auto v : values) {
    const auto x = static_cast<uint64_t>(v) - base;
    low |= x & mask;
    over |= ((x >> shift) * inverse) > limit ? 1 : 0;
  }
  return (low | over) == 0;
}

uint64_t ScaleOf(std::span<const int64_t> values, uint64_t base) {
  constexpr size_t kHead = 64;
  uint64_t gcd = 0;
  size_t i = 0;
  for (; i < values.size(); ++i) {
    gcd = std::gcd(gcd, static_cast<uint64_t>(values[i]) - base);
    if (gcd == 1) {
      return 1;
    }
    if (i >= kHead && gcd != 0) {
      if (Divides(values.subspan(i + 1), base, gcd)) {
        return gcd;
      }
      break;
    }
  }
  for (; i < values.size(); ++i) {
    gcd = std::gcd(gcd, static_cast<uint64_t>(values[i]) - base);
    if (gcd == 1) {
      break;
    }
  }
  return std::max<uint64_t>(gcd, 1);
}

std::string PutFor(std::span<const int64_t> values,
                   std::span<const Leaf> leaves, bool sampled, uint32_t page,
                   std::string& out) {
  const auto base = static_cast<uint64_t>(
    values.empty() ? int64_t{0} : *absl::c_min_element(values));
  const auto gcd = ScaleOf(values, base);
  std::vector<uint64_t> latents(values.size());
  for (size_t i = 0; i < values.size(); ++i) {
    latents[i] = static_cast<uint64_t>(values[i]) - base;
  }
  if (gcd != 1) {
    for (auto& latent : latents) {
      latent /= gcd;
    }
  }
  out.push_back(static_cast<char>(Kind::For));
  PutVarint(out, base);
  PutVarint(out, gcd);
  return std::string{LeafName(PutLatents(latents, leaves, sampled, page, out))};
}

std::string PutDelta(std::span<const int64_t> values,
                     std::span<const Leaf> leaves, bool sampled, uint32_t page,
                     std::string& out) {
  const auto n = values.size();
  uint64_t gcd = 1;
  if (n != 0) {
    const auto [mn, mx] = std::ranges::minmax(values);
    const auto base = static_cast<uint64_t>(mn);
    if (static_cast<uint64_t>(mx) - base < kDeltaGcdSpan) {
      gcd = ScaleOf(values, base);
    }
  }
  std::vector<uint64_t> latents(n);
  const auto step = [&](size_t i) {
    return static_cast<int64_t>(static_cast<uint64_t>(values[i]) -
                                static_cast<uint64_t>(values[i - 1]));
  };
  if (gcd == 1) {
    for (size_t i = 1; i < n; ++i) {
      latents[i] = ZigZag(step(i));
    }
  } else {
    for (size_t i = 1; i < n; ++i) {
      latents[i] = ZigZag(step(i) / static_cast<int64_t>(gcd));
    }
  }
  if (n > 1) {
    latents[0] = latents[1];
  }
  out.push_back(static_cast<char>(Kind::Delta));
  PutVarint(out, n == 0 ? 0
                        : static_cast<uint64_t>(values[0]) -
                            static_cast<uint64_t>(UnZigZag(latents[0])) * gcd);
  PutVarint(out, gcd);
  const auto log = PageLog(page, n);
  out.push_back(log);
  if (log != 0) {
    std::vector<uint64_t> sums(PageCount(n, page) - 1);
    const auto shift = std::countr_zero(page);
    for (size_t i = 0; i < sums.size() * page; ++i) {
      sums[i >> shift] += static_cast<uint64_t>(UnZigZag(latents[i])) * gcd;
    }
    PutSteps(sums, out);
  }
  return std::string{LeafName(PutLatents(latents, leaves, sampled, page, out))};
}

void FrameLatents(std::span<const int64_t> values, uint8_t log, uint64_t base,
                  uint64_t gcd, std::vector<uint64_t>& bases,
                  std::vector<uint64_t>& latents) {
  const auto n = values.size();
  const size_t m = size_t{1} << log;
  bases.resize((n + m - 1) / m);
  latents.resize(n);
  for (size_t f = 0; f < bases.size(); ++f) {
    const auto begin = f * m;
    const auto end = std::min(n, begin + m);
    auto lo = values[begin];
    for (auto i = begin + 1; i < end; ++i) {
      lo = std::min(lo, values[i]);
    }
    const auto from = static_cast<uint64_t>(lo);
    if (gcd == 1) {
      bases[f] = from - base;
      for (auto i = begin; i < end; ++i) {
        latents[i] = static_cast<uint64_t>(values[i]) - from;
      }
      continue;
    }
    bases[f] = (from - base) / gcd;
    for (auto i = begin; i < end; ++i) {
      latents[i] = (static_cast<uint64_t>(values[i]) - from) / gcd;
    }
  }
}

std::string PutFrame(std::span<const int64_t> values, uint8_t log,
                     std::span<const Leaf> leaves, bool sampled, uint32_t page,
                     std::string& out) {
  const auto base = static_cast<uint64_t>(
    values.empty() ? int64_t{0} : *absl::c_min_element(values));
  const auto gcd = ScaleOf(values, base);
  std::vector<uint64_t> bases;
  std::vector<uint64_t> latents;
  FrameLatents(values, log, base, gcd, bases, latents);
  out.push_back(static_cast<char>(Kind::Frame));
  out.push_back(static_cast<char>(log));
  PutVarint(out, base);
  PutVarint(out, gcd);
  EncodeLeaf(Leaf::Bitpack, bases, out, 0);
  return std::to_string(size_t{1} << log) + "." +
         std::string{LeafName(PutLatents(latents, leaves, sampled, page, out))};
}

std::string PutValues(std::span<const int64_t> values,
                      std::span<const Leaf> leaves, Values mode, bool sampled,
                      uint32_t page, std::string& out) {
  if (mode == Values::Delta) {
    return "delta." + PutDelta(values, leaves, sampled, page, out);
  }
  std::string by_for;
  auto part = PutFor(values, leaves, sampled, page, by_for);
  if (mode == Values::Best) {
    std::string by_delta;
    auto delta_part = PutDelta(values, leaves, sampled, page, by_delta);
    if (by_delta.size() < by_for.size()) {
      out += by_delta;
      return "delta." + delta_part;
    }
  }
  out += by_for;
  return part;
}

void PutRle(std::span<const int64_t> values, const Plan& plan, Block& b) {
  EncodeScratch local;
  auto& scratch = plan.scratch != nullptr ? EncoderOf(*plan.scratch) : local;
  auto& runs = scratch.runs;
  auto& lengths = scratch.lengths;
  runs.clear();
  lengths.clear();
  runs.reserve(values.size());
  lengths.reserve(values.size());
  ForEachRun(values, [&](int64_t v, size_t length) {
    runs.push_back(v);
    lengths.push_back(length - 1);
  });
  PutVarint(b.bytes, runs.size());
  const auto page = plan.page;
  const auto log = PageLog(page, runs.size());
  b.bytes.push_back(log);
  if (log != 0) {
    std::vector<uint64_t> rows(PageCount(runs.size(), page) - 1);
    const auto shift = std::countr_zero(page);
    for (size_t i = 0; i < rows.size() * page; ++i) {
      rows[i >> shift] += lengths[i] + 1;
    }
    PutSteps(rows, b.bytes);
  }
  b.parts.push_back(
    PutValues(runs, plan.first, plan.values, plan.sampled, page, b.bytes));
  b.parts.emplace_back(
    LeafName(PutLatents(lengths, plan.second, plan.sampled, page, b.bytes)));
}

void DictCodes(std::span<const int64_t> values, std::vector<int64_t>& dict,
               std::vector<uint64_t>& codes, EncodeScratch* scratch) {
  const auto n = values.size();
  codes.resize(n);
  dict.clear();
  if (n == 0) {
    return;
  }
  const auto [lo, hi] = std::ranges::minmax(values);
  const auto base = static_cast<uint64_t>(lo);
  const auto span = static_cast<uint64_t>(hi) - base;
  if (span < kDirectSpan * n) {
    std::vector<uint64_t> present(span / 64 + 1, 0);
    for (size_t i = 0; i < n; ++i) {
      const auto at = static_cast<uint64_t>(values[i]) - base;
      present[at >> 6] |= uint64_t{1} << (at & 63);
    }
    std::vector<uint32_t> prefix(present.size());
    uint32_t total = 0;
    for (size_t w = 0; w < present.size(); ++w) {
      prefix[w] = total;
      for (auto word = present[w]; word != 0; word &= word - 1) {
        dict.push_back(static_cast<int64_t>(
          base + w * 64 + static_cast<uint64_t>(std::countr_zero(word))));
      }
      total += static_cast<uint32_t>(std::popcount(present[w]));
    }
    for (size_t i = 0; i < n; ++i) {
      const auto at = static_cast<uint64_t>(values[i]) - base;
      codes[i] = prefix[at >> 6] +
                 static_cast<uint64_t>(std::popcount(
                   present[at >> 6] & ((uint64_t{1} << (at & 63)) - 1)));
    }
    return;
  }
  containers::FlatHashMap<int64_t, uint32_t> index;
  for (size_t i = 0; i < n; ++i) {
    if (i != 0 && values[i] == values[i - 1]) {
      codes[i] = codes[i - 1];
      continue;
    }
    const auto [it, fresh] =
      index.try_emplace(values[i], static_cast<uint32_t>(dict.size()));
    if (fresh) {
      dict.push_back(values[i]);
    }
    codes[i] = it->second;
  }
  EncodeScratch local;
  auto& sort = scratch != nullptr ? *scratch : local;
  SortDict(dict, sort.remap, sort.items, sort.spare);
  for (auto& code : codes) {
    code = sort.remap[code];
  }
}

EncodeScratch* ScratchOf(const Plan& plan) {
  return plan.scratch != nullptr ? &EncoderOf(*plan.scratch) : nullptr;
}

void PutDict(std::span<const int64_t> values, const Plan& plan, Block& b) {
  std::vector<int64_t> dict;
  std::vector<uint64_t> codes;
  DictCodes(values, dict, codes, ScratchOf(plan));
  std::vector<uint64_t> deltas(dict.empty() ? 0 : dict.size() - 1);
  for (size_t i = 1; i < dict.size(); ++i) {
    deltas[i - 1] =
      static_cast<uint64_t>(dict[i]) - static_cast<uint64_t>(dict[i - 1]);
  }
  PutVarint(b.bytes, dict.size());
  PutVarint(b.bytes, dict.empty() ? 0 : static_cast<uint64_t>(dict[0]));
  b.parts.emplace_back(
    LeafName(PutLatents(deltas, plan.first, plan.sampled, 0, b.bytes)));
  b.parts.emplace_back(
    LeafName(PutLatents(codes, plan.second, plan.sampled, plan.page, b.bytes)));
}

void LocalCodes(std::span<const uint64_t> codes, size_t dict_size, uint8_t log,
                std::vector<uint64_t>& lists, std::vector<uint64_t>& starts,
                std::vector<uint64_t>& local) {
  const auto n = codes.size();
  const size_t m = size_t{1} << log;
  const auto frames = (n + m - 1) / m;
  std::vector<uint32_t> stamp(dict_size, UINT32_MAX);
  std::vector<uint32_t> slot(dict_size);
  lists.clear();
  starts.resize(frames);
  local.resize(n);
  for (size_t f = 0; f < frames; ++f) {
    const auto begin = f * m;
    const auto end = std::min(n, begin + m);
    const auto from = lists.size();
    starts[f] = from;
    for (auto i = begin; i < end; ++i) {
      if (stamp[codes[i]] != f) {
        stamp[codes[i]] = static_cast<uint32_t>(f);
        lists.push_back(codes[i]);
      }
    }
    std::sort(lists.begin() + static_cast<ptrdiff_t>(from), lists.end());
    for (auto j = from; j < lists.size(); ++j) {
      slot[lists[j]] = static_cast<uint32_t>(j - from);
    }
    for (auto i = begin; i < end; ++i) {
      local[i] = slot[codes[i]];
    }
  }
}

void PutLocal(std::span<const int64_t> values, const Plan& plan, Block& b) {
  std::vector<int64_t> dict;
  std::vector<uint64_t> codes;
  DictCodes(values, dict, codes, ScratchOf(plan));
  std::vector<uint64_t> deltas(dict.empty() ? 0 : dict.size() - 1);
  for (size_t i = 1; i < dict.size(); ++i) {
    deltas[i - 1] =
      static_cast<uint64_t>(dict[i]) - static_cast<uint64_t>(dict[i - 1]);
  }
  PutVarint(b.bytes, dict.size());
  PutVarint(b.bytes, dict.empty() ? 0 : static_cast<uint64_t>(dict[0]));
  b.parts.emplace_back(
    LeafName(PutLatents(deltas, plan.first, plan.sampled, 0, b.bytes)));
  const auto log = plan.frame == 0 ? kLocalLog : plan.frame;
  std::vector<uint64_t> lists;
  std::vector<uint64_t> starts;
  std::vector<uint64_t> local;
  LocalCodes(codes, dict.size(), log, lists, starts, local);
  b.bytes.push_back(static_cast<char>(log));
  PutVarint(b.bytes, lists.size());
  EncodeLeaf(Leaf::Bitpack, lists, b.bytes, 0);
  EncodeLeaf(Leaf::Bitpack, starts, b.bytes, 0);
  b.parts.emplace_back(
    std::to_string(size_t{1} << log) + "." +
    std::string{LeafName(
      PutLatents(local, plan.second, plan.sampled, plan.page, b.bytes))});
}

int64_t FloorDiv(int64_t v, int64_t m) noexcept {
  const auto q = v / m;
  return v % m < 0 ? q - 1 : q;
}

void SplitParts(std::span<const int64_t> values, int64_t m,
                std::vector<int64_t>& days, std::vector<int64_t>& times) {
  days.resize(values.size());
  times.resize(values.size());
  for (size_t i = 0; i < values.size(); ++i) {
    const auto q = FloorDiv(values[i], m);
    days[i] = q;
    times[i] =
      static_cast<int64_t>(static_cast<uint64_t>(values[i]) -
                           static_cast<uint64_t>(q) * static_cast<uint64_t>(m));
  }
}

void PutSplit(std::span<const int64_t> values, const Plan& plan, Block& b) {
  static const AutoParams kPlain{};
  const auto m = kSplitModuli[plan.frame == 0 ? 2 : plan.frame - 1];
  std::vector<int64_t> days;
  std::vector<int64_t> times;
  SplitParts(values, m, days, times);
  const auto& params = plan.params != nullptr ? *plan.params : kPlain;
  auto whole = params;
  whole.split = false;
  PutVarint(b.bytes, static_cast<uint64_t>(m));
  for (const auto* part : {&days, &times}) {
    std::string bytes;
    AutoScratch scratch;
    AutoChoice choice;
    EncodeIntsAuto(*part, part == &days ? whole : params, scratch, bytes,
                   &choice);
    PutVarint(b.bytes, bytes.size());
    b.bytes += bytes;
    b.parts.push_back(choice.name);
  }
}

void FreqDict(std::span<const int64_t> values, std::vector<int64_t>& dict,
              std::vector<uint64_t>& codes, EncodeScratch* scratch) {
  DictCodes(values, dict, codes, scratch);
  std::vector<uint32_t> count(dict.size(), 0);
  for (const auto c : codes) {
    ++count[c];
  }
  std::vector<uint32_t> order;
  EncodeScratch local;
  auto& sort = scratch != nullptr ? *scratch : local;
  OrderByCount(count, order, sort.items, sort.spare);
  std::vector<uint32_t> rank(dict.size());
  std::vector<int64_t> ranked(dict.size());
  for (uint32_t r = 0; r < order.size(); ++r) {
    rank[order[r]] = r;
    ranked[r] = dict[order[r]];
  }
  dict = std::move(ranked);
  for (auto& c : codes) {
    c = rank[c];
  }
}

void PutDictFreq(std::span<const int64_t> values, const Plan& plan, Block& b) {
  std::vector<int64_t> dict;
  std::vector<uint64_t> codes;
  FreqDict(values, dict, codes, ScratchOf(plan));
  const auto base = dict.empty() ? 0 : *absl::c_min_element(dict);
  std::vector<uint64_t> latents(dict.size());
  for (size_t i = 0; i < dict.size(); ++i) {
    latents[i] = static_cast<uint64_t>(dict[i]) - static_cast<uint64_t>(base);
  }
  PutVarint(b.bytes, dict.size());
  PutVarint(b.bytes, static_cast<uint64_t>(base));
  b.parts.emplace_back(
    LeafName(PutLatents(latents, plan.first, plan.sampled, 0, b.bytes)));
  b.parts.emplace_back(
    LeafName(PutLatents(codes, plan.second, plan.sampled, plan.page, b.bytes)));
}

void PutLookback(std::span<const int64_t> values, const Plan& plan, Block& b) {
  const auto n = values.size();
  const auto page = plan.page;
  const auto log = PageLog(page, n);
  EncodeScratch local;
  auto& scratch = plan.scratch != nullptr ? EncoderOf(*plan.scratch) : local;
  auto& recent = scratch.recent;
  recent.Reset(RecentBits(n, kRecentBits));
  auto& distances = scratch.distances;
  distances.resize(n);
  std::vector<int64_t> literals;
  std::vector<uint64_t> counts(log == 0 ? 0 : PageCount(n, page) - 1);
  const auto shift = log == 0 ? 0 : std::countr_zero(page);
  const auto literal = [&](uint64_t i) {
    distances[i] = 0;
    literals.push_back(values[i]);
    if (log != 0 && (i >> shift) < counts.size()) {
      ++counts[i >> shift];
    }
  };
  uint64_t at = 0;
  ForEachRun(values, [&](int64_t v, size_t length) {
    const auto end = at + length - 1;
    const auto last = recent.Swap(v, static_cast<uint32_t>(end));
    const auto start = log == 0 ? 0 : at >> shift << shift;
    if (last != Recent::kMissing && last >= start && at - last <= kWindow) {
      distances[at] = at - last;
    } else {
      literal(at);
    }
    std::fill(distances.begin() + static_cast<ptrdiff_t>(at + 1),
              distances.begin() + static_cast<ptrdiff_t>(end + 1), 1);
    if (log != 0) {
      for (auto i = ((at >> shift) + 1) << shift; i <= end; i += page) {
        literal(i);
      }
    }
    at = end + 1;
  });
  PutVarint(b.bytes, literals.size());
  b.bytes.push_back(log);
  if (log != 0) {
    PutSteps(counts, b.bytes);
  }
  b.parts.emplace_back(
    LeafName(PutLatents(distances, plan.first, plan.sampled, page, b.bytes)));
  b.parts.push_back(
    PutValues(literals, plan.second, plan.values, plan.sampled, page, b.bytes));
}

void EncodeBlock(Kind kind, std::span<const int64_t> values, const Plan& plan,
                 Block& b) {
  b.kind = kind;
  b.bytes.clear();
  b.bytes.reserve(values.size() * sizeof(int64_t) + 1024);
  b.parts.clear();
  switch (kind) {
    case Kind::For:
      b.parts.push_back(
        PutFor(values, plan.first, plan.sampled, plan.page, b.bytes));
      break;
    case Kind::Delta:
      b.parts.push_back(
        PutDelta(values, plan.first, plan.sampled, plan.page, b.bytes));
      break;
    case Kind::Rle:
      b.bytes.push_back(static_cast<char>(kind));
      PutRle(values, plan, b);
      break;
    case Kind::Dict:
      b.bytes.push_back(static_cast<char>(kind));
      PutDict(values, plan, b);
      break;
    case Kind::Lookback:
      b.bytes.push_back(static_cast<char>(kind));
      PutLookback(values, plan, b);
      break;
    case Kind::DictFreq:
      b.bytes.push_back(static_cast<char>(kind));
      PutDictFreq(values, plan, b);
      break;
    case Kind::Frame:
      b.parts.push_back(PutFrame(values,
                                 plan.frame == 0 ? kFrameLog : plan.frame,
                                 plan.first, plan.sampled, plan.page, b.bytes));
      break;
    case Kind::Local:
      b.bytes.push_back(static_cast<char>(kind));
      PutLocal(values, plan, b);
      break;
    case Kind::Split:
      b.bytes.push_back(static_cast<char>(kind));
      PutSplit(values, plan, b);
      break;
  }
}

constexpr double kBpLatent = 0.19;
constexpr double kBpBit = 0.0102;
constexpr double kHufIds = 0.40;
constexpr double kFseIds = 1.07;
constexpr double kOffsets = 0.48;
constexpr double kSingleBin = 0.30;
constexpr double kDeltaRow = 0.26;
constexpr double kGcdRow = 0.05;
constexpr double kFrameRow = 0.06;
constexpr double kSplitRow = 0.15;
constexpr double kLocalRow = 0.35;
constexpr double kRleRow = 0.063;
constexpr double kRleRun = 1.30;
constexpr size_t kRunProbe = 4;
constexpr size_t kRunsPerRow = 16;
constexpr double kDictRow = 0.13;
constexpr double kLookbackRow = 0.87;
constexpr size_t kMini = 1024;
constexpr double kDictExact = 65536;
constexpr unsigned kBitmapBits = 17;
constexpr uint32_t kQuadPage = 1024;
constexpr double kHufPageBytes = 3.5;
constexpr double kHufQuadPageBytes = 11;
constexpr double kFsePageBytes = 5.5;
constexpr double kStepBytes = 1.5;
constexpr double kPageNs = 40;
constexpr double kPageLatentNs = 0.025;
constexpr double kTouched = 8;
constexpr double kOpenNs = 1500;
constexpr double kHufRandom = 2.2;
constexpr double kFseRandom = 1.6;
constexpr double kBpDirect = 8;
constexpr double kBpUnpack = 0.25;
constexpr double kPatchHeadBits = 2 * 24 * 8;
constexpr double kPatchHeadBytes = 4;
constexpr double kPrefixRow = 0.3;
constexpr double kResolveRow = 1.0;
constexpr double kTrialGap = 0.1;
constexpr size_t kEstimateChunks = 8;
constexpr size_t kEstimateChunk = 2048;
constexpr double kLookbackHeads = 0.95;

double VarintBytes(uint64_t v) noexcept {
  return v < 0x80 ? 1 : (std::bit_width(v) + 6) / 7;
}

double Pages(double count, uint32_t page) noexcept {
  return page == 0 || count <= page ? 0 : std::ceil(count / page);
}

double Steps(double count, uint32_t page) noexcept {
  const auto pages = Pages(count, page);
  return pages == 0 ? 0 : (pages - 1) * kStepBytes;
}

double PerAccess(double count, uint32_t page, double per_row) noexcept {
  return Pages(count, page) == 0 ? count * per_row / kTouched : page * per_row;
}

struct Weights {
  double lambda = 0;
  double mu = 0;
  uint32_t page = 0;
  bool direct = false;
  bool plain = false;

  double Cost(double bytes, double ns, double access) const noexcept {
    return bytes + lambda * ns + mu * access;
  }
};

struct Stream {
  double count = 0;
  double bp = 0;
  double width = 0;
  double patched = std::numeric_limits<double>::infinity();
  double patched_width = 0;
  BinsEstimate bins;
};

struct LeafPick {
  Leaf leaf = Leaf::Bitpack;
  double bytes = 0;
  double ns = 0;
  double access = 0;
};

double LeafNs(const Stream& s, Leaf leaf, uint32_t page) {
  if (leaf == Leaf::Bitpack) {
    return s.count * (kBpLatent + kBpBit * s.width);
  }
  if (leaf == Leaf::Patched) {
    return s.count * (kBpLatent + kBpBit * s.patched_width);
  }
  if (s.bins.bins <= 1) {
    return s.count * kSingleBin;
  }
  const auto pages = Pages(s.count, page);
  return s.count * ((leaf == Leaf::BinsFse ? kFseIds : kHufIds) + kOffsets +
                    (pages == 0 ? 0 : kPageLatentNs)) +
         pages * kPageNs;
}

double LatentAccess(const Stream& s, Leaf leaf, uint32_t page, bool direct) {
  if (s.count == 0) {
    return 0;
  }
  if ((leaf == Leaf::Bitpack || leaf == Leaf::Patched) && direct) {
    return kBpDirect;
  }
  if (Pages(s.count, page) == 0) {
    return LeafNs(s, leaf, 0) / kTouched;
  }
  if (leaf == Leaf::Bitpack || leaf == Leaf::Patched) {
    return page * kBpUnpack;
  }
  const auto per = s.bins.bins <= 1        ? kSingleBin
                   : leaf == Leaf::BinsHuf ? kHufRandom + kOffsets
                                           : kFseRandom + kOffsets;
  return page * per + kOpenNs / kTouched;
}

double PageBytes(const Stream& s, Leaf leaf, uint32_t page) {
  if (leaf == Leaf::Bitpack || leaf == Leaf::Patched || s.bins.bins <= 1) {
    return 0;
  }
  const auto per = leaf == Leaf::BinsFse ? kFsePageBytes
                   : page < kQuadPage    ? kHufPageBytes
                                         : kHufQuadPageBytes;
  return Pages(s.count, page) * per;
}

LeafPick BestLeaf(const Stream& s, const Weights& w, bool direct) {
  LeafPick best;
  auto cost = std::numeric_limits<double>::infinity();
  constexpr std::array kChoices{Leaf::Bitpack, Leaf::Patched, Leaf::BinsHuf,
                                Leaf::BinsFse};
  for (const auto leaf : kChoices) {
    if ((w.direct || w.plain) && leaf != Leaf::Bitpack &&
        leaf != Leaf::Patched) {
      continue;
    }
    const auto bytes = (leaf == Leaf::Bitpack   ? s.bp
                        : leaf == Leaf::Patched ? s.patched
                        : leaf == Leaf::BinsHuf ? s.bins.huf
                                                : s.bins.fse) +
                       PageBytes(s, leaf, w.page);
    const auto ns = LeafNs(s, leaf, w.page);
    const auto access = LatentAccess(s, leaf, w.page, direct);
    if (w.Cost(bytes, ns, access) < cost) {
      cost = w.Cost(bytes, ns, access);
      best = {leaf, bytes, ns, access};
    }
  }
  return best;
}

constexpr unsigned kBuckets = 252;
constexpr size_t kMaxMinis = 32;
constexpr double kInf = std::numeric_limits<double>::infinity();
constexpr uint64_t kNoValue = std::numeric_limits<uint64_t>::max();

unsigned BucketOf(uint64_t x) noexcept {
  if (x < 4) {
    return static_cast<unsigned>(x);
  }
  const auto w = static_cast<unsigned>(std::bit_width(x));
  return 4 + (w - 3) * 4 + static_cast<unsigned>((x >> (w - 3)) & 3);
}

uint64_t BucketLower(unsigned b) noexcept {
  return b < 4 ? b : uint64_t{4 + ((b - 4) & 3)} << ((b - 4) / 4);
}

class Buckets {
 public:
  void Reset() noexcept { _counts.fill(0); }

  void Put(uint64_t x, uint64_t k) noexcept {
    if (k == 0) {
      return;
    }
    const auto b = BucketOf(x);
    auto& count = _counts[b];
    if (count == 0) {
      _shapes[b] = kOne;
      _a[b] = x;
      _firsts[b] = static_cast<uint32_t>(k);
      count = static_cast<uint32_t>(k);
      return;
    }
    count += static_cast<uint32_t>(k);
    if (x == _a[b]) {
      _firsts[b] += static_cast<uint32_t>(k);
      return;
    }
    const auto shape = _shapes[b];
    if (shape == kRange) {
      _a[b] = std::min(_a[b], x);
      _b[b] = std::max(_b[b], x);
      return;
    }
    if (shape == kOne) {
      _shapes[b] = kTwo;
      _b[b] = x;
      return;
    }
    if (x != _b[b]) {
      const auto lo = std::min({_a[b], _b[b], x});
      const auto hi = std::max({_a[b], _b[b], x});
      _shapes[b] = kRange;
      _a[b] = lo;
      _b[b] = hi;
    }
  }

  void Cover(unsigned b, uint64_t lower, uint64_t upper, uint64_t k) noexcept {
    if (k == 0) {
      return;
    }
    auto& count = _counts[b];
    if (count != 0) {
      lower = std::min(lower, _a[b]);
      upper = std::max(upper, _shapes[b] == kOne ? _a[b] : _b[b]);
    }
    _shapes[b] = kRange;
    _a[b] = lower;
    _b[b] = upper;
    count += static_cast<uint32_t>(k);
  }

  void Merge(const Buckets& other) noexcept {
    for (unsigned b = 0; b < kBuckets; ++b) {
      const auto count = other._counts[b];
      if (count == 0) {
        continue;
      }
      switch (other._shapes[b]) {
        case kOne:
          Put(other._a[b], count);
          break;
        case kTwo:
          Put(other._a[b], other._firsts[b]);
          Put(other._b[b], count - other._firsts[b]);
          break;
        default:
          Cover(b, other._a[b], other._b[b], count);
      }
    }
  }

  template<typename Fn>
  void Each(Fn&& fn) const {
    for (unsigned b = 0; b < kBuckets; ++b) {
      const auto count = _counts[b];
      if (count == 0) {
        continue;
      }
      if (_shapes[b] == kOne) {
        fn(_a[b], _a[b], count);
      } else if (_shapes[b] == kTwo) {
        const auto second = count - _firsts[b];
        if (_a[b] < _b[b]) {
          fn(_a[b], _a[b], _firsts[b]);
          fn(_b[b], _b[b], second);
        } else {
          fn(_b[b], _b[b], second);
          fn(_a[b], _a[b], _firsts[b]);
        }
      } else {
        fn(_a[b], _b[b], count);
      }
    }
  }

 private:
  static constexpr uint8_t kOne = 1;
  static constexpr uint8_t kTwo = 2;
  static constexpr uint8_t kRange = 3;

  std::array<uint32_t, kBuckets> _counts{};
  std::array<uint32_t, kBuckets> _firsts{};
  std::array<uint8_t, kBuckets> _shapes{};
  std::array<uint64_t, kBuckets> _a{};
  std::array<uint64_t, kBuckets> _b{};
};
using Histogram = std::array<uint64_t, 65>;

constexpr size_t kMostBins = 256;
constexpr double kBinBits = 48;

struct BinRange {
  uint64_t lower = 0;
  uint64_t upper = 0;
  double count = 0;
};

using BinRanges = std::array<BinRange, 2 * kMostBins + 4>;

BinsEstimate PriceBins(std::span<BinRange> bins, double count, double scale) {
  BinsEstimate e;
  const auto items = static_cast<uint64_t>(count * scale);
  const auto head = (1 + VarintBytes(items)) / scale;
  if (count == 0 || bins.empty()) {
    e.huf = e.fse = head;
    return e;
  }
  const auto price = [&](double c, uint64_t span) {
    return c * scale * (std::log2(count / c) + std::bit_width(span)) + kBinBits;
  };
  size_t k = 0;
  for (size_t i = 0; i < bins.size(); ++i) {
    if (k != 0) {
      auto& a = bins[k - 1];
      const auto& b = bins[i];
      if (k >= kMostBins || price(a.count + b.count, b.upper - a.lower) <
                              price(a.count, a.upper - a.lower) +
                                price(b.count, b.upper - b.lower)) {
        a.upper = b.upper;
        a.count += b.count;
        continue;
      }
    }
    bins[k++] = bins[i];
  }
  double offsets = 0;
  double huf = 0;
  double fse = 0;
  double table = 0;
  uint64_t prev = 0;
  for (size_t i = 0; i < k; ++i) {
    const auto& bin = bins[i];
    const auto bits = std::log2(count / bin.count);
    offsets += bin.count * std::bit_width(bin.upper - bin.lower);
    huf += bin.count * std::clamp(std::round(bits), 1.0, 11.0);
    fse += bin.count * std::min(bits, 12.0);
    table += VarintBytes(bin.lower - prev) + 1;
    prev = bin.lower;
  }
  e.bins = k;
  table += VarintBytes(k);
  const auto base = head + (table + static_cast<double>(kPadding)) / scale +
                    std::ceil(offsets / 64) * 8;
  if (k == 1) {
    e.huf = e.fse = base;
    return e;
  }
  const auto raw = count + (1 + VarintBytes(items)) / scale;
  const auto ids = [&](double bits, double table_bytes) {
    return std::min(
      raw, (2 + 2 * VarintBytes(items) + table_bytes) / scale + bits / 8);
  };
  const auto symbols = static_cast<double>(k);
  e.huf = base + ids(huf, 6 + symbols / 2);
  e.fse = base + ids(fse, 4 + symbols * 0.6);
  return e;
}

BinsEstimate BucketBins(const Buckets& buckets, double count, double scale) {
  BinRanges bins;
  size_t k = 0;
  buckets.Each([&](uint64_t lower, uint64_t upper, uint32_t items) {
    bins[k++] = {lower, upper, static_cast<double>(items)};
  });
  return PriceBins({bins.data(), k}, count, scale);
}

void FitPatched(const Histogram& hist, Stream& s) {
  unsigned top = 64;
  while (top > 0 && hist[top] == 0) {
    --top;
  }
  const auto row_bits = static_cast<double>(std::bit_width(kMini - 1));
  double best = s.count * top;
  unsigned width = top;
  uint64_t above = 0;
  for (auto w = top; w-- > 0;) {
    above += hist[w + 1];
    const auto cost = s.count * w +
                      static_cast<double>(above) * (row_bits + (top - w)) +
                      s.count / kMini * 8 + kPatchHeadBits;
    if (cost < best) {
      best = cost;
      width = w;
    }
  }
  s.patched = best / 8 + s.count / kMini + kPatchHeadBytes;
  s.patched_width = width;
}

void FitPatchedMinis(const Histogram& hist, double hist_count,
                     std::span<const uint64_t> lows,
                     std::span<const uint64_t> highs, uint64_t count,
                     Stream& s) {
  constexpr unsigned kRowBits = 10;
  unsigned top = 64;
  while (top > 0 && hist[top] == 0) {
    --top;
  }
  const auto minis = lows.size();
  std::array<uint64_t, 65> rows_at{};
  for (size_t m = 0; m < minis; ++m) {
    const auto items = std::min<uint64_t>(kMini, count - m * kMini);
    rows_at[std::bit_width(highs[m] - lows[m])] += items;
  }
  std::array<std::pair<unsigned, double>, 65> widths;
  size_t used = 0;
  for (unsigned b = 0; b < rows_at.size(); ++b) {
    if (rows_at[b] != 0) {
      widths[used++] = {b, static_cast<double>(rows_at[b])};
    }
  }
  const auto scale =
    hist_count == 0 ? 0 : static_cast<double>(count) / hist_count;
  double best = kInf;
  unsigned width = top;
  double above = 0;
  for (auto w = top + 1; w-- > 0;) {
    if (w < top) {
      above += static_cast<double>(hist[w + 1]) * scale;
    }
    double base = 0;
    for (size_t k = 0; k < used; ++k) {
      base += widths[k].second * std::min(widths[k].first, w);
    }
    const auto bits = base + above * (kRowBits + (top - w)) +
                      static_cast<double>(minis) * 8 + kPatchHeadBits;
    if (bits < best) {
      best = bits;
      width = w;
    }
  }
  s.patched = best / 8 + static_cast<double>(minis) + kPatchHeadBytes;
  s.patched_width = width;
}

double FlatBitpack(uint64_t count, uint64_t top) {
  std::array<uint64_t, kMaxMinis> lows{};
  std::array<uint64_t, kMaxMinis> highs;
  highs.fill(top);
  const auto cap = std::min<uint64_t>(count, kMaxMinis * kMini);
  const auto minis = static_cast<size_t>((cap + kMini - 1) / kMini);
  const auto bytes = static_cast<double>(
    BitpackSize({lows.data(), minis}, {highs.data(), minis}, cap));
  return cap == count
           ? bytes
           : bytes * static_cast<double>(count) / static_cast<double>(cap);
}

Stream Trivial(double count) {
  Stream s;
  s.count = count;
  s.bp = static_cast<double>(BitpackSize({}, {}, 0));
  s.patched = s.bp + kPatchHeadBytes;
  s.bins.huf = s.bins.fse = s.bp;
  return s;
}

struct Stat {
  Histogram hist{};
  Buckets buckets;
  uint64_t lo = kNoValue;
  uint64_t hi = 0;
  uint64_t count = 0;

  void Reset() noexcept {
    hist.fill(0);
    buckets.Reset();
    lo = kNoValue;
    hi = 0;
    count = 0;
  }

  void Add(uint64_t x, bool bins, uint64_t k = 1) noexcept {
    lo = std::min(lo, x);
    hi = std::max(hi, x);
    count += k;
    hist[std::bit_width(x)] += k;
    if (bins) {
      buckets.Put(x, k);
    }
  }

  void Merge(const Stat& other, bool bins) noexcept {
    lo = std::min(lo, other.lo);
    hi = std::max(hi, other.hi);
    count += other.count;
    for (size_t w = 0; w < hist.size(); ++w) {
      hist[w] += other.hist[w];
    }
    if (bins) {
      buckets.Merge(other.buckets);
    }
  }

  void Uniform(uint64_t top, uint64_t k, bool bins) noexcept {
    if (k == 0) {
      return;
    }
    lo = 0;
    hi = std::max(hi, top);
    count += k;
    const auto share = static_cast<double>(k) / (static_cast<double>(top) + 1);
    const auto top_width = static_cast<unsigned>(std::bit_width(top));
    auto left = k;
    for (auto w = top_width; w > 0 && left != 0; --w) {
      const auto from = uint64_t{1} << (w - 1);
      const auto to = w == 64 ? top : std::min(top, (uint64_t{1} << w) - 1);
      auto part = std::min<uint64_t>(
        left, static_cast<uint64_t>(
                std::llround(share * (static_cast<double>(to - from) + 1))));
      if (top_width - w >= 6) {
        part = left;
      }
      hist[w] += part;
      if (bins) {
        Spread(from, to, part);
      }
      left -= part;
    }
    hist[0] += left;
    if (bins) {
      buckets.Cover(0, 0, 0, left);
    }
  }

 private:
  void Spread(uint64_t from, uint64_t to, uint64_t items) noexcept {
    const auto first = BucketOf(from);
    const auto last = BucketOf(to);
    const auto width = static_cast<double>(to - from) + 1;
    auto left = items;
    for (auto b = first; b <= last && left != 0; ++b) {
      const auto lower = std::max(from, BucketLower(b));
      const auto upper =
        b + 1 < kBuckets ? std::min(to, BucketLower(b + 1) - 1) : to;
      const auto part =
        b == last
          ? left
          : std::min<uint64_t>(
              left, static_cast<uint64_t>(std::llround(
                      static_cast<double>(items) *
                      (static_cast<double>(upper - lower) + 1) / width)));
      buckets.Cover(b, lower, upper, part);
      left -= part;
    }
  }
};

template<typename Value, typename Count>
BinsEstimate ValueBins(size_t distinct, Value value, Count count,
                       uint64_t total, double scale) {
  BinRanges bins;
  size_t k = 0;
  const auto step = std::max<uint64_t>((total + kMostBins - 1) / kMostBins, 1);
  for (size_t i = 0; i < distinct && k < bins.size();) {
    auto j = i;
    uint64_t items = 0;
    while (j < distinct) {
      const auto c = static_cast<uint64_t>(count(j));
      const bool heavy = c >= step;
      if (heavy && j > i) {
        break;
      }
      items += c;
      ++j;
      if (heavy || items >= step) {
        break;
      }
    }
    bins[k++] = {static_cast<uint64_t>(value(i)),
                 static_cast<uint64_t>(value(j - 1)),
                 static_cast<double>(items)};
    i = j;
  }
  return PriceBins({bins.data(), k}, static_cast<double>(total), scale);
}

Stream StreamOf(const Stat& st, double bp, double width, bool bins,
                double scale) {
  if (st.count == 0) {
    return Trivial(0);
  }
  Stream s;
  s.count = static_cast<double>(st.count);
  s.bp = bp;
  s.width = width;
  FitPatched(st.hist, s);
  s.bins =
    bins ? BucketBins(st.buckets, s.count, scale) : BinsEstimate{kInf, kInf, 0};
  return s;
}

class Acc {
 public:
  void Reset(bool bins, double scale) noexcept {
    _stat.Reset();
    _scale = scale;
    _bins = bins;
    _minis = 0;
    _fill = 0;
    _count = 0;
    _lo = kNoValue;
    _hi = 0;
    _bits = 0;
  }

  void Add(uint64_t x) noexcept {
    _lo = std::min(_lo, x);
    _hi = std::max(_hi, x);
    ++_stat.hist[std::bit_width(x)];
    if (_bins) {
      _stat.buckets.Put(x, 1);
    }
    if (++_fill == kMini) {
      Close();
    }
  }

  void Repeat(uint64_t x, uint64_t k) noexcept {
    if (k == 0) {
      return;
    }
    _stat.hist[std::bit_width(x)] += k;
    if (_bins) {
      _stat.buckets.Put(x, k);
    }
    Cover(x, x, k);
  }

  void Uniform(uint64_t top, uint64_t k) noexcept {
    if (k == 0) {
      return;
    }
    _stat.Uniform(top, k, _bins);
    Cover(0, top, k);
  }

  uint64_t Count() const noexcept { return _count + _fill; }

  bool Constant() const noexcept {
    for (size_t m = 0; m < _minis; ++m) {
      if (_lows[m] != _highs[m] || _lows[m] != _lows[0]) {
        return false;
      }
    }
    return _minis != 0 && (_fill == 0 || (_lo == _hi && _lo == _lows[0]));
  }

  Stream Finish() noexcept {
    if (_fill != 0) {
      Close();
    }
    if (_count == 0) {
      return Trivial(0);
    }
    Stream s;
    s.count = static_cast<double>(_count);
    s.bp = static_cast<double>(
      BitpackSize({_lows.data(), _minis}, {_highs.data(), _minis}, _count));
    s.width = _bits / s.count;
    FitPatchedMinis(_stat.hist, s.count, {_lows.data(), _minis},
                    {_highs.data(), _minis}, _count, s);
    s.bins = _bins ? BucketBins(_stat.buckets, s.count, _scale)
                   : BinsEstimate{kInf, kInf, 0};
    return s;
  }

  double Scale() const noexcept { return _scale; }

  const Histogram& Hist() const noexcept { return _stat.hist; }

 private:
  void Cover(uint64_t lo, uint64_t hi, uint64_t k) noexcept {
    for (;;) {
      const auto take = std::min<uint64_t>(k, kMini - _fill);
      _lo = std::min(_lo, lo);
      _hi = std::max(_hi, hi);
      _fill += take;
      k -= take;
      if (_fill == kMini) {
        Close();
      }
      if (k == 0) {
        return;
      }
    }
  }

  void Close() noexcept {
    if (_minis < kMaxMinis) {
      _lows[_minis] = _lo;
      _highs[_minis] = _hi;
      ++_minis;
    } else {
      _lows[_minis - 1] = std::min(_lows[_minis - 1], _lo);
      _highs[_minis - 1] = std::max(_highs[_minis - 1], _hi);
    }
    _bits += static_cast<double>(_fill) * std::bit_width(_hi - _lo);
    _count += _fill;
    _fill = 0;
    _lo = kNoValue;
    _hi = 0;
  }

  Stat _stat;
  double _scale = 1;
  std::array<uint64_t, kMaxMinis> _lows{};
  std::array<uint64_t, kMaxMinis> _highs{};
  size_t _minis = 0;
  uint64_t _fill = 0;
  uint64_t _count = 0;
  uint64_t _lo = kNoValue;
  uint64_t _hi = 0;
  double _bits = 0;
  bool _bins = false;
};

struct Seq {
  Stream fo;
  Stream de;
  double fo_head = 1;
  double de_head = 1;
  bool gcd = false;
  bool linear = false;

  void Scale(double factor) {
    for (auto* s : {&fo, &de}) {
      s->count *= factor;
      s->bp *= factor;
      s->patched *= factor;
      s->bins.huf *= factor;
      s->bins.fse *= factor;
    }
  }
};

struct ValuesPick {
  Values mode = Values::For;
  LeafPick leaf;
  AutoEstimate est;
};

ValuesPick BestValues(const Seq& q, const Weights& w) {
  const auto count = q.fo.count;
  const auto f = BestLeaf(q.fo, w, true);
  const auto d = BestLeaf(q.de, w, false);
  const ValuesPick by_for{
    Values::For,
    f,
    {q.fo_head + f.bytes, f.ns + (q.gcd ? kGcdRow * count : 0), f.access}};
  const ValuesPick by_delta{
    Values::Delta,
    d,
    {q.de_head + 1 + d.bytes + Steps(count, w.page), d.ns + kDeltaRow * count,
     d.access + PerAccess(count, w.page, kPrefixRow)}};
  const auto cost = [&](const AutoEstimate& e) {
    return w.Cost(e.bytes, e.ns, e.access);
  };
  return w.direct || cost(by_for.est) <= cost(by_delta.est) ? by_for : by_delta;
}

struct Candidate {
  Kind kind = Kind::For;
  Leaf first = Leaf::Bitpack;
  Leaf second = Leaf::Bitpack;
  Values values = Values::For;
  uint32_t page = 0;
  uint8_t frame = 0;
  AutoEstimate est;
  double cost = std::numeric_limits<double>::infinity();
};

using Candidates = std::vector<Candidate>;

double DistinctEstimate(std::span<const int64_t> values, AutoScratch& s) {
  const auto bits = std::clamp(
    static_cast<unsigned>(std::bit_width(values.size())) + 1, 10U, kBitmapBits);
  const auto total = size_t{1} << bits;
  auto& bitmap = s.bitmap;
  bitmap.assign(total / 64, 0);
  for (const auto v : values) {
    const auto h =
      (static_cast<uint64_t>(v) * 0x9E3779B97F4A7C15ULL) >> (64 - bits);
    bitmap[h >> 6] |= uint64_t{1} << (h & 63);
  }
  size_t ones = 0;
  for (const auto word : bitmap) {
    ones += static_cast<size_t>(std::popcount(word));
  }
  if (ones >= total) {
    return static_cast<double>(values.size());
  }
  const auto m = static_cast<double>(total);
  return -m * std::log(static_cast<double>(total - ones) / m);
}

struct Facts {
  uint64_t base = 0;
  uint64_t span = 0;
  uint64_t g = 1;
  double bp = 0;
  double width = 0;
  double delta_bp = 0;
  double delta_width = 0;
  bool linear = false;
};

struct Shape {
  size_t chunk = 0;
  size_t stride = 0;
  size_t rows = 0;
  const Facts* facts = nullptr;

  uint64_t Real(size_t at) const noexcept {
    return chunk == 0 ? at : at / kEstimateChunk * stride + at % kEstimateChunk;
  }

  size_t Start(size_t at) const noexcept {
    return chunk == 0 ? 0 : at - at % kEstimateChunk;
  }
};

struct Basics {
  uint64_t base = 0;
  uint64_t g = 1;
  uint64_t dg = 1;
  uint64_t span = 0;
  double scale = 1;
  bool bins = false;
  unsigned shift = 0;
  uint64_t inverse = 1;

  void Divide(uint64_t divisor, bool deltas) noexcept {
    g = divisor;
    dg = deltas ? divisor : 1;
    shift = static_cast<unsigned>(std::countr_zero(divisor));
    const auto odd = divisor >> shift;
    inverse = odd;
    for (int i = 0; i < 5; ++i) {
      inverse *= 2 - odd * inverse;
    }
  }

  uint64_t Exact(uint64_t x) const noexcept {
    return g == 1 ? x : (x >> shift) * inverse;
  }

  uint64_t Scaled(int64_t v) const noexcept {
    return Exact(static_cast<uint64_t>(v) - base);
  }

  uint64_t Delta(int64_t v, int64_t prev) const noexcept {
    const auto d = static_cast<int64_t>(static_cast<uint64_t>(v) -
                                        static_cast<uint64_t>(prev));
    return ZigZag(dg == 1 ? d
                          : static_cast<int64_t>(
                              static_cast<uint64_t>(d >> shift) * inverse));
  }

  double ForHead() const noexcept {
    return 1 + VarintBytes(base) + VarintBytes(g);
  }
};

}  // namespace

struct AutoProfile {
  Acc fo;
  Acc de;
  Acc heads;
  Acc head_deltas;
  Acc lengths;
  Acc codes;
  Acc aux;
  std::vector<uint32_t> ids;
  std::vector<uint32_t> prefix;
  std::vector<uint32_t> counts;
  std::vector<uint32_t> run_counts;
  std::vector<uint32_t> order;
  std::vector<uint32_t> remap;
  std::array<std::vector<uint32_t>, 3> stamps;
  std::array<std::vector<uint32_t>, 3> distinct;
  std::vector<uint32_t> last;
  std::array<Stat, 5> dist;
  std::array<Stat, 5> lit_fo;
  std::array<Stat, 5> lit_de;
  std::array<std::array<uint64_t, kMaxMinis>, 5> dist_max;
  std::array<Stat, 4> lit_inner;
  std::array<uint64_t, 4> ones;
  std::vector<uint64_t> lows;
  std::vector<uint64_t> highs;
  std::vector<uint64_t> froms;
  std::vector<uint64_t> block_lows;
  std::vector<uint64_t> block_highs;
  std::vector<int64_t> block_delta_lows;
  std::vector<int64_t> block_delta_highs;
  std::vector<int64_t> days;
  std::vector<int64_t> times;
  containers::FlatHashMap<int64_t, uint32_t> index;
  EncodeScratch encode;
  std::array<Block, 2> blocks;
};

namespace {

AutoProfile& ProfileOf(AutoScratch& s) {
  if (!s.profile) {
    s.profile = std::make_shared<AutoProfile>();
  }
  return *s.profile;
}

EncodeScratch& EncoderOf(AutoScratch& s) { return ProfileOf(s).encode; }

void ScanRuns(std::span<const int64_t> w, size_t chunk, const Basics& b,
              AutoProfile& p, AutoScratch& s) {
  auto& runs = s.runs;
  auto& lengths = s.lengths;
  auto& starts = s.rows;
  runs.clear();
  lengths.clear();
  starts.clear();
  bool any = false;
  int64_t last = 0;
  const auto emit = [&](int64_t v, size_t start, size_t n) {
    p.lengths.Add(n - 1);
    p.heads.Add(b.Scaled(v));
    if (any) {
      p.head_deltas.Add(b.Delta(v, last));
    }
    any = true;
    last = v;
    runs.push_back(v);
    lengths.push_back(n);
    starts.push_back(start);
  };
  for (size_t c0 = 0; c0 < w.size(); c0 += chunk) {
    const auto c1 = std::min(w.size(), c0 + chunk);
    auto prev = w[c0];
    p.fo.Add(b.Scaled(prev));
    auto start = c0;
    for (auto i = c0 + 1; i < c1; ++i) {
      const auto v = w[i];
      p.fo.Add(b.Scaled(v));
      p.de.Add(b.Delta(v, prev));
      if (v != prev) {
        emit(prev, start, i - start);
        start = i;
      }
      prev = v;
    }
    emit(prev, start, c1 - start);
  }
}

size_t BuildIds(const Basics& b, size_t m, AutoScratch& s, AutoProfile& p,
                bool& sorted) {
  const auto& heads = s.runs;
  auto& dict = s.dict;
  auto& ids = p.ids;
  dict.clear();
  ids.resize(heads.size());
  if (b.span < kDirectSpan * m) {
    auto& present = s.bitmap;
    present.assign(b.span / 64 + 1, 0);
    for (const auto v : heads) {
      const auto at = static_cast<uint64_t>(v) - b.base;
      present[at >> 6] |= uint64_t{1} << (at & 63);
    }
    auto& prefix = p.prefix;
    prefix.resize(present.size());
    uint32_t total = 0;
    for (size_t w = 0; w < present.size(); ++w) {
      prefix[w] = total;
      for (auto word = present[w]; word != 0; word &= word - 1) {
        dict.push_back(static_cast<int64_t>(
          b.base + w * 64 + static_cast<uint64_t>(std::countr_zero(word))));
      }
      total += static_cast<uint32_t>(std::popcount(present[w]));
    }
    for (size_t r = 0; r < heads.size(); ++r) {
      const auto at = static_cast<uint64_t>(heads[r]) - b.base;
      ids[r] = prefix[at >> 6] +
               static_cast<uint32_t>(std::popcount(
                 present[at >> 6] & ((uint64_t{1} << (at & 63)) - 1)));
    }
    sorted = true;
    return dict.size();
  }
  auto& index = p.index;
  index.clear();
  for (size_t r = 0; r < heads.size(); ++r) {
    const auto [it, fresh] =
      index.try_emplace(heads[r], static_cast<uint32_t>(dict.size()));
    if (fresh) {
      dict.push_back(heads[r]);
    }
    ids[r] = it->second;
  }
  sorted = false;
  return dict.size();
}

void SortIds(AutoScratch& s, AutoProfile& p) {
  SortDict(s.dict, p.remap, p.encode.items, p.encode.spare);
  for (auto& id : p.ids) {
    id = p.remap[id];
  }
}

void EstimateLocal(size_t m, const Basics& b, const AutoParams& params,
                   AutoScratch& s, AutoProfile& p, const LeafPick& dl,
                   Candidates& out) {
  const auto& dict = s.dict;
  const auto d = dict.size();
  const auto n = static_cast<double>(m);
  for (size_t k = 0; k < kLocalLogs.size(); ++k) {
    p.stamps[k].assign(d, UINT32_MAX);
    p.distinct[k].assign((m >> kLocalLogs[k]) + 1, 0);
  }
  for (size_t r = 0; r < p.ids.size(); ++r) {
    const auto id = p.ids[r];
    const auto first = s.rows[r];
    const auto last = first + s.lengths[r] - 1;
    for (size_t k = 0; k < kLocalLogs.size(); ++k) {
      auto& stamp = p.stamps[k][id];
      auto& distinct = p.distinct[k];
      for (auto f = first >> kLocalLogs[k]; f <= last >> kLocalLogs[k]; ++f) {
        if (stamp != f) {
          stamp = static_cast<uint32_t>(f);
          ++distinct[f];
        }
      }
    }
  }
  const auto dd = static_cast<double>(d);
  for (size_t k = 0; k < kLocalLogs.size(); ++k) {
    const auto log = kLocalLogs[k];
    const auto size = size_t{1} << log;
    const auto frames = (m + size - 1) / size;
    uint64_t lists = 0;
    p.aux.Reset(b.bins, b.scale);
    for (size_t f = 0; f < frames; ++f) {
      const auto distinct = std::max<uint64_t>(p.distinct[k][f], 1);
      lists += distinct;
      p.aux.Uniform(distinct - 1, std::min(size, m - f * size));
    }
    const auto latents = p.aux.Finish();
    const auto side = 1 + VarintBytes(lists) + 1 +
                      FlatBitpack(lists, d == 0 ? 0 : d - 1) + 1 +
                      FlatBitpack(frames, lists);
    for (const auto page : params.pages) {
      const Weights w{params.lambda, params.mu, page, params.direct,
                      params.plain};
      const auto cl = BestLeaf(latents, w, true);
      out.push_back({.kind = Kind::Local,
                     .first = dl.leaf,
                     .second = cl.leaf,
                     .page = page,
                     .frame = log,
                     .est = {1 + VarintBytes(d) +
                               VarintBytes(static_cast<uint64_t>(dict[0])) +
                               dl.bytes + side + cl.bytes,
                             dl.ns + kDeltaRow * dd + cl.ns + kLocalRow * n +
                               kBpLatent * static_cast<double>(lists),
                             cl.access + dl.access + 2 * kBpDirect}});
    }
  }
}

void EstimateDict(size_t m, const Basics& b, const AutoParams& params,
                  AutoScratch& s, AutoProfile& p, Candidates& out) {
  const auto n = static_cast<double>(m);
  const auto& dict = s.dict;
  const auto d = dict.size();
  const auto& ids = p.ids;
  const auto& lengths = s.lengths;
  const auto& counts = p.counts;
  p.aux.Reset(b.bins, b.scale);
  for (size_t i = 1; i < d; ++i) {
    p.aux.Add(static_cast<uint64_t>(dict[i]) -
              static_cast<uint64_t>(dict[i - 1]));
  }
  const auto dict_stream = p.aux.Finish();
  p.codes.Reset(b.bins, b.scale);
  for (size_t r = 0; r < ids.size(); ++r) {
    p.codes.Repeat(ids[r], lengths[r]);
  }
  auto codes = p.codes.Finish();
  if (b.bins) {
    codes.bins = ValueBins(
      d, [](size_t i) { return i; }, [&](size_t i) { return counts[i]; }, m,
      b.scale);
  }
  const auto dd = static_cast<double>(d);
  const Weights flat{params.lambda, params.mu, 0, params.direct, params.plain};
  const auto dl = BestLeaf(dict_stream, flat, false);
  for (const auto page : params.pages) {
    const Weights w{params.lambda, params.mu, page, params.direct,
                    params.plain};
    const auto cl = BestLeaf(codes, w, true);
    out.push_back({.kind = Kind::Dict,
                   .first = dl.leaf,
                   .second = cl.leaf,
                   .page = page,
                   .est = {1 + VarintBytes(d) +
                             VarintBytes(static_cast<uint64_t>(dict[0])) +
                             dl.bytes + cl.bytes,
                           dl.ns + kDeltaRow * dd + cl.ns + kDictRow * n,
                           cl.access + dl.access + kDeltaRow * dd / kTouched}});
  }
  auto& order = p.order;
  OrderByCount(counts, order, p.encode.items, p.encode.spare);
  auto& frank = p.remap;
  frank.resize(d);
  for (uint32_t r = 0; r < d; ++r) {
    frank[order[r]] = r;
  }
  p.codes.Reset(b.bins, b.scale);
  for (size_t r = 0; r < ids.size(); ++r) {
    p.codes.Repeat(frank[ids[r]], lengths[r]);
  }
  auto fcodes = p.codes.Finish();
  if (b.bins) {
    fcodes.bins = ValueBins(
      d, [](size_t i) { return i; }, [&](size_t i) { return counts[order[i]]; },
      m, b.scale);
  }
  p.aux.Reset(b.bins, b.scale);
  for (uint32_t r = 0; r < d; ++r) {
    p.aux.Add(static_cast<uint64_t>(dict[order[r]]) -
              static_cast<uint64_t>(dict[0]));
  }
  const auto fdict = p.aux.Finish();
  const auto fl = BestLeaf(fdict, flat, false);
  for (const auto page : params.pages) {
    const Weights w{params.lambda, params.mu, page, params.direct,
                    params.plain};
    const auto cl = BestLeaf(fcodes, w, true);
    out.push_back(
      {.kind = Kind::DictFreq,
       .first = fl.leaf,
       .second = cl.leaf,
       .page = page,
       .est = {1 + VarintBytes(d) +
                 VarintBytes(static_cast<uint64_t>(dict[0])) + fl.bytes +
                 cl.bytes,
               fl.ns + cl.ns + kDictRow * n, cl.access + fl.access}});
  }
  if (m >= 4 * (size_t{1} << kLocalLogs.back())) {
    EstimateLocal(m, b, params, s, p, dl, out);
  }
}

void EstimateLookback(size_t m, const Shape& shape, const Basics& b,
                      const AutoParams& params, AutoScratch& s, AutoProfile& p,
                      Candidates& out) {
  const auto pages = std::min<size_t>(params.pages.size(), p.lit_inner.size());
  std::array<uint64_t, 4> limits{};
  std::array<size_t, 4> order{};
  for (size_t k = 0; k < pages; ++k) {
    const auto page = params.pages[k];
    limits[k] = page == 0 || shape.rows <= page ? kNoValue : page;
    order[k] = k;
  }
  std::sort(order.begin(), order.begin() + static_cast<ptrdiff_t>(pages),
            [&](size_t x, size_t y) { return limits[x] < limits[y]; });
  std::array<uint64_t, 4> sorted{};
  std::array<unsigned, 4> shifts{};
  for (size_t j = 0; j < pages; ++j) {
    sorted[j] = limits[order[j]];
    shifts[j] = sorted[j] == kNoValue
                  ? 0
                  : static_cast<unsigned>(std::countr_zero(sorted[j]));
  }
  for (size_t l = 0; l <= pages; ++l) {
    p.dist[l].Reset();
    p.lit_fo[l].Reset();
    p.lit_de[l].Reset();
    p.dist_max[l].fill(0);
  }
  for (size_t j = 0; j < pages; ++j) {
    p.lit_inner[j].Reset();
    p.ones[j] = 0;
  }
  auto& last = p.last;
  last.assign(s.dict.size(), UINT32_MAX);
  const auto& runs = s.runs;
  int64_t prev_head = runs.empty() ? 0 : runs[0];
  for (size_t r = 0; r < runs.size(); ++r) {
    const auto v = runs[r];
    const auto id = p.ids[r];
    const auto a = s.rows[r];
    const auto len = s.lengths[r];
    const auto prev = last[id];
    last[id] = static_cast<uint32_t>(a + len - 1);
    const auto ra = shape.Real(a);
    auto level = pages;
    uint64_t d = 0;
    if (prev != UINT32_MAX && prev >= shape.Start(a)) {
      d = a - prev;
      const auto x = (ra - d) ^ ra;
      level = 0;
      while (level < pages && x >= sorted[level]) {
        ++level;
      }
    }
    if (level < pages) {
      p.dist[level].Add(d, b.bins);
      auto& top = p.dist_max[level][a >> 10];
      top = std::max(top, d);
    }
    if (level > 0) {
      p.lit_fo[level].Add(b.Scaled(v), b.bins);
      p.lit_de[level].Add(b.Delta(v, prev_head), b.bins);
    }
    prev_head = v;
    if (len > 1) {
      for (size_t j = 0; j < pages; ++j) {
        const auto starts =
          sorted[j] == kNoValue
            ? 0
            : ((ra + len - 1) >> shifts[j]) - (ra >> shifts[j]);
        p.ones[j] += len - 1 - starts;
        if (starts != 0) {
          p.lit_inner[j].Add(b.Scaled(v), b.bins, starts);
        }
      }
    }
  }
  const auto n = static_cast<double>(m);
  const auto minis = (m + kMini - 1) / kMini;
  for (size_t j = 0; j < pages; ++j) {
    Stat lit_fo = p.lit_inner[j];
    Stat lit_de;
    if (lit_fo.count != 0) {
      lit_de.Add(0, b.bins, lit_fo.count);
    }
    for (size_t l = j + 1; l <= pages; ++l) {
      lit_fo.Merge(p.lit_fo[l], b.bins);
      lit_de.Merge(p.lit_de[l], b.bins);
    }
    const auto literals = lit_fo.count;
    const auto share = static_cast<double>(literals) / n;
    if (share > 0.95) {
      continue;
    }
    Stat dist;
    std::array<uint64_t, kMaxMinis> lows{};
    std::array<uint64_t, kMaxMinis> highs{};
    for (size_t l = 0; l <= j; ++l) {
      dist.Merge(p.dist[l], b.bins);
      for (size_t k = 0; k < minis; ++k) {
        highs[k] = std::max(highs[k], p.dist_max[l][k]);
      }
    }
    dist.Add(1, b.bins, p.ones[j]);
    dist.Add(0, b.bins, literals);
    double bits = 0;
    for (size_t k = 0; k < minis; ++k) {
      highs[k] = std::max<uint64_t>(highs[k], p.ones[j] != 0 ? 1 : 0);
      bits += static_cast<double>(std::min(kMini, m - k * kMini)) *
              std::bit_width(highs[k]);
    }
    const auto dist_stream =
      StreamOf(dist,
               static_cast<double>(
                 BitpackSize({lows.data(), minis}, {highs.data(), minis}, m)),
               bits / n, b.bins, b.scale);
    Seq q;
    if (literals == 0) {
      q.fo = q.de = Trivial(0);
    } else {
      const auto fo_span = lit_fo.hi - lit_fo.lo;
      q.fo = StreamOf(lit_fo, FlatBitpack(literals, fo_span),
                      std::bit_width(fo_span), b.bins, b.scale);
      q.de = StreamOf(lit_de, FlatBitpack(literals, lit_de.hi),
                      std::bit_width(lit_de.hi), b.bins, b.scale);
    }
    q.fo_head = q.de_head = b.ForHead();
    q.gcd = b.g > 1;
    const auto page = params.pages[order[j]];
    const Weights w{params.lambda, params.mu, page, params.direct,
                    params.plain};
    const auto v = BestValues(q, w);
    const auto dl = BestLeaf(dist_stream, w, false);
    const auto literal_row =
      v.leaf.leaf == Leaf::Bitpack ? kBpUnpack : kHufRandom + kOffsets;
    out.push_back(
      {.kind = Kind::Lookback,
       .first = dl.leaf,
       .second = v.leaf.leaf,
       .values = v.mode,
       .page = page,
       .est = {
         2 + VarintBytes(std::max<uint64_t>(literals, 1)) + dl.bytes +
           v.est.bytes + Steps(n, page),
         dl.ns + v.est.ns + kLookbackRow * n,
         dl.access + PerAccess(n, page, kResolveRow + share * literal_row)}});
  }
}

void EstimateFrame(std::span<const int64_t> w, const Basics& b,
                   const AutoParams& params, AutoProfile& p, Candidates& out) {
  constexpr size_t kGroup = size_t{1} << kFrameLogs.front();
  const auto m = w.size();
  if (m < 4 * (size_t{1} << kFrameLogs.back())) {
    return;
  }
  const auto groups = (m + kGroup - 1) / kGroup;
  auto& lows = p.lows;
  auto& highs = p.highs;
  lows.resize(groups);
  highs.resize(groups);
  for (size_t g = 0; g < groups; ++g) {
    const auto [lo, hi] = std::ranges::minmax(
      w.subspan(g * kGroup, std::min(kGroup, m - g * kGroup)));
    lows[g] = static_cast<uint64_t>(lo) - b.base;
    highs[g] = static_cast<uint64_t>(hi) - b.base;
  }
  constexpr size_t kEvery = 4;
  constexpr size_t kLogs = kFrameLogs.size();
  const auto n = static_cast<double>(m);
  const auto minis = (m + kMini - 1) / kMini;
  struct Shaped {
    Stream latents;
    double head = 0;
    size_t frames = 0;
    size_t from = 0;
    std::array<uint64_t, kMaxMinis> tops{};
    Histogram hist{};
  };
  std::array<Shaped, kLogs> shapes;
  auto& froms = p.froms;
  froms.clear();
  for (size_t k = 0; k < kLogs; ++k) {
    const auto size = size_t{1} << kFrameLogs[k];
    const auto per = size / kGroup;
    auto& shape = shapes[k];
    shape.frames = (groups + per - 1) / per;
    shape.from = froms.size();
    uint64_t base_lo = kNoValue;
    uint64_t base_hi = 0;
    for (size_t f = 0; f < shape.frames; ++f) {
      auto from = kNoValue;
      uint64_t to = 0;
      for (auto g = f * per; g < std::min(groups, (f + 1) * per); ++g) {
        from = std::min(from, lows[g]);
        to = std::max(to, highs[g]);
      }
      froms.push_back(from);
      base_lo = std::min(base_lo, b.Exact(from));
      base_hi = std::max(base_hi, b.Exact(from));
      auto& top = shape.tops[std::min((f * size) / kMini, kMaxMinis - 1)];
      top = std::max(top, b.Exact(to - from));
    }
    shape.head = 1 + b.ForHead() + FlatBitpack(shape.frames, base_hi - base_lo);
  }
  for (size_t i = 0; i < m; i += kEvery) {
    const auto x = static_cast<uint64_t>(w[i]) - b.base;
    for (size_t k = 0; k < kLogs; ++k) {
      auto& shape = shapes[k];
      ++shape.hist[std::bit_width(
        b.Exact(x - froms[shape.from + (i >> kFrameLogs[k])]))];
    }
  }
  const std::array<uint64_t, kMaxMinis> zeros{};
  std::array<double, kLogs> costs;
  for (size_t k = 0; k < kLogs; ++k) {
    auto& shape = shapes[k];
    auto& l = shape.latents;
    double bits = 0;
    for (size_t j = 0; j < minis; ++j) {
      bits += static_cast<double>(std::min(kMini, m - j * kMini)) *
              std::bit_width(shape.tops[j]);
    }
    l.count = n;
    l.bp = static_cast<double>(
      BitpackSize({zeros.data(), minis}, {shape.tops.data(), minis}, m));
    l.width = bits / n;
    FitPatchedMinis(shape.hist, static_cast<double>((m + kEvery - 1) / kEvery),
                    {zeros.data(), minis}, {shape.tops.data(), minis}, m, l);
    l.bins = {kInf, kInf, 0};
    costs[k] = shape.head + std::min(l.bp, l.patched);
  }
  if (b.bins) {
    std::array<size_t, kLogs> order;
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(),
              [&](size_t x, size_t y) { return costs[x] < costs[y]; });
    for (size_t r = 0; r < 2; ++r) {
      const auto k = order[r];
      p.aux.Reset(b.bins, b.scale);
      for (size_t i = 0; i < m; i += kEvery) {
        p.aux.Repeat(b.Exact(static_cast<uint64_t>(w[i]) - b.base -
                             froms[shapes[k].from + (i >> kFrameLogs[k])]),
                     std::min(kEvery, m - i));
      }
      shapes[k].latents.bins = p.aux.Finish().bins;
    }
  }
  for (size_t k = 0; k < kFrameLogs.size(); ++k) {
    const auto& shape = shapes[k];
    for (const auto page : params.pages) {
      const Weights wt{params.lambda, params.mu, page, params.direct,
                       params.plain};
      const auto l = BestLeaf(shape.latents, wt, true);
      out.push_back(
        {.kind = Kind::Frame,
         .first = l.leaf,
         .second = l.leaf,
         .page = page,
         .frame = kFrameLogs[k],
         .est = {shape.head + l.bytes,
                 l.ns + kFrameRow * n + (b.g > 1 ? kGcdRow * n : 0) +
                   kBpLatent * static_cast<double>(shape.frames),
                 l.access + kBpDirect}});
    }
  }
}

Candidates EstimateAll(std::span<const int64_t> w, const Shape& shape,
                       const AutoParams& params, AutoScratch& s);

void EstimateSplit(std::span<const int64_t> w, const Shape& shape,
                   const Basics& b, const AutoParams& params, AutoScratch& s,
                   AutoProfile& p, Candidates& out) {
  constexpr size_t kSamples = 256;
  const auto n = w.size();
  if (n < 8192 || !params.split) {
    return;
  }
  auto whole = params;
  whole.split = false;
  std::array<uint64_t, kSamples> rems;
  for (size_t k = 0; k < kSplitModuli.size(); ++k) {
    const auto m = kSplitModuli[k];
    const auto day = static_cast<uint64_t>(m);
    if (b.span < 2 * day || b.span / day > n) {
      continue;
    }
    for (size_t i = 0; i < kSamples; ++i) {
      const auto v = w[SampleAt(i, n / kSamples)];
      rems[i] = static_cast<uint64_t>(v - FloorDiv(v, m) * m);
    }
    absl::c_sort(rems);
    size_t top = 1;
    size_t run = 1;
    size_t distinct = 1;
    for (size_t i = 1; i < kSamples; ++i) {
      run = rems[i] == rems[i - 1] ? run + 1 : 1;
      distinct += rems[i] != rems[i - 1] ? 1 : 0;
      top = std::max(top, run);
    }
    if (top * 20 < kSamples && distinct * 4 > kSamples) {
      continue;
    }
    SplitParts(w, m, p.days, p.times);
    AutoEstimate total{3 + VarintBytes(day) + 2 * VarintBytes(shape.rows),
                       kSplitRow * static_cast<double>(n), 0};
    auto inner = shape;
    inner.facts = nullptr;
    for (const auto* part : {&p.days, &p.times}) {
      const auto c = EstimateAll(*part, inner, whole, s);
      const auto best = absl::c_min_element(
        c,
        [](const Candidate& x, const Candidate& y) { return x.cost < y.cost; });
      if (best == c.end()) {
        return;
      }
      total.bytes += best->est.bytes;
      total.ns += best->est.ns;
      total.access += best->est.access;
    }
    out.push_back({.kind = Kind::Split,
                   .frame = static_cast<uint8_t>(k + 1),
                   .est = total});
  }
}

Candidates EstimateAll(std::span<const int64_t> w, const Shape& shape,
                       const AutoParams& params, AutoScratch& s) {
  Candidates c;
  auto& p = ProfileOf(s);
  const auto m = w.size();
  const auto n = static_cast<double>(m);
  Basics b;
  b.bins = !params.plain && !params.direct;
  if (m != 0) {
    if (shape.facts != nullptr) {
      b.base = shape.facts->base;
      b.span = shape.facts->span;
      b.Divide(shape.facts->g, b.span < kDeltaGcdSpan);
    } else {
      const auto [mn, mx] = std::ranges::minmax(w);
      b.base = static_cast<uint64_t>(mn);
      b.span = static_cast<uint64_t>(mx) - b.base;
      b.Divide(ScaleOf(w, b.base), b.span < kDeltaGcdSpan);
    }
    b.scale = std::max(1.0, static_cast<double>(shape.rows) / n);
  }
  p.fo.Reset(b.bins, b.scale);
  p.de.Reset(b.bins, b.scale);
  p.heads.Reset(b.bins, b.scale);
  p.head_deltas.Reset(b.bins, b.scale);
  p.lengths.Reset(b.bins, b.scale);
  s.runs.clear();
  if (m != 0) {
    ScanRuns(w, shape.chunk == 0 ? m : shape.chunk, b, p, s);
  }
  bool dict = false;
  bool lookback = false;
  size_t distinct = 0;
  if (m != 0) {
    const auto estimate = DistinctEstimate(s.runs, s);
    const auto runs = static_cast<double>(s.runs.size());
    dict = estimate <= kDictExact && estimate <= n / 2;
    lookback = !params.direct && estimate < kLookbackHeads * runs;
    if (dict || lookback) {
      bool sorted = false;
      distinct = BuildIds(b, m, s, p, sorted);
      if (!sorted) {
        SortIds(s, p);
      }
      p.counts.assign(distinct, 0);
      p.run_counts.assign(distinct, 0);
      for (size_t r = 0; r < p.ids.size(); ++r) {
        p.counts[p.ids[r]] += static_cast<uint32_t>(s.lengths[r]);
        ++p.run_counts[p.ids[r]];
      }
    }
  }
  const auto value = [&](size_t i) { return b.Scaled(s.dict[i]); };
  bool linear = false;
  {
    Seq q;
    q.fo = p.fo.Finish();
    if (shape.facts != nullptr && m != 0) {
      q.fo.bp = shape.facts->bp / b.scale;
      q.fo.width = shape.facts->width;
      FitPatchedMinis(p.fo.Hist(), q.fo.count, p.block_lows, p.block_highs,
                      shape.rows, q.fo);
      q.fo.patched /= b.scale;
    }
    if (distinct != 0 && b.bins) {
      q.fo.bins = ValueBins(
        distinct, value, [&](size_t i) { return p.counts[i]; }, m, b.scale);
    }
    q.de = p.de.Finish();
    q.linear = m > 1 && p.de.Constant();
    if (shape.facts != nullptr && m > 1) {
      q.de.bp = shape.facts->delta_bp / b.scale;
      q.de.width = shape.facts->delta_width;
      q.linear = shape.facts->linear;
      FitPatchedMinis(
        p.de.Hist(), q.de.count,
        {reinterpret_cast<const uint64_t*>(p.block_delta_lows.data()),
         p.block_delta_lows.size()},
        {reinterpret_cast<const uint64_t*>(p.block_delta_highs.data()),
         p.block_delta_highs.size()},
        shape.rows, q.de);
      q.de.patched /= b.scale;
    }
    q.gcd = b.g > 1;
    q.fo_head = b.ForHead();
    q.de_head = 1 + VarintBytes(m == 0 ? 0 : static_cast<uint64_t>(w[0])) +
                VarintBytes(b.dg);
    linear = q.linear;
    for (const auto page : params.pages) {
      const Weights w{params.lambda, params.mu, page, params.direct,
                      params.plain};
      const auto f = BestLeaf(q.fo, w, true);
      c.push_back({.kind = Kind::For,
                   .first = f.leaf,
                   .second = f.leaf,
                   .page = page,
                   .est = {q.fo_head + f.bytes,
                           f.ns + (q.gcd ? kGcdRow * n : 0), f.access}});
      const auto d = BestLeaf(q.de, w, q.linear);
      c.push_back(
        {.kind = Kind::Delta,
         .first = d.leaf,
         .second = d.leaf,
         .page = page,
         .est = {q.de_head + 1 + d.bytes + Steps(n, page), d.ns + kDeltaRow * n,
                 d.access + (q.linear ? 0 : PerAccess(n, page, kPrefixRow))}});
    }
  }
  {
    const auto runs = static_cast<double>(s.runs.size());
    const auto lengths = p.lengths.Finish();
    Seq q;
    q.fo = p.heads.Finish();
    if (distinct != 0 && b.bins) {
      q.fo.bins = ValueBins(
        distinct, value, [&](size_t i) { return p.run_counts[i]; },
        s.runs.size(), b.scale);
    }
    q.de = p.head_deltas.Finish();
    q.gcd = b.g > 1;
    q.fo_head = b.ForHead();
    q.de_head = 1 + VarintBytes(m == 0 ? 0 : static_cast<uint64_t>(w[0])) +
                VarintBytes(b.dg);
    for (const auto page : params.pages) {
      const Weights w{params.lambda, params.mu, page, params.direct,
                      params.plain};
      const auto v = BestValues(q, w);
      const auto l = BestLeaf(lengths, w, false);
      c.push_back(
        {.kind = Kind::Rle,
         .first = v.leaf.leaf,
         .second = l.leaf,
         .values = v.mode,
         .page = page,
         .est = {2 + VarintBytes(s.runs.size()) + v.est.bytes + l.bytes +
                   Steps(runs, page),
                 v.est.ns + l.ns + kRleRow * n + kRleRun * runs,
                 v.est.access + l.access + PerAccess(runs, page, kPrefixRow)}});
    }
  }
  if (m != 0) {
    if (lookback) {
      EstimateLookback(m, shape, b, params, s, p, c);
    }
    if (dict) {
      EstimateDict(m, b, params, s, p, c);
    }
    EstimateFrame(w, b, params, p, c);
    EstimateSplit(w, shape, b, params, s, p, c);
  }
  if (params.direct) {
    std::erase_if(c, [&](const Candidate& x) {
      return (x.kind == Kind::Delta && !(x.page == 0 && linear)) ||
             x.kind == Kind::Lookback;
    });
  }
  for (auto& x : c) {
    x.cost = params.Cost(x.est, n);
  }
  return c;
}

std::span<uint64_t> Scratch(std::vector<uint64_t>& v, size_t n) {
  if (v.size() < n) {
    v.resize(n);
  }
  return {v.data(), n};
}

std::span<uint64_t> Bits(std::span<int64_t> out) {
  return {reinterpret_cast<uint64_t*>(out.data()), out.size()};
}

const uint8_t* SkipIndex(const uint8_t* p, uint64_t count) {
  const uint8_t log = *p++;
  return log == 0 ? p : SkipSteps(p, PageCount(count, PageOf(log, count)) - 1);
}

template<bool Zig, bool Scaled, typename O>
uint64_t PrefixInto(const uint64_t* in, O* o, size_t n, uint64_t acc,
                    uint64_t mult) {
  const auto delta = [&](uint64_t v) {
    if constexpr (Zig) {
      v = static_cast<uint64_t>(UnZigZag(v));
    }
    if constexpr (Scaled) {
      v *= mult;
    }
    return v;
  };
  size_t i = 0;
  for (; i + 4 <= n; i += 4) {
    const auto d0 = delta(in[i]);
    const auto d2 = delta(in[i + 2]);
    const auto s01 = d0 + delta(in[i + 1]);
    const auto s0123 = s01 + (d2 + delta(in[i + 3]));
    o[i] = static_cast<O>(acc + d0);
    o[i + 1] = static_cast<O>(acc + s01);
    o[i + 2] = static_cast<O>(acc + s01 + d2);
    o[i + 3] = static_cast<O>(acc + s0123);
    acc += s0123;
  }
  for (; i < n; ++i) {
    acc += delta(in[i]);
    o[i] = static_cast<O>(acc);
  }
  return acc;
}

template<bool Zig, typename O>
uint64_t PrefixInto(const uint64_t* in, O* o, size_t n, uint64_t acc,
                    uint64_t mult) {
  return mult == 1 ? PrefixInto<Zig, false>(in, o, n, acc, 1)
                   : PrefixInto<Zig, true>(in, o, n, acc, mult);
}

template<bool Zig>
void Prefix(std::span<uint64_t> out, uint64_t acc, uint64_t mult = 1) {
  PrefixInto<Zig>(out.data(), out.data(), out.size(), acc, mult);
}

template<typename T>
void Linear(std::span<T> out, uint64_t first, uint64_t step) {
  auto* o = out.data();
  for (size_t i = 0; i < out.size(); ++i) {
    o[i] = static_cast<T>(first + (i + 1) * step);
  }
}

const uint8_t* GetValues(const uint8_t* p, std::span<uint64_t> out) {
  const auto kind = static_cast<Kind>(*p++);
  if (kind == Kind::For) {
    const auto base = GetVarint(p);
    const auto gcd = GetVarint(p);
    if (const auto size = DecodePackedLeaf(p, out, base, gcd); size != 0) {
      return p + size;
    }
    if (gcd == 1) {
      return p + DecodeLeaf(p, out, base);
    }
    p += DecodeLeaf(p, out);
    for (auto& v : out) {
      v = base + v * gcd;
    }
    return p;
  }
  const auto first = GetVarint(p);
  const auto gcd = GetVarint(p);
  p = SkipIndex(p, out.size());
  uint64_t step = 0;
  if (const auto size = ConstantLeaf(p, out.size(), step); size != 0) {
    Linear(out, first, static_cast<uint64_t>(UnZigZag(step)) * gcd);
    return p + size;
  }
  p += DecodeLeaf(p, out);
  Prefix<true>(out, first, gcd);
  return p;
}

template<typename T>
void ShiftFrames(std::span<T> out, std::span<const uint64_t> bases,
                 unsigned log, uint64_t gcd) {
  const size_t m = size_t{1} << log;
  auto* o = out.data();
  const auto n = out.size();
  for (size_t f = 0; f < bases.size(); ++f) {
    const auto end = std::min(n, (f + 1) * m);
    const auto add = static_cast<T>(bases[f] * gcd);
    for (auto i = f * m; i < end; ++i) {
      o[i] = static_cast<T>(o[i] + add);
    }
  }
}

const uint8_t* GetFrames(const uint8_t* p, std::span<uint64_t> out,
                         std::span<uint64_t> bases, unsigned log, uint64_t base,
                         uint64_t gcd) {
  if (const auto size = DecodePackedLeaf(p, out, base, gcd); size != 0) {
    ShiftFrames(out, bases, log, gcd);
    return p + size;
  }
  p += DecodeLeaf(p, out);
  const size_t m = size_t{1} << log;
  for (size_t f = 0; f < bases.size(); ++f) {
    const auto from = base + bases[f] * gcd;
    for (auto i = f * m; i < std::min(out.size(), (f + 1) * m); ++i) {
      out[i] = from + out[i] * gcd;
    }
  }
  return p;
}

const uint8_t* GetDictFreq(const uint8_t* p, std::span<uint64_t> dict) {
  const auto base = GetVarint(p);
  return p + DecodeLeaf(p, dict, base);
}

const uint8_t* GetDict(const uint8_t* p, std::span<uint64_t> dict) {
  const auto first = GetVarint(p);
  if (dict.empty()) {
    return p + DecodeLeaf(p, dict);
  }
  p += DecodeLeaf(p, dict.subspan(1));
  dict[0] = first;
  Prefix<false>(dict.subspan(1), first);
  return p;
}

template<typename T>
void ResolveLocal(std::span<T> out, std::span<const uint64_t> dict,
                  std::span<const uint64_t> lists,
                  std::span<const uint64_t> starts, unsigned log) {
  const size_t m = size_t{1} << log;
  std::array<T, 256> table;
  auto* o = out.data();
  for (size_t f = 0; f < starts.size(); ++f) {
    const auto from = starts[f];
    const auto to = f + 1 < starts.size() ? starts[f + 1] : lists.size();
    for (auto j = from; j < to; ++j) {
      table[j - from] = static_cast<T>(dict[lists[j]]);
    }
    const auto end = std::min(out.size(), (f + 1) * m);
    for (auto i = f * m; i < end; ++i) {
      o[i] = table[o[i]];
    }
  }
}

const uint8_t* GetLocal(IntScratch& st, const uint8_t* p, uint64_t rows,
                        std::span<uint64_t>& dict, std::span<uint64_t>& lists,
                        std::span<uint64_t>& starts, unsigned& log);

template<typename T>
void Expand(std::span<const uint64_t> values, std::span<const uint64_t> lengths,
            std::span<T> out) {
  constexpr size_t kSpan = 16;
  auto* o = out.data();
  const auto n = out.size();
  size_t pos = 0;
  size_t r = 0;
  for (; r < values.size(); ++r) {
    const auto len = lengths[r] + 1;
    if (pos + len + kSpan > n) {
      break;
    }
    const auto v = static_cast<T>(values[r]);
    for (size_t k = 0; k < len; k += kSpan) {
      for (size_t j = 0; j < kSpan; ++j) {
        o[pos + k + j] = v;
      }
    }
    pos += len;
  }
  for (; r < values.size(); ++r) {
    const auto len = lengths[r] + 1;
    std::fill_n(o + pos, len, static_cast<T>(values[r]));
    pos += len;
  }
}

void Resolve(std::span<uint64_t> out, const uint64_t* literals) {
  const auto* lit = literals;
  auto* o = out.data();
  uint64_t prev = 0;
  for (size_t i = 0; i < out.size(); ++i) {
    const auto d = o[i];
    const auto* from = d == 0 ? lit : o + i - d;
    from = reinterpret_cast<const uint64_t*>(
      Pick(d == 1, reinterpret_cast<uintptr_t>(lit),
           reinterpret_cast<uintptr_t>(from)));
    prev = Pick(d == 1, prev, *from);
    lit += d == 0;
    o[i] = prev;
  }
}

const uint8_t* DecodeBlock(IntScratch& st, const uint8_t* p,
                           std::span<uint64_t> out) {
  switch (static_cast<Kind>(*p)) {
    case Kind::For:
    case Kind::Delta:
      return GetValues(p, out);
    case Kind::Rle: {
      ++p;
      const auto runs = GetVarint(p);
      p = SkipIndex(p, runs);
      const auto values = Scratch(st.a, runs);
      const auto lengths = Scratch(st.b, runs);
      p = GetValues(p, values);
      p += DecodeLeaf(p, lengths);
      Expand(values, lengths, out);
      return p;
    }
    case Kind::Dict:
    case Kind::DictFreq: {
      const auto kind = static_cast<Kind>(*p++);
      const auto size = GetVarint(p);
      const auto dict = Scratch(st.a, size);
      p = kind == Kind::Dict ? GetDict(p, dict) : GetDictFreq(p, dict);
      p += DecodeLeaf(p, out);
      for (auto& v : out) {
        v = dict[v];
      }
      return p;
    }
    case Kind::Lookback: {
      ++p;
      const auto count = GetVarint(p);
      p = SkipIndex(p, out.size());
      const auto literals = Scratch(st.a, count + 1);
      p += DecodeLeaf(p, out);
      p = GetValues(p, literals.first(count));
      Resolve(out, literals.data());
      return p;
    }
    case Kind::Frame: {
      ++p;
      const unsigned log = *p++;
      const auto base = GetVarint(p);
      const auto gcd = GetVarint(p);
      const auto bases =
        Scratch(st.a, (out.size() + (size_t{1} << log) - 1) >> log);
      p += DecodeLeaf(p, bases);
      return GetFrames(p, out, bases, log, base, gcd);
    }
    case Kind::Local: {
      std::span<uint64_t> dict;
      std::span<uint64_t> lists;
      std::span<uint64_t> starts;
      unsigned log = 0;
      p = GetLocal(st, p + 1, out.size(), dict, lists, starts, log);
      p += DecodeLeaf(p, out);
      ResolveLocal(out, dict, lists, starts, log);
      return p;
    }
    case Kind::Split: {
      ++p;
      const auto m = GetVarint(p);
      const auto days_size = GetVarint(p);
      const auto* days_at = p;
      p += days_size;
      const auto times_size = GetVarint(p);
      DecodeBlock(st, p, out);
      const auto days = Scratch(st.e, out.size());
      DecodeBlock(st, days_at, days);
      for (size_t i = 0; i < out.size(); ++i) {
        out[i] += days[i] * m;
      }
      return p + times_size;
    }
  }
  throw std::runtime_error{"ints: unknown block kind"};
}

const uint8_t* GetLocal(IntScratch& st, const uint8_t* p, uint64_t rows,
                        std::span<uint64_t>& dict, std::span<uint64_t>& lists,
                        std::span<uint64_t>& starts, unsigned& log) {
  const auto size = GetVarint(p);
  dict = Scratch(st.a, size);
  p = GetDict(p, dict);
  log = *p++;
  lists = Scratch(st.b, GetVarint(p));
  p += DecodeLeaf(p, lists);
  starts = Scratch(st.d, (rows + (uint64_t{1} << log) - 1) >> log);
  return p + DecodeLeaf(p, starts);
}

template<typename T>
bool DecodeNarrowBlock(IntScratch& st, const uint8_t* p, std::span<T> out) {
  const auto n = out.size();
  const auto kind = static_cast<Kind>(*p++);
  switch (kind) {
    case Kind::For: {
      const auto base = GetVarint(p);
      const auto gcd = GetVarint(p);
      return DecodePackedLeaf(p, out, base, gcd) != 0;
    }
    case Kind::Frame: {
      const unsigned log = *p++;
      const auto base = GetVarint(p);
      const auto gcd = GetVarint(p);
      const auto bases = Scratch(st.a, (n + (size_t{1} << log) - 1) >> log);
      p += DecodeLeaf(p, bases);
      if (DecodePackedLeaf(p, out, base, gcd) == 0) {
        return false;
      }
      ShiftFrames(out, bases, log, gcd);
      return true;
    }
    case Kind::Local: {
      std::span<uint64_t> dict;
      std::span<uint64_t> lists;
      std::span<uint64_t> starts;
      unsigned log = 0;
      p = GetLocal(st, p, n, dict, lists, starts, log);
      if (DecodePackedLeaf(p, out, 0) == 0) {
        return false;
      }
      ResolveLocal(out, dict, lists, starts, log);
      return true;
    }
    case Kind::Dict:
    case Kind::DictFreq: {
      const auto size = GetVarint(p);
      const auto dict = Scratch(st.a, size);
      p = kind == Kind::Dict ? GetDict(p, dict) : GetDictFreq(p, dict);
      if (DecodePackedLeaf(p, out, 0) == 0) {
        return false;
      }
      for (auto& v : out) {
        v = static_cast<T>(dict[v]);
      }
      return true;
    }
    case Kind::Delta: {
      const auto first = GetVarint(p);
      const auto gcd = GetVarint(p);
      p = SkipIndex(p, n);
      uint64_t step = 0;
      if (ConstantLeaf(p, n, step) != 0) {
        Linear(out, first, static_cast<uint64_t>(UnZigZag(step)) * gcd);
        return true;
      }
      const auto latents = Scratch(st.c, n);
      DecodeLeaf(p, latents);
      PrefixInto<true>(latents.data(), out.data(), n, first, gcd);
      return true;
    }
    case Kind::Rle: {
      const auto runs = GetVarint(p);
      p = SkipIndex(p, runs);
      const auto values = Scratch(st.a, runs);
      const auto lengths = Scratch(st.b, runs);
      p = GetValues(p, values);
      DecodeLeaf(p, lengths);
      Expand(values, lengths, out);
      return true;
    }
    default:
      return false;
  }
}

uint64_t CountBlock(IntScratch& st, const uint8_t* p, size_t rows,
                    int64_t value) {
  const auto probe = static_cast<uint64_t>(value);
  switch (static_cast<Kind>(*p)) {
    case Kind::Rle: {
      ++p;
      const auto runs = GetVarint(p);
      p = SkipIndex(p, runs);
      const auto values = Scratch(st.a, runs);
      const auto lengths = Scratch(st.b, runs);
      p = GetValues(p, values);
      DecodeLeaf(p, lengths);
      uint64_t n = 0;
      for (size_t r = 0; r < runs; ++r) {
        n += values[r] == probe ? lengths[r] + 1 : 0;
      }
      return n;
    }
    case Kind::Dict: {
      ++p;
      const auto size = GetVarint(p);
      const auto dict = Scratch(st.a, size);
      p = GetDict(p, dict);
      const std::span sorted{reinterpret_cast<const int64_t*>(dict.data()),
                             dict.size()};
      const auto it = absl::c_lower_bound(sorted, value);
      if (it == sorted.end() || *it != value) {
        return 0;
      }
      const auto code = static_cast<uint64_t>(it - sorted.begin());
      const auto codes = Scratch(st.b, rows);
      DecodeLeaf(p, codes);
      return static_cast<uint64_t>(absl::c_count(codes, code));
    }
    case Kind::DictFreq: {
      ++p;
      const auto size = GetVarint(p);
      const auto dict = Scratch(st.a, size);
      p = GetDictFreq(p, dict);
      const auto it = absl::c_find(dict, probe);
      if (it == dict.end()) {
        return 0;
      }
      const auto code = static_cast<uint64_t>(it - dict.begin());
      const auto codes = Scratch(st.b, rows);
      DecodeLeaf(p, codes);
      return static_cast<uint64_t>(absl::c_count(codes, code));
    }
    default: {
      const auto all = Scratch(st.c, rows);
      DecodeBlock(st, p, all);
      return static_cast<uint64_t>(absl::c_count(all, probe));
    }
  }
}

constexpr uint64_t kDenseFrames = 4;

}  // namespace

const uint8_t* ValueReader::Open(const uint8_t* in, uint64_t count,
                                 uint64_t page) {
  const auto* p = in;
  _kind = *p++;
  _count = count;
  _cached = SIZE_MAX;
  _linear = false;
  if (static_cast<Kind>(_kind) == Kind::For) {
    _base = GetVarint(p);
    _gcd = GetVarint(p);
    p = _leaf.Open(p, page);
    _page = _leaf.PageSize();
    return p;
  }
  if (static_cast<Kind>(_kind) != Kind::Delta) {
    throw std::runtime_error{"ints: not a value stream"};
  }
  const auto first = GetVarint(p);
  _gcd = GetVarint(p);
  const uint8_t log = *p++;
  _page = PageOf(log, count);
  if (log != 0) {
    p = GetStarts(p, PageCount(count, _page) - 1, first, _starts);
  } else {
    _starts.assign(1, first);
  }
  p = _leaf.Open(p, log == 0 ? 0 : _page);
  uint64_t step = 0;
  if (_leaf.Constant(step)) {
    _linear = true;
    _base = first;
    _step = static_cast<uint64_t>(UnZigZag(step)) * _gcd;
  }
  return p;
}

std::span<const uint64_t> ValueReader::Values(size_t k, size_t count) {
  if (_cached != k) {
    _cached = k;
    _ready = 0;
    _acc = static_cast<Kind>(_kind) == Kind::For ? 0 : _starts[k];
    if (_buf.size() < _page) {
      _buf.resize(_page);
    }
  }
  if (count > _ready) {
    if (_linear) {
      for (auto t = _ready; t < count; ++t) {
        _buf[t] = _base + (k * _page + t + 1) * _step;
      }
      _ready = count;
      return {_buf.data(), count};
    }
    const auto latents = _leaf.Prefix(k, count);
    const std::span fresh{_buf.data() + _ready, count - _ready};
    if (static_cast<Kind>(_kind) == Kind::For) {
      for (size_t t = 0; t < fresh.size(); ++t) {
        fresh[t] = _base + latents[_ready + t] * _gcd;
      }
    } else {
      _acc = PrefixInto<true>(latents.data() + _ready, fresh.data(),
                              fresh.size(), _acc, _gcd);
    }
    _ready = count;
  }
  return {_buf.data(), count};
}

bool ValueReader::GatherSorted(std::span<const uint32_t> rows,
                               std::span<int64_t> out) {
  if (_linear) {
    for (size_t j = 0; j < rows.size(); ++j) {
      out[j] = static_cast<int64_t>(_base + (uint64_t{rows[j]} + 1) * _step);
    }
    return true;
  }
  if (static_cast<Kind>(_kind) != Kind::For || !_leaf.Packed()) {
    return false;
  }
  auto* bits = reinterpret_cast<uint64_t*>(out.data());
  _leaf.GatherSorted(rows, {bits, rows.size()});
  for (size_t j = 0; j < rows.size(); ++j) {
    bits[j] = _base + bits[j] * _gcd;
  }
  return true;
}

std::pair<uint64_t, uint64_t> ValueReader::Pair(uint64_t i) {
  if (static_cast<Kind>(_kind) == Kind::For) {
    const auto [a, b] = _leaf.Pair(i);
    return {_base + a * _gcd, _base + b * _gcd};
  }
  return {At(i), At(i + 1)};
}

uint64_t ValueReader::At(uint64_t i) {
  if (static_cast<Kind>(_kind) == Kind::For) {
    return _base + _leaf.At(i) * _gcd;
  }
  if (_linear) {
    return _base + (i + 1) * _step;
  }
  const auto k = static_cast<size_t>(i / _page);
  const auto j = static_cast<size_t>(i - k * _page);
  return Values(k, j + 1)[j];
}

void ValueReader::Read(uint64_t begin, std::span<uint64_t> out) {
  if (static_cast<Kind>(_kind) == Kind::For) {
    _leaf.Read(begin, out);
    if (_gcd == 1) {
      for (auto& v : out) {
        v += _base;
      }
    } else {
      for (auto& v : out) {
        v = _base + v * _gcd;
      }
    }
    return;
  }
  if (_linear) {
    for (size_t i = 0; i < out.size(); ++i) {
      out[i] = _base + (begin + i + 1) * _step;
    }
    return;
  }
  for (size_t i = 0; i < out.size();) {
    const auto row = begin + i;
    const auto k = static_cast<size_t>(row / _page);
    const auto j = static_cast<size_t>(row - k * _page);
    const auto take = std::min<size_t>(out.size() - i, _page - j);
    const auto values = Values(k, j + take);
    std::copy_n(values.data() + j, take, out.data() + i);
    i += take;
  }
}

void IntReader::LoadRuns(size_t k) {
  const auto len = static_cast<size_t>(
    std::min<uint64_t>(_page, _items - static_cast<uint64_t>(k) * _page));
  const auto lengths = _codes.Prefix(k, len);
  _run_ends.resize(len);
  auto end = _starts[k];
  for (size_t j = 0; j < len; ++j) {
    end += lengths[j] + 1;
    _run_ends[j] = static_cast<uint32_t>(end);
  }
  const auto values = _values.Values(k, len);
  _run_values.resize(len + numeric::kRunPad);
  std::copy_n(values.data(), len, _run_values.data());
  std::fill_n(_run_values.data() + len, numeric::kRunPad, uint64_t{0});
  _run_page = k;
  _run_typed = 0;
  _run_hint = 0;
}

template<typename U>
const U* IntReader::RunValues() {
  if constexpr (sizeof(U) == sizeof(uint64_t)) {
    return reinterpret_cast<const U*>(_run_values.data());
  } else {
    if (_run_typed != sizeof(U)) {
      const auto n = _run_values.size();
      _run_narrow.resize((n * sizeof(U) + sizeof(uint64_t) - 1) /
                         sizeof(uint64_t));
      auto* narrow = reinterpret_cast<U*>(_run_narrow.data());
      for (size_t j = 0; j < n; ++j) {
        narrow[j] = static_cast<U>(_run_values[j]);
      }
      _run_typed = sizeof(U);
    }
    return reinterpret_cast<const U*>(_run_narrow.data());
  }
}

template<typename T>
void IntReader::ReadRuns(uint64_t begin, T* out, size_t n) {
  using U = std::make_unsigned_t<T>;
  size_t i = 0;
  while (i < n) {
    const auto row = begin + i;
    if (_run_page == SIZE_MAX || row < _starts[_run_page] ||
        row >= _starts[_run_page + 1]) {
      LoadRuns(PageFor(row));
    }
    const std::span<const uint32_t> ends = _run_ends;
    auto run = _run_hint;
    if (run >= ends.size() || ends[run] <= row ||
        (run != 0 && ends[run - 1] > row)) {
      run =
        static_cast<uint32_t>(absl::c_upper_bound(ends, row) - ends.begin());
    }
    const auto take = std::min<uint64_t>(n - i, _starts[_run_page + 1] - row);
    _run_hint = numeric::ExpandRuns(ends, RunValues<U>(), run,
                                    static_cast<uint32_t>(row), take, out + i);
    i += take;
  }
}

template<typename T>
void IntReader::ReadAs(uint64_t begin, std::span<T> out,
                       std::vector<int64_t>& wide) {
  if (static_cast<Kind>(_kind) == Kind::Rle) {
    ReadRuns(begin, out.data(), out.size());
    return;
  }
  if constexpr (sizeof(T) == sizeof(int64_t)) {
    Read(begin, {reinterpret_cast<int64_t*>(out.data()), out.size()});
  } else {
    wide.resize(out.size());
    Read(begin, wide);
    for (size_t i = 0; i < out.size(); ++i) {
      out[i] = static_cast<T>(wide[i]);
    }
  }
}

template<typename T>
size_t IntReader::RunsIn(uint64_t begin, uint64_t count, std::span<T> values,
                         std::span<uint32_t> ends) {
  if (static_cast<Kind>(_kind) != Kind::Rle || count == 0) {
    return 0;
  }
  if (_run_page == SIZE_MAX || begin < _starts[_run_page] ||
      begin >= _starts[_run_page + 1]) {
    LoadRuns(PageFor(begin));
  }
  const auto end = begin + count;
  if (end > _starts[_run_page + 1]) {
    return 0;
  }
  const std::span<const uint32_t> page = _run_ends;
  const auto run =
    static_cast<size_t>(absl::c_upper_bound(page, begin) - page.begin());
  const auto last =
    static_cast<size_t>(absl::c_lower_bound(page, end) - page.begin());
  const auto n = last - run + 1;
  if (n > values.size()) {
    return 0;
  }
  for (size_t i = 0; i < n; ++i) {
    values[i] = static_cast<T>(_run_values[run + i]);
    ends[i] =
      static_cast<uint32_t>(std::min<uint64_t>(page[run + i], end) - begin);
  }
  return n;
}

template size_t IntReader::RunsIn(uint64_t, uint64_t, std::span<int8_t>,
                                  std::span<uint32_t>);
template size_t IntReader::RunsIn(uint64_t, uint64_t, std::span<int16_t>,
                                  std::span<uint32_t>);
template size_t IntReader::RunsIn(uint64_t, uint64_t, std::span<int32_t>,
                                  std::span<uint32_t>);
template size_t IntReader::RunsIn(uint64_t, uint64_t, std::span<int64_t>,
                                  std::span<uint32_t>);
template size_t IntReader::RunsIn(uint64_t, uint64_t, std::span<uint8_t>,
                                  std::span<uint32_t>);
template size_t IntReader::RunsIn(uint64_t, uint64_t, std::span<uint16_t>,
                                  std::span<uint32_t>);
template size_t IntReader::RunsIn(uint64_t, uint64_t, std::span<uint32_t>,
                                  std::span<uint32_t>);
template size_t IntReader::RunsIn(uint64_t, uint64_t, std::span<uint64_t>,
                                  std::span<uint32_t>);

template void IntReader::ReadAs(uint64_t, std::span<int8_t>,
                                std::vector<int64_t>&);
template void IntReader::ReadAs(uint64_t, std::span<int16_t>,
                                std::vector<int64_t>&);
template void IntReader::ReadAs(uint64_t, std::span<int32_t>,
                                std::vector<int64_t>&);
template void IntReader::ReadAs(uint64_t, std::span<int64_t>,
                                std::vector<int64_t>&);
template void IntReader::ReadAs(uint64_t, std::span<uint8_t>,
                                std::vector<int64_t>&);
template void IntReader::ReadAs(uint64_t, std::span<uint16_t>,
                                std::vector<int64_t>&);
template void IntReader::ReadAs(uint64_t, std::span<uint32_t>,
                                std::vector<int64_t>&);
template void IntReader::ReadAs(uint64_t, std::span<uint64_t>,
                                std::vector<int64_t>&);

void IntReader::Read(uint64_t begin, std::span<int64_t> out) {
  auto* bits = reinterpret_cast<uint64_t*>(out.data());
  const auto n = out.size();
  switch (static_cast<Kind>(_kind)) {
    case Kind::For:
    case Kind::Delta:
      _values.Read(begin, {bits, n});
      return;
    case Kind::Dict:
    case Kind::DictFreq:
      _codes.Read(begin, {bits, n});
      for (size_t i = 0; i < n; ++i) {
        bits[i] = _dict[bits[i]];
      }
      return;
    case Kind::Frame: {
      _codes.Read(begin, {bits, n});
      for (size_t i = 0; i < n;) {
        const auto row = begin + i;
        const auto f = row >> _frame;
        const auto end =
          std::min<uint64_t>(begin + n, (f + 1) << _frame) - begin;
        const auto from = _base + _bases.At(f) * _gcd;
        if (_gcd == 1) {
          for (; i < end; ++i) {
            bits[i] += from;
          }
        } else {
          for (; i < end; ++i) {
            bits[i] = from + bits[i] * _gcd;
          }
        }
      }
      return;
    }
    case Kind::Local: {
      _codes.Read(begin, {bits, n});
      std::array<uint64_t, 256> table;
      const auto lists = _lists.Count();
      for (size_t i = 0; i < n;) {
        const auto row = begin + i;
        const auto f = row >> _frame;
        const auto end =
          std::min<uint64_t>(begin + n, (f + 1) << _frame) - begin;
        const auto from = _bases.At(f);
        const auto to = f + 1 < _bases.Count() ? _bases.At(f + 1) : lists;
        for (auto j = from; j < to; ++j) {
          table[j - from] = _dict[_lists.At(j)];
        }
        for (; i < end; ++i) {
          bits[i] = table[bits[i]];
        }
      }
      return;
    }
    case Kind::Split: {
      _days->Read(begin, out);
      _split.resize(n);
      _times->Read(begin, _split);
      for (size_t i = 0; i < n; ++i) {
        bits[i] = bits[i] * _modulus + static_cast<uint64_t>(_split[i]);
      }
      return;
    }
    case Kind::Rle:
      ReadRuns(begin, bits, n);
      return;
    case Kind::Lookback: {
      for (size_t i = 0; i < n;) {
        const auto row = begin + i;
        const auto k = PageFor(row);
        const auto j = static_cast<size_t>(row - k * _page);
        const auto take = std::min<size_t>(n - i, _page - j);
        Get(row + take - 1);
        std::copy_n(_buf.data() + j, take, bits + i);
        i += take;
      }
      return;
    }
  }
}

bool IntReader::Bounds(uint64_t begin, uint64_t count, int64_t& lo,
                       int64_t& hi) {
  uint64_t a = 0;
  uint64_t b = 0;
  switch (static_cast<Kind>(_kind)) {
    case Kind::For: {
      const auto& leaf = _values.Leaf();
      if (!leaf.Bounds(begin, count, a, b) || _values.Linear()) {
        return false;
      }
      const auto base =
        static_cast<__int128>(static_cast<int64_t>(_values.Base()));
      const auto gcd = static_cast<__int128>(_values.Scale());
      const auto clamp = [](__int128 v) {
        return static_cast<int64_t>(
          std::clamp<__int128>(v, std::numeric_limits<int64_t>::min(),
                               std::numeric_limits<int64_t>::max()));
      };
      lo = clamp(base + static_cast<__int128>(a) * gcd);
      hi = clamp(base + static_cast<__int128>(b) * gcd);
      return lo <= hi;
    }
    case Kind::Dict: {
      if (!_codes.Bounds(begin, count, a, b) || b >= _dict.size()) {
        return false;
      }
      lo = static_cast<int64_t>(_dict[a]);
      hi = static_cast<int64_t>(_dict[b]);
      return lo <= hi;
    }
    default:
      return false;
  }
}

size_t IntReader::PageFor(uint64_t row) const {
  if (static_cast<Kind>(_kind) == Kind::Rle) {
    const auto pages = _starts.size() - 1;
    return static_cast<size_t>(
      std::upper_bound(_starts.begin(),
                       _starts.begin() + static_cast<ptrdiff_t>(pages), row) -
      _starts.begin() - 1);
  }
  return static_cast<size_t>(row / _page);
}

const uint8_t* IntReader::Open(const uint8_t* in, uint64_t rows) {
  _kind = in[0];
  _rows = rows;
  _cached = SIZE_MAX;
  _run_page = SIZE_MAX;
  const auto* p = in + 1;
  const auto index = [&](uint64_t count, uint64_t last) {
    const uint8_t log = *p++;
    _page = PageOf(log, count);
    if (log != 0) {
      p = GetStarts(p, PageCount(count, _page) - 1, 0, _starts);
    } else {
      _starts.assign(1, 0);
    }
    _starts.push_back(last);
    return log == 0 ? uint64_t{0} : _page;
  };
  switch (static_cast<Kind>(_kind)) {
    case Kind::For:
    case Kind::Delta: {
      const auto* end = _values.Open(in, rows, 0);
      _page = _values.Leaf().PageSize();
      return end;
    }
    case Kind::Rle: {
      _items = GetVarint(p);
      const auto page = index(_items, rows);
      p = _values.Open(p, _items, page);
      return _codes.Open(p, page);
    }
    case Kind::Dict:
    case Kind::DictFreq: {
      const auto size = GetVarint(p);
      if (_dict.size() < size) {
        _dict.resize(size);
      }
      p = static_cast<Kind>(_kind) == Kind::Dict
            ? GetDict(p, {_dict.data(), size})
            : GetDictFreq(p, {_dict.data(), size});
      const auto* end = _codes.Open(p, 0);
      _page = _codes.PageSize();
      return end;
    }
    case Kind::Lookback: {
      _items = GetVarint(p);
      const auto page = index(rows, _items);
      p = _codes.Open(p, page);
      return _values.Open(p, _items, page);
    }
    case Kind::Frame: {
      _frame = *p++;
      _base = GetVarint(p);
      _gcd = GetVarint(p);
      p = _bases.Open(p, 0);
      const auto* end = _codes.Open(p, 0);
      _page = _codes.PageSize();
      return end;
    }
    case Kind::Local: {
      const auto size = GetVarint(p);
      if (_dict.size() < size) {
        _dict.resize(size);
      }
      p = GetDict(p, {_dict.data(), size});
      _frame = *p++;
      GetVarint(p);
      p = _lists.Open(p, 0);
      p = _bases.Open(p, 0);
      const auto* end = _codes.Open(p, 0);
      _page = _codes.PageSize();
      return end;
    }
    case Kind::Split: {
      _modulus = GetVarint(p);
      if (_days == nullptr) {
        _days = std::make_unique<IntReader>();
        _times = std::make_unique<IntReader>();
      }
      const auto days_size = GetVarint(p);
      _days->Open(p, rows);
      p += days_size;
      const auto times_size = GetVarint(p);
      _times->Open(p, rows);
      return p + times_size;
    }
  }
  throw std::runtime_error{"ints: unknown block kind"};
}

int64_t IntReader::Get(uint64_t row) {
  constexpr size_t kRunStep = 16;
  switch (static_cast<Kind>(_kind)) {
    case Kind::For:
    case Kind::Delta:
      return static_cast<int64_t>(_values.At(row));
    case Kind::Dict:
    case Kind::DictFreq:
      return static_cast<int64_t>(_dict[_codes.At(row)]);
    case Kind::Frame:
      return static_cast<int64_t>(
        _base + (_bases.At(row >> _frame) + _codes.At(row)) * _gcd);
    case Kind::Local:
      return static_cast<int64_t>(
        _dict[_lists.At(_bases.At(row >> _frame) + _codes.At(row))]);
    case Kind::Split:
      return static_cast<int64_t>(static_cast<uint64_t>(_days->Get(row)) *
                                    _modulus +
                                  static_cast<uint64_t>(_times->Get(row)));
    case Kind::Rle: {
      const auto k = PageFor(row);
      const auto len = static_cast<size_t>(
        std::min<uint64_t>(_page, _items - static_cast<uint64_t>(k) * _page));
      if (_cached != k) {
        _cached = k;
        _cached_size = 0;
        _next = _starts[k];
        if (_buf.size() < _page) {
          _buf.resize(_page);
        }
      }
      while (_cached_size == 0 || _buf[_cached_size - 1] <= row) {
        const auto want = std::min(len, _cached_size + kRunStep);
        const auto lengths = _codes.Prefix(k, want);
        for (auto t = _cached_size; t < want; ++t) {
          _next += lengths[t] + 1;
          _buf[t] = _next;
        }
        _cached_size = want;
      }
      const auto j = static_cast<uint64_t>(
        std::upper_bound(_buf.begin(),
                         _buf.begin() + static_cast<ptrdiff_t>(_cached_size),
                         row) -
        _buf.begin());
      return static_cast<int64_t>(_values.At(k * _page + j));
    }
    case Kind::Lookback: {
      const auto k = PageFor(row);
      const auto j = static_cast<size_t>(row - k * _page);
      if (_cached != k) {
        _cached = k;
        _cached_size = 0;
        _next = _starts[k];
        if (_buf.size() < _page) {
          _buf.resize(_page);
        }
      }
      if (j >= _cached_size) {
        const auto distances = _codes.Prefix(k, j + 1);
        const auto from = _cached_size;
        const auto needed = static_cast<size_t>(std::count(
          distances.begin() + static_cast<ptrdiff_t>(from),
          distances.begin() + static_cast<ptrdiff_t>(j + 1), uint64_t{0}));
        if (_pending.size() < needed + 1) {
          _pending.resize(needed + 1);
        }
        const auto step = _values.PageSize();
        for (size_t got = 0; got < needed;) {
          const auto literal = _next + got;
          const auto page = static_cast<size_t>(literal / step);
          const auto at = static_cast<size_t>(literal - page * step);
          const auto len =
            static_cast<size_t>(std::min<uint64_t>(step, _items - page * step));
          const auto take = std::min(needed - got, len - at);
          const auto values = _values.Values(page, at + take);
          std::copy_n(values.data() + at, take, _pending.data() + got);
          got += take;
        }
        _next += needed;
        const auto* lit = _pending.data();
        auto* o = _buf.data();
        uint64_t prev = from == 0 ? 0 : o[from - 1];
        for (auto t = from; t <= j; ++t) {
          const auto d = distances[t];
          const auto* src = d == 0 ? lit : o + t - d;
          src = reinterpret_cast<const uint64_t*>(
            Pick(d == 1, reinterpret_cast<uintptr_t>(lit),
                 reinterpret_cast<uintptr_t>(src)));
          prev = Pick(d == 1, prev, *src);
          lit += d == 0;
          o[t] = prev;
        }
        _cached_size = j + 1;
      }
      return static_cast<int64_t>(_buf[j]);
    }
  }
  throw std::runtime_error{"ints: unknown block kind"};
}

std::pair<uint64_t, uint64_t> IntReader::Pair(uint64_t row) {
  switch (static_cast<Kind>(_kind)) {
    case Kind::For:
    case Kind::Delta:
      return _values.Pair(row);
    case Kind::Frame: {
      const auto [a, b] = _codes.Pair(row);
      const auto f = row >> _frame;
      const auto base = _bases.At(f);
      const auto next = ((row + 1) >> _frame) == f ? base : _bases.At(f + 1);
      return {_base + (base + a) * _gcd, _base + (next + b) * _gcd};
    }
    default:
      return {static_cast<uint64_t>(Get(row)),
              static_cast<uint64_t>(Get(row + 1))};
  }
}

bool IntReader::Direct() noexcept {
  switch (static_cast<Kind>(_kind)) {
    case Kind::For:
      return _values.Leaf().Packed();
    case Kind::Delta:
      return _values.Linear();
    case Kind::Dict:
    case Kind::DictFreq:
    case Kind::Frame:
    case Kind::Local:
      return _codes.Packed();
    case Kind::Split:
      return _days->Direct() && _times->Direct();
    default:
      return false;
  }
}

void IntReader::Gather(std::span<const uint32_t> rows, std::span<int64_t> out) {
  if (static_cast<Kind>(_kind) == Kind::Rle) {
    const bool packed = _codes.Packed() && _values.Leaf().Packed();
    const auto density =
      rows.empty() ? 0.0
                   : static_cast<double>(rows.size()) /
                       static_cast<double>(rows.back() - rows.front() + 1);
    for (size_t i = 0; i < rows.size();) {
      if (_run_page == SIZE_MAX || rows[i] < _starts[_run_page] ||
          rows[i] >= _starts[_run_page + 1]) {
        const auto k = PageFor(rows[i]);
        const auto first = static_cast<uint64_t>(k) * _page;
        const auto len =
          static_cast<size_t>(std::min<uint64_t>(_page, _items - first));
        const auto last = static_cast<size_t>(
          std::lower_bound(rows.begin() + static_cast<ptrdiff_t>(i), rows.end(),
                           _starts[k + 1]) -
          rows.begin());
        const auto hits =
          density * static_cast<double>(_starts[k + 1] - _starts[k]);
        if (!packed && hits * kRunsPerRow < static_cast<double>(len)) {
          const auto lengths = _codes.Prefix(k, len);
          size_t j = 0;
          auto end = _starts[k] + lengths[0] + 1;
          for (; i < last; ++i) {
            while (end <= rows[i]) {
              end += lengths[++j] + 1;
            }
            out[i] = static_cast<int64_t>(_values.At(first + j));
          }
          continue;
        }
        LoadRuns(k);
      }
      const std::span<const uint32_t> ends = _run_ends;
      const auto* values = _run_values.data();
      const auto stop = _starts[_run_page + 1];
      size_t run = 0;
      for (; i < rows.size() && rows[i] < stop; ++i) {
        const auto row = rows[i];
        size_t step = 0;
        while (ends[run] <= row && step++ < kRunProbe) {
          ++run;
        }
        if (ends[run] <= row) {
          run = static_cast<size_t>(
            std::upper_bound(ends.begin() + static_cast<ptrdiff_t>(run),
                             ends.end(), row) -
            ends.begin());
        }
        out[i] = static_cast<int64_t>(values[run]);
      }
    }
    return;
  }
  if (static_cast<Kind>(_kind) == Kind::For ||
      static_cast<Kind>(_kind) == Kind::Delta) {
    if (_values.GatherSorted(rows, out)) {
      return;
    }
    if (!_values.Leaf().Batched()) {
      const auto page = _values.PageSize();
      for (size_t i = 0; i < rows.size();) {
        const auto k = static_cast<size_t>(rows[i] / page);
        const auto first = static_cast<uint64_t>(k) * page;
        auto last = i + 1;
        while (last < rows.size() && rows[last] < first + page) {
          ++last;
        }
        const auto values =
          _values.Values(k, static_cast<size_t>(rows[last - 1] - first + 1));
        for (; i < last; ++i) {
          out[i] = static_cast<int64_t>(values[rows[i] - first]);
        }
      }
      return;
    }
  }
  if (static_cast<Kind>(_kind) == Kind::Frame && _codes.Packed()) {
    auto* bits = reinterpret_cast<uint64_t*>(out.data());
    _codes.GatherSorted(rows, {bits, rows.size()});
    if (rows.size() * kDenseFrames < _bases.Count()) {
      for (size_t j = 0; j < rows.size(); ++j) {
        bits[j] = _base + (_bases.At(rows[j] >> _frame) + bits[j]) * _gcd;
      }
      return;
    }
    const auto* bases = _bases.Page(0).data();
    if (_gcd == 1) {
      for (size_t j = 0; j < rows.size(); ++j) {
        bits[j] += _base + bases[rows[j] >> _frame];
      }
      return;
    }
    for (size_t j = 0; j < rows.size(); ++j) {
      bits[j] = _base + (bases[rows[j] >> _frame] + bits[j]) * _gcd;
    }
    return;
  }
  if (static_cast<Kind>(_kind) == Kind::Split) {
    _days->Gather(rows, out);
    _split.resize(rows.size());
    _times->Gather(rows, _split);
    for (size_t j = 0; j < rows.size(); ++j) {
      out[j] = static_cast<int64_t>(static_cast<uint64_t>(out[j]) * _modulus +
                                    static_cast<uint64_t>(_split[j]));
    }
    return;
  }
  if (static_cast<Kind>(_kind) == Kind::Local && _codes.Packed()) {
    auto* bits = reinterpret_cast<uint64_t*>(out.data());
    _codes.GatherSorted(rows, {bits, rows.size()});
    if (rows.size() * kDenseFrames < _bases.Count()) {
      for (size_t j = 0; j < rows.size(); ++j) {
        bits[j] = _dict[_lists.At(_bases.At(rows[j] >> _frame) + bits[j])];
      }
      return;
    }
    const auto* starts = _bases.Page(0).data();
    const auto* lists = _lists.Page(0).data();
    for (size_t j = 0; j < rows.size(); ++j) {
      bits[j] = _dict[lists[starts[rows[j] >> _frame] + bits[j]]];
    }
    return;
  }
  if ((static_cast<Kind>(_kind) == Kind::Dict ||
       static_cast<Kind>(_kind) == Kind::DictFreq) &&
      _codes.Packed()) {
    auto* bits = reinterpret_cast<uint64_t*>(out.data());
    _codes.GatherSorted(rows, {bits, rows.size()});
    for (size_t j = 0; j < rows.size(); ++j) {
      out[j] = static_cast<int64_t>(_dict[bits[j]]);
    }
    return;
  }
  auto& leaf = static_cast<Kind>(_kind) == Kind::For ||
                   static_cast<Kind>(_kind) == Kind::Delta
                 ? _values.Leaf()
                 : _codes;
  if (!leaf.Batched()) {
    for (size_t i = 0; i < rows.size(); ++i) {
      out[i] = Get(rows[i]);
    }
    return;
  }
  constexpr auto kBatch = PagedBytes::kBatch;
  const bool runs = static_cast<Kind>(_kind) == Kind::Rle;
  for (size_t i = 0; i < rows.size();) {
    std::array<size_t, kBatch> pages;
    std::array<size_t, kBatch> counts;
    size_t count = 0;
    auto j = i;
    for (; j < rows.size(); ++j) {
      const auto k = PageFor(rows[j]);
      const auto need =
        runs
          ? static_cast<size_t>(_page)
          : static_cast<size_t>(rows[j] - static_cast<uint64_t>(k) * _page) + 1;
      if (count != 0 && pages[count - 1] == k) {
        counts[count - 1] = need;
        continue;
      }
      if (count == kBatch) {
        break;
      }
      pages[count] = k;
      counts[count++] = need;
    }
    if (count == kBatch) {
      leaf.Prefetch(pages, counts);
    }
    for (; i < j; ++i) {
      out[i] = Get(rows[i]);
    }
  }
}

namespace {

Candidates Estimate(std::span<const int64_t> values, const AutoParams& params,
                    AutoScratch& scratch) {
  Candidates c;
  const auto n = values.size();
  if (n > kEstimateChunks * kEstimateChunk * 2) {
    auto& sample = scratch.sampled;
    sample.clear();
    const auto step = n / kEstimateChunks;
    for (size_t k = 0; k < kEstimateChunks; ++k) {
      const auto from = values.begin() + static_cast<ptrdiff_t>(k * step);
      sample.insert(sample.end(), from,
                    from + static_cast<ptrdiff_t>(kEstimateChunk));
    }
    auto& p = ProfileOf(scratch);
    const auto minis = (n + kMini - 1) / kMini;
    auto& lows = p.block_lows;
    auto& highs = p.block_highs;
    auto& delta_lows = p.block_delta_lows;
    auto& delta_highs = p.block_delta_highs;
    lows.resize(minis);
    highs.resize(minis);
    delta_lows.resize(minis);
    delta_highs.resize(minis);
    auto mn = std::numeric_limits<int64_t>::max();
    auto mx = std::numeric_limits<int64_t>::min();
    const auto* v = values.data();
    for (size_t k = 0; k < minis; ++k) {
      const auto begin = k * kMini;
      const auto end = std::min(n, begin + kMini);
      auto lo = std::numeric_limits<int64_t>::max();
      auto hi = std::numeric_limits<int64_t>::min();
      for (auto i = begin; i < end; ++i) {
        lo = std::min(lo, v[i]);
        hi = std::max(hi, v[i]);
      }
      auto dlo = std::numeric_limits<int64_t>::max();
      auto dhi = std::numeric_limits<int64_t>::min();
      for (auto i = std::max<size_t>(begin, 1); i < end; ++i) {
        const auto d = static_cast<int64_t>(static_cast<uint64_t>(v[i]) -
                                            static_cast<uint64_t>(v[i - 1]));
        dlo = std::min(dlo, d);
        dhi = std::max(dhi, d);
      }
      lows[k] = static_cast<uint64_t>(lo);
      highs[k] = static_cast<uint64_t>(hi);
      delta_lows[k] = dlo;
      delta_highs[k] = dhi;
      mn = std::min(mn, lo);
      mx = std::max(mx, hi);
    }
    Facts facts{.base = static_cast<uint64_t>(mn),
                .span = static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn)};
    facts.g = ScaleOf(sample, facts.base);
    if (facts.g > 1 && !Divides(values, facts.base, facts.g)) {
      facts.g = 1;
    }
    const auto dg =
      static_cast<int64_t>(facts.span < kDeltaGcdSpan ? facts.g : 1);
    double bits = 0;
    double delta_bits = 0;
    facts.linear = true;
    for (size_t k = 0; k < minis; ++k) {
      const auto items = static_cast<double>(std::min(kMini, n - k * kMini));
      lows[k] = (lows[k] - facts.base) / facts.g;
      highs[k] = (highs[k] - facts.base) / facts.g;
      bits += items * std::bit_width(highs[k] - lows[k]);
      auto dlo = delta_lows[k];
      auto dhi = delta_highs[k];
      if (dlo > dhi) {
        dlo = dhi = delta_lows[0] <= delta_highs[0] ? delta_lows[0] : 0;
      }
      facts.linear &= dlo == dhi && dlo == delta_lows[0];
      dlo /= dg;
      dhi /= dg;
      const auto zlo = ZigZag(dlo);
      const auto zhi = ZigZag(dhi);
      const auto top = std::max(zlo, zhi);
      const auto bottom = dlo <= 0 && dhi >= 0 ? 0 : std::min(zlo, zhi);
      delta_lows[k] = static_cast<int64_t>(bottom);
      delta_highs[k] = static_cast<int64_t>(top);
      delta_bits += items * std::bit_width(top - bottom);
    }
    facts.bp = static_cast<double>(BitpackSize(lows, highs, n));
    facts.width = bits / static_cast<double>(n);
    facts.delta_bp = static_cast<double>(BitpackSize(
      {reinterpret_cast<const uint64_t*>(delta_lows.data()), minis},
      {reinterpret_cast<const uint64_t*>(delta_highs.data()), minis}, n));
    facts.delta_width = delta_bits / static_cast<double>(n);
    c = EstimateAll(
      sample,
      {.chunk = kEstimateChunk, .stride = step, .rows = n, .facts = &facts},
      params, scratch);
    const auto scale =
      static_cast<double>(n) / static_cast<double>(sample.size());
    for (auto& x : c) {
      x.est.bytes *= scale;
      x.est.ns *= scale;
      x.cost = params.Cost(x.est, static_cast<double>(n));
    }
  } else {
    c = EstimateAll(values, {.chunk = 0, .stride = 0, .rows = n}, params,
                    scratch);
  }
  absl::c_stable_sort(
    c, [](const Candidate& a, const Candidate& b) { return a.cost < b.cost; });
  return c;
}

}  // namespace

void EncodeIntsAuto(std::span<const int64_t> values, const AutoParams& params,
                    AutoScratch& scratch, std::string& out,
                    AutoChoice* choice) {
  Candidates c;
  const auto plan = absl::c_find_if(scratch.plans, [&](const AutoPlan& p) {
    return p.data == values.data() && p.size == values.size() &&
           p.params == &params;
  });
  if (plan != scratch.plans.end()) {
    for (const auto& pick : plan->picks) {
      c.push_back({.kind = static_cast<Kind>(pick.kind),
                   .first = static_cast<Leaf>(pick.first),
                   .second = static_cast<Leaf>(pick.second),
                   .values = static_cast<Values>(pick.values),
                   .page = pick.page,
                   .frame = pick.frame,
                   .est = pick.est,
                   .cost = pick.cost});
    }
  } else {
    c = Estimate(values, params, scratch);
  }
  std::array<size_t, 2> trials{0, 0};
  size_t count = c.empty() ? 0 : 1;
  for (size_t i = 1; i < c.size() && count < trials.size() &&
                     c[i].cost <= c[0].cost * (1 + kTrialGap);
       ++i) {
    if (c[i].kind != c[0].kind || c[i].first != c[0].first ||
        c[i].second != c[0].second || c[i].values != c[0].values ||
        c[i].frame != c[0].frame) {
      trials[count++] = i;
    }
  }
  auto& blocks = ProfileOf(scratch).blocks;
  auto best_cost = std::numeric_limits<double>::infinity();
  size_t which = 0;
  size_t slot = 0;
  for (size_t t = 0; t < count; ++t) {
    const auto& x = c[trials[t]];
    const Plan plan{.first = {&x.first, 1},
                    .second = {&x.second, 1},
                    .values = x.values,
                    .sampled = true,
                    .page = x.page,
                    .frame = x.frame,
                    .params = &params,
                    .scratch = &scratch};
    auto& block = blocks[t];
    EncodeBlock(x.kind, values, plan, block);
    const auto cost = params.Cost(
      {static_cast<double>(block.bytes.size()), x.est.ns, x.est.access},
      static_cast<double>(values.size()));
    if (cost < best_cost) {
      best_cost = cost;
      slot = t;
      which = trials[t];
    }
  }
  const auto& best = blocks[slot];
  if (count == 0) {
    blocks[0].bytes.clear();
    blocks[0].parts.clear();
  }
  out += best.bytes;
  if (choice != nullptr) {
    const auto page = c.empty() ? 0 : c[which].page;
    choice->name = best.Name();
    if (page != 0 && values.size() > page) {
      choice->name += "/p" + std::to_string(page);
    }
    choice->estimate = c.empty() ? AutoEstimate{} : c[which].est;
    choice->actual = static_cast<double>(best.bytes.size());
    choice->runner_up = which != 0;
  }
}

std::string DescribeInts(const uint8_t* in) {
  return std::string{KindName(static_cast<Kind>(in[0]))};
}

double DistinctInts(std::span<const int64_t> values, AutoScratch& scratch) {
  return DistinctEstimate(values, scratch);
}

AutoEstimate EstimateIntsAuto(std::span<const int64_t> values,
                              const AutoParams& params, AutoScratch& scratch) {
  const auto c = Estimate(values, params, scratch);
  auto& plan = scratch.plans.emplace_back();
  plan.data = values.data();
  plan.size = values.size();
  plan.params = &params;
  for (const auto& x : c) {
    plan.picks.push_back({.kind = static_cast<uint8_t>(x.kind),
                          .first = static_cast<uint8_t>(x.first),
                          .second = static_cast<uint8_t>(x.second),
                          .values = static_cast<uint8_t>(x.values),
                          .frame = x.frame,
                          .page = x.page,
                          .est = x.est,
                          .cost = x.cost});
  }
  return c.empty() ? AutoEstimate{} : c[0].est;
}

const uint8_t* DecodeInts(IntScratch& scratch, const uint8_t* in,
                          std::span<int64_t> out) {
  return DecodeBlock(scratch, in, Bits(out));
}

uint64_t CountInts(IntScratch& scratch, const uint8_t* in, size_t rows,
                   int64_t value) {
  return CountBlock(scratch, in, rows, value);
}

}  // namespace irs::codecs::preset
