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
constexpr uint64_t kDirectSpan = 4;

class Previous {
 public:
  static constexpr uint32_t kMissing = UINT32_MAX;

  void Reset(std::span<const uint32_t> ids, size_t distinct) {
    _ids = ids;
    _last.assign(distinct, kMissing);
  }

  uint32_t Swap(size_t run, uint32_t end) noexcept {
    return std::exchange(_last[_ids[run]], end);
  }

 private:
  std::span<const uint32_t> _ids;
  std::vector<uint32_t> _last;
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
  std::vector<SortItem> items;
  std::vector<SortItem> spare;
};

struct PackTable {
  std::array<std::array<uint32_t, 8>, 16> lanes{};

  constexpr PackTable() {
    for (unsigned mask = 0; mask < 16; ++mask) {
      unsigned k = 0;
      for (unsigned j = 0; j < 4; ++j) {
        if ((mask >> j & 1) != 0) {
          lanes[mask][2 * k] = 2 * j;
          lanes[mask][2 * k + 1] = 2 * j + 1;
          ++k;
        }
      }
    }
  }
};

constexpr PackTable kPack;

void FindRuns(std::span<const int64_t> w, AutoScratch& s) {
  const auto m = w.size();
  if (m == 0) {
    s.runs.clear();
    s.rows.clear();
    s.lengths.clear();
    return;
  }
  s.runs.resize(m + 4);
  s.rows.resize(m + 4);
  auto* heads = s.runs.data();
  auto* rows = s.rows.data();
  const auto* v = w.data();
  heads[0] = v[0];
  rows[0] = 0;
  size_t count = 1;
  size_t i = 1;
  auto at = _mm256_setr_epi64x(1, 2, 3, 4);
  const auto step = _mm256_set1_epi64x(4);
  for (; i + 4 <= m; i += 4) {
    const auto a = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(v + i));
    const auto b =
      _mm256_loadu_si256(reinterpret_cast<const __m256i*>(v + i - 1));
    const auto edges = ~static_cast<unsigned>(_mm256_movemask_pd(
                         _mm256_castsi256_pd(_mm256_cmpeq_epi64(a, b)))) &
                       0xFU;
    const auto perm = _mm256_loadu_si256(
      reinterpret_cast<const __m256i*>(kPack.lanes[edges].data()));
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(heads + count),
                        _mm256_permutevar8x32_epi32(a, perm));
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(rows + count),
                        _mm256_permutevar8x32_epi32(at, perm));
    count += static_cast<size_t>(std::popcount(edges));
    at = _mm256_add_epi64(at, step);
  }
  for (; i < m; ++i) {
    if (v[i] != v[i - 1]) {
      heads[count] = v[i];
      rows[count] = i;
      ++count;
    }
  }
  s.runs.resize(count);
  s.rows.resize(count);
  s.lengths.resize(count);
  auto* lengths = s.lengths.data();
  for (size_t r = 0; r + 1 < count; ++r) {
    lengths[r] = rows[r + 1] - rows[r];
  }
  lengths[count - 1] = m - rows[count - 1];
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

double VarintBytes(uint64_t v) noexcept {
  return v < 0x80 ? 1 : (std::bit_width(v) + 6) / 7;
}

struct Basics {
  uint64_t base = 0;
  uint64_t g = 1;
  uint64_t dg = 1;
  uint64_t span = 0;
  double scale = 1;
  bool bins = false;
  unsigned shift = 0;
  uint64_t inverse = 1;
  uint64_t limit = std::numeric_limits<uint64_t>::max();

  void Divide(uint64_t divisor, bool deltas) noexcept {
    g = divisor;
    dg = deltas ? divisor : 1;
    shift = static_cast<unsigned>(std::countr_zero(divisor));
    const auto odd = divisor >> shift;
    inverse = odd;
    for (int i = 0; i < 5; ++i) {
      inverse *= 2 - odd * inverse;
    }
    limit = std::numeric_limits<uint64_t>::max() / odd;
  }

  bool Divides(uint64_t x) const noexcept {
    return (x & ((uint64_t{1} << shift) - 1)) == 0 &&
           (x >> shift) * inverse <= limit;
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

struct Plan {
  std::span<const Leaf> first;
  std::span<const Leaf> second;
  Values values = Values::For;
  bool sampled = false;
  uint32_t page = 0;
  uint8_t frame = 0;
  const AutoParams* params = nullptr;
  AutoScratch* scratch = nullptr;
  const Basics* basics = nullptr;
  std::span<const int64_t> runs;
  std::span<const uint64_t> lengths;
  std::span<const uint64_t> starts;
  std::span<const int64_t> dict;
  std::span<const uint32_t> ids;
  std::span<const uint32_t> counts;
  uint8_t first_width = kAnyWidth;
  uint8_t second_width = kAnyWidth;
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
                bool sampled, uint32_t page, std::string& out,
                uint8_t width = kAnyWidth) {
  const auto encode = sampled ? EncodeLeafSampled : EncodeLeaf;
  if (leaves.size() == 1) {
    encode(leaves[0], latents, out, page, width);
    return leaves[0];
  }
  std::string best;
  auto chosen = leaves[0];
  for (const auto leaf : leaves) {
    std::string candidate;
    encode(leaf, latents, candidate, page, width);
    if (best.empty() || candidate.size() < best.size()) {
      best = std::move(candidate);
      chosen = leaf;
    }
  }
  out += best;
  return chosen;
}

struct Stage {
  std::span<const Leaf> leaves;
  bool sampled = false;
  uint32_t page = 0;
  uint8_t width = kAnyWidth;
  ScratchVector<uint64_t>* latents = nullptr;
};

std::string PutFor(std::span<const int64_t> values, const Basics& b,
                   const Stage& st, std::string& out) {
  auto& latents = *st.latents;
  latents.resize(values.size());
  if (b.g == 1) {
    for (size_t i = 0; i < values.size(); ++i) {
      latents[i] = static_cast<uint64_t>(values[i]) - b.base;
    }
  } else {
    for (size_t i = 0; i < values.size(); ++i) {
      latents[i] = b.Scaled(values[i]);
    }
  }
  out.push_back(static_cast<char>(Kind::For));
  PutVarint(out, b.base);
  PutVarint(out, b.g);
  return std::string{LeafName(
    PutLatents(latents, st.leaves, st.sampled, st.page, out, st.width))};
}

std::string PutDelta(std::span<const int64_t> values, const Basics& b,
                     const Stage& st, std::string& out) {
  const auto n = values.size();
  const auto gcd = b.dg;
  const auto page = st.page;
  auto& latents = *st.latents;
  latents.resize(n);
  for (size_t i = 1; i < n; ++i) {
    latents[i] = b.Delta(values[i], values[i - 1]);
  }
  if (n > 1) {
    latents[0] = latents[1];
  } else if (n == 1) {
    latents[0] = 0;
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
  return std::string{
    LeafName(PutLatents(latents, st.leaves, st.sampled, page, out, st.width))};
}

void FrameLatents(std::span<const int64_t> values, uint8_t log, const Basics& b,
                  std::vector<uint64_t>& bases,
                  ScratchVector<uint64_t>& latents) {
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
    bases[f] = b.Exact(from - b.base);
    for (auto i = begin; i < end; ++i) {
      latents[i] = b.Exact(static_cast<uint64_t>(values[i]) - from);
    }
  }
}

std::string PutFrame(std::span<const int64_t> values, uint8_t log,
                     const Basics& b, const Stage& st, std::string& out) {
  std::vector<uint64_t> bases;
  auto& latents = *st.latents;
  FrameLatents(values, log, b, bases, latents);
  out.push_back(static_cast<char>(Kind::Frame));
  out.push_back(static_cast<char>(log));
  PutVarint(out, b.base);
  PutVarint(out, b.g);
  EncodeLeaf(Leaf::Bitpack, bases, out, 0);
  return std::to_string(size_t{1} << log) + "." +
         std::string{LeafName(
           PutLatents(latents, st.leaves, st.sampled, st.page, out, st.width))};
}

std::string PutValues(std::span<const int64_t> values, const Basics& b,
                      Values mode, const Stage& st, std::string& out) {
  if (mode == Values::Delta) {
    return "delta." + PutDelta(values, b, st, out);
  }
  return PutFor(values, b, st, out);
}

Stage FirstStage(const Plan& plan, uint32_t page) {
  return {plan.first, plan.sampled, page, plan.first_width,
          &plan.scratch->latents};
}

Stage SecondStage(const Plan& plan, uint32_t page) {
  return {plan.second, plan.sampled, page, plan.second_width,
          &plan.scratch->latents};
}

void PutRle(const Plan& plan, Block& b) {
  const auto runs = plan.runs;
  auto& lengths = plan.scratch->aux;
  lengths.resize(runs.size());
  for (size_t r = 0; r < runs.size(); ++r) {
    lengths[r] = plan.lengths[r] - 1;
  }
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
  b.parts.push_back(PutValues(runs, *plan.basics, plan.values,
                              FirstStage(plan, page), b.bytes));
  b.parts.emplace_back(LeafName(PutLatents(lengths, plan.second, plan.sampled,
                                           page, b.bytes, plan.second_width)));
}

void ExpandCodes(const Plan& plan, size_t n, std::span<const uint32_t> rank,
                 ScratchVector<uint64_t>& codes) {
  codes.resize(n);
  for (size_t r = 0; r < plan.ids.size(); ++r) {
    const auto id = rank.empty() ? plan.ids[r] : rank[plan.ids[r]];
    std::fill_n(codes.data() + plan.starts[r], plan.lengths[r], uint64_t{id});
  }
}

void DictDeltas(std::span<const int64_t> dict, ScratchVector<uint64_t>& out) {
  out.resize(dict.empty() ? 0 : dict.size() - 1);
  for (size_t i = 1; i < dict.size(); ++i) {
    out[i - 1] =
      static_cast<uint64_t>(dict[i]) - static_cast<uint64_t>(dict[i - 1]);
  }
}

void PutDict(std::span<const int64_t> values, const Plan& plan, Block& b) {
  const auto dict = plan.dict;
  auto& codes = plan.scratch->codes;
  ExpandCodes(plan, values.size(), {}, codes);
  auto& deltas = plan.scratch->latents;
  DictDeltas(dict, deltas);
  PutVarint(b.bytes, dict.size());
  PutVarint(b.bytes, dict.empty() ? 0 : static_cast<uint64_t>(dict[0]));
  b.parts.emplace_back(LeafName(PutLatents(deltas, plan.first, plan.sampled, 0,
                                           b.bytes, plan.first_width)));
  b.parts.emplace_back(LeafName(PutLatents(
    codes, plan.second, plan.sampled, plan.page, b.bytes, plan.second_width)));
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
  const auto dict = plan.dict;
  auto& codes = plan.scratch->codes;
  ExpandCodes(plan, values.size(), {}, codes);
  auto& deltas = plan.scratch->latents;
  DictDeltas(dict, deltas);
  PutVarint(b.bytes, dict.size());
  PutVarint(b.bytes, dict.empty() ? 0 : static_cast<uint64_t>(dict[0]));
  b.parts.emplace_back(LeafName(PutLatents(deltas, plan.first, plan.sampled, 0,
                                           b.bytes, plan.first_width)));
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
    std::string{LeafName(PutLatents(local, plan.second, plan.sampled, plan.page,
                                    b.bytes, plan.second_width))});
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

void PutDictFreq(std::span<const int64_t> values, const Plan& plan, Block& b) {
  std::vector<uint32_t> order;
  std::vector<SortItem> items;
  std::vector<SortItem> spare;
  OrderByCount(plan.counts, order, items, spare);
  std::vector<uint32_t> rank(plan.dict.size());
  std::vector<int64_t> dict(plan.dict.size());
  for (uint32_t r = 0; r < order.size(); ++r) {
    rank[order[r]] = r;
    dict[r] = plan.dict[order[r]];
  }
  auto& codes = plan.scratch->codes;
  ExpandCodes(plan, values.size(), rank, codes);
  const auto base = dict.empty() ? 0 : *absl::c_min_element(dict);
  auto& latents = plan.scratch->latents;
  latents.resize(dict.size());
  for (size_t i = 0; i < dict.size(); ++i) {
    latents[i] = static_cast<uint64_t>(dict[i]) - static_cast<uint64_t>(base);
  }
  PutVarint(b.bytes, dict.size());
  PutVarint(b.bytes, static_cast<uint64_t>(base));
  b.parts.emplace_back(LeafName(PutLatents(latents, plan.first, plan.sampled, 0,
                                           b.bytes, plan.first_width)));
  b.parts.emplace_back(LeafName(PutLatents(
    codes, plan.second, plan.sampled, plan.page, b.bytes, plan.second_width)));
}

void PutLookback(std::span<const int64_t> values, const Plan& plan, Block& b) {
  const auto n = values.size();
  const auto page = plan.page;
  const auto log = PageLog(page, n);
  Previous previous;
  previous.Reset(plan.ids, plan.dict.size());
  auto& distances = plan.scratch->codes;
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
  for (size_t r = 0; r < plan.runs.size(); ++r) {
    const auto at = plan.starts[r];
    const auto end = at + plan.lengths[r] - 1;
    const auto prev = previous.Swap(r, static_cast<uint32_t>(end));
    const auto start = log == 0 ? 0 : at >> shift << shift;
    if (prev != UINT32_MAX && prev >= start && at - prev <= kWindow) {
      distances[at] = at - prev;
    } else {
      literal(at);
    }
    std::fill(distances.data() + at + 1, distances.data() + end + 1, 1);
    if (log != 0) {
      for (auto i = ((at >> shift) + 1) << shift; i <= end; i += page) {
        literal(i);
      }
    }
  }
  PutVarint(b.bytes, literals.size());
  b.bytes.push_back(log);
  if (log != 0) {
    PutSteps(counts, b.bytes);
  }
  b.parts.emplace_back(LeafName(PutLatents(distances, plan.first, plan.sampled,
                                           page, b.bytes, plan.first_width)));
  b.parts.push_back(PutValues(literals, *plan.basics, plan.values,
                              SecondStage(plan, page), b.bytes));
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
        PutFor(values, *plan.basics, FirstStage(plan, plan.page), b.bytes));
      break;
    case Kind::Delta:
      b.parts.push_back(
        PutDelta(values, *plan.basics, FirstStage(plan, plan.page), b.bytes));
      break;
    case Kind::Rle:
      b.bytes.push_back(static_cast<char>(kind));
      PutRle(plan, b);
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
      b.parts.push_back(
        PutFrame(values, plan.frame == 0 ? kFrameLog : plan.frame, *plan.basics,
                 FirstStage(plan, plan.page), b.bytes));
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
constexpr size_t kLanes = 4;
constexpr double kDictExact = 65536;
constexpr double kHashedDict = 4096;
constexpr size_t kRunShare = 19;
constexpr size_t kRunShareOf = 20;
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
constexpr double kLookbackHeads = 0.95;
constexpr double kPivcoIds = 0.16;
constexpr double kPivcoSectionNs = 300;
constexpr double kPivcoTableBytes = 128;
constexpr double kHufTableBytes = 6;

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
  uint8_t width = kAnyWidth;
};

bool Pivco(const Stream& s, Leaf leaf, uint32_t page) noexcept {
  return leaf == Leaf::BinsHuf &&
         (page == 0 || s.count <= page ? s.count : page) >= kPivcoMin;
}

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
  if (Pivco(s, leaf, page)) {
    return s.count * (kPivcoIds + kOffsets + (pages == 0 ? 0 : kPageLatentNs)) +
           std::max(pages, 1.0) * kPivcoSectionNs;
  }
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
  if (s.bins.bins > 1 && Pivco(s, leaf, page)) {
    return page * (kPivcoIds + kOffsets) + kPivcoSectionNs + kOpenNs / kTouched;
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
  if (Pivco(s, leaf, page)) {
    return kPivcoTableBytes - kHufTableBytes -
           static_cast<double>(s.bins.bins) / 2 +
           Pages(s.count, page) *
             (kStepBytes + static_cast<double>(s.bins.bins - 1) / 2);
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
      best = {leaf, bytes, ns, access,
              leaf == Leaf::Patched ? static_cast<uint8_t>(s.patched_width)
                                    : kAnyWidth};
    }
  }
  return best;
}

constexpr size_t kMaxMinis = 32;
constexpr double kInf = std::numeric_limits<double>::infinity();
constexpr uint64_t kNoValue = std::numeric_limits<uint64_t>::max();
constexpr unsigned kSlots = 4 * 65;

using Histogram = std::array<uint64_t, 65>;

template<bool kFine>
IRS_FORCE_INLINE unsigned SlotOf(uint64_t x) noexcept {
  const auto w = static_cast<unsigned>(std::bit_width(x));
  if constexpr (kFine) {
    const auto top = x << (std::countl_zero(x) & 63);
    return 4 * w + static_cast<unsigned>(top >> 61 & 3);
  } else {
    return 4 * w;
  }
}

uint64_t SlotLower(unsigned s) noexcept {
  const auto w = s / 4;
  const uint64_t sub = s % 4;
  if (w < 3) {
    return w == 0 ? 0 : w == 1 ? 1 : 2 + (sub >> 1);
  }
  return (4 + sub) << (w - 3);
}

uint64_t SlotUpper(unsigned s) noexcept {
  const auto w = s / 4;
  return w < 3 ? SlotLower(s) : SlotLower(s) + ((uint64_t{1} << (w - 3)) - 1);
}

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

class Dist {
 public:
  void Reset() noexcept { _slots.fill(0); }

  template<bool kFine>
  IRS_FORCE_INLINE void Put(uint64_t x, uint64_t k = 1) noexcept {
    _slots[SlotOf<kFine>(x)] += static_cast<uint32_t>(k);
  }

  IRS_FORCE_INLINE void Put(uint64_t x, uint64_t k, bool fine) noexcept {
    if (fine) {
      Put<true>(x, k);
    } else {
      Put<false>(x, k);
    }
  }

  void Merge(const Dist& other) noexcept {
    for (unsigned s = 0; s < kSlots; ++s) {
      _slots[s] += other._slots[s];
    }
  }

  void Uniform(uint64_t top, uint64_t k, bool fine) noexcept {
    if (k == 0) {
      return;
    }
    const auto share = static_cast<double>(k) / (static_cast<double>(top) + 1);
    const auto top_width = static_cast<unsigned>(std::bit_width(top));
    const auto step = fine ? 1U : 4U;
    auto left = k;
    for (auto s = fine ? SlotOf<true>(top) : SlotOf<false>(top);
         s >= 4 && left != 0; s -= step) {
      const auto w = s / 4;
      const auto lower = fine ? SlotLower(s) : uint64_t{1} << (w - 1);
      if (fine && SlotOf<true>(lower) != s) {
        continue;
      }
      const auto upper =
        std::min(top, fine ? SlotUpper(s) : (uint64_t{1} << (w - 1)) * 2 - 1);
      auto part = std::min<uint64_t>(
        left, static_cast<uint64_t>(std::llround(
                share * (static_cast<double>(upper - lower) + 1))));
      if (top_width - w >= 6) {
        part = left;
      }
      _slots[s] += static_cast<uint32_t>(part);
      left -= part;
    }
    _slots[0] += static_cast<uint32_t>(left);
  }

  Histogram Widths() const noexcept {
    Histogram h{};
    for (unsigned s = 0; s < kSlots; ++s) {
      h[s / 4] += _slots[s];
    }
    return h;
  }

  BinsEstimate Bins(uint64_t lo, uint64_t hi, double count,
                    double scale) const {
    BinRanges bins;
    size_t k = 0;
    for (unsigned s = 0; s < kSlots; ++s) {
      if (_slots[s] != 0) {
        bins[k++] = {std::max(lo, SlotLower(s)), std::min(hi, SlotUpper(s)),
                     static_cast<double>(_slots[s])};
      }
    }
    return PriceBins({bins.data(), k}, count, scale);
  }

 private:
  std::array<uint32_t, kSlots> _slots{};
};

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

struct Tally {
  Dist dist;
  uint64_t count = 0;
  uint64_t lo = kNoValue;
  uint64_t hi = 0;

  void Reset() noexcept {
    dist.Reset();
    count = 0;
    lo = kNoValue;
    hi = 0;
  }

  IRS_FORCE_INLINE void Add(uint64_t x, bool fine, uint64_t k = 1) noexcept {
    lo = std::min(lo, x);
    hi = std::max(hi, x);
    count += k;
    dist.Put(x, k, fine);
  }

  template<bool kFine>
  IRS_FORCE_INLINE void Add(uint64_t x, uint64_t k = 1) noexcept {
    lo = std::min(lo, x);
    hi = std::max(hi, x);
    count += k;
    dist.Put<kFine>(x, k);
  }

  void Merge(const Tally& other) noexcept {
    dist.Merge(other.dist);
    count += other.count;
    lo = std::min(lo, other.lo);
    hi = std::max(hi, other.hi);
  }

  void Uniform(uint64_t top, uint64_t k, bool fine) noexcept {
    if (k == 0) {
      return;
    }
    lo = 0;
    hi = std::max(hi, top);
    count += k;
    dist.Uniform(top, k, fine);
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

Stream ExactStream(std::span<const uint64_t> lows,
                   std::span<const uint64_t> highs, const Dist& dist,
                   uint64_t count, bool bins) {
  if (count == 0) {
    return Trivial(0);
  }
  Stream s;
  s.count = static_cast<double>(count);
  s.bp = static_cast<double>(BitpackSize(lows, highs, count));
  double bits = 0;
  for (size_t k = 0; k < lows.size(); ++k) {
    bits += static_cast<double>(std::min<uint64_t>(kMini, count - k * kMini)) *
            std::bit_width(highs[k] - lows[k]);
  }
  s.width = bits / s.count;
  FitPatchedMinis(dist.Widths(), s.count, lows, highs, count, s);
  s.bins = bins ? dist.Bins(*absl::c_min_element(lows),
                            *absl::c_max_element(highs), s.count, 1)
                : BinsEstimate{kInf, kInf, 0};
  return s;
}

Stream StreamOf(const Tally& t, double bp, double width, bool bins,
                double scale) {
  if (t.count == 0) {
    return Trivial(0);
  }
  Stream s;
  s.count = static_cast<double>(t.count);
  s.bp = bp;
  s.width = width;
  FitPatched(t.dist.Widths(), s);
  s.bins = bins ? t.dist.Bins(t.lo, t.hi, s.count, scale)
                : BinsEstimate{kInf, kInf, 0};
  return s;
}

class Acc {
 public:
  void Reset(bool bins, double scale) noexcept {
    _dist.Reset();
    _scale = scale;
    _bins = bins;
    _lows.clear();
    _highs.clear();
    _fill = 0;
    _count = 0;
    _lo = kNoValue;
    _hi = 0;
    _bits = 0;
  }

  IRS_FORCE_INLINE void Add(uint64_t x) {
    _lo = std::min(_lo, x);
    _hi = std::max(_hi, x);
    _dist.Put(x, 1, _bins);
    if (++_fill == kMini) {
      Close();
    }
  }

  template<bool kFine>
  void Fill(std::span<const uint64_t> xs) {
    std::array<Dist, kLanes> lanes;
    const auto n = xs.size();
    for (size_t begin = 0; begin < n; begin += kMini) {
      const auto end = std::min(n, begin + kMini);
      auto lo = kNoValue;
      uint64_t hi = 0;
      for (auto i = begin; i < end; ++i) {
        lo = std::min(lo, xs[i]);
        hi = std::max(hi, xs[i]);
      }
      auto i = begin;
      for (; i + kLanes <= end; i += kLanes) {
        for (size_t l = 0; l < kLanes; ++l) {
          lanes[l].Put<kFine>(xs[i + l]);
        }
      }
      for (; i < end; ++i) {
        lanes[0].Put<kFine>(xs[i]);
      }
      _lows.push_back(lo);
      _highs.push_back(hi);
      _bits += static_cast<double>(end - begin) * std::bit_width(hi - lo);
      _count += end - begin;
    }
    for (const auto& lane : lanes) {
      _dist.Merge(lane);
    }
  }

  const Dist& dist() const noexcept { return _dist; }

  void Repeat(uint64_t x, uint64_t k) {
    if (k == 0) {
      return;
    }
    _dist.Put(x, k, _bins);
    Cover(x, x, k);
  }

  uint64_t Count() const noexcept { return _count + _fill; }

  Stream Finish() {
    if (_fill != 0) {
      Close();
    }
    if (_count == 0) {
      return Trivial(0);
    }
    Stream s;
    s.count = static_cast<double>(_count);
    s.bp = static_cast<double>(BitpackSize(_lows, _highs, _count));
    s.width = _bits / s.count;
    FitPatchedMinis(_dist.Widths(), s.count, _lows, _highs, _count, s);
    s.bins = _bins ? _dist.Bins(*absl::c_min_element(_lows),
                                *absl::c_max_element(_highs), s.count, _scale)
                   : BinsEstimate{kInf, kInf, 0};
    return s;
  }

  double Scale() const noexcept { return _scale; }

 private:
  void Cover(uint64_t lo, uint64_t hi, uint64_t k) {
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

  void Close() {
    _lows.push_back(_lo);
    _highs.push_back(_hi);
    _bits += static_cast<double>(_fill) * std::bit_width(_hi - _lo);
    _count += _fill;
    _fill = 0;
    _lo = kNoValue;
    _hi = 0;
  }

  Dist _dist;
  double _scale = 1;
  std::vector<uint64_t> _lows;
  std::vector<uint64_t> _highs;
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
  uint8_t first_width = kAnyWidth;
  uint8_t second_width = kAnyWidth;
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

constexpr size_t kGroup = size_t{1} << kFrameLogs.front();
constexpr size_t kFrameEvery = 4;
constexpr size_t kSplitMinRows = 8192;

struct FrameShape {
  std::vector<uint64_t> froms;
  std::vector<uint64_t> tops;
  Dist dist;
  uint64_t sampled = 0;
  uint64_t base_lo = kNoValue;
  uint64_t base_hi = 0;

  void Reset(size_t minis) {
    froms.clear();
    tops.assign(minis, 0);
    dist.Reset();
    sampled = 0;
    base_lo = kNoValue;
    base_hi = 0;
  }
};

struct ValueStream {
  std::vector<uint64_t> lows;
  std::vector<uint64_t> highs;
  std::vector<int64_t> delta_lows;
  std::vector<int64_t> delta_highs;
  Dist values;
  Dist deltas;
  uint64_t first_delta = 0;

  void Reset(size_t minis) {
    lows.resize(minis);
    highs.resize(minis);
    delta_lows.resize(minis);
    delta_highs.resize(minis);
    values.Reset();
    deltas.Reset();
    first_delta = 0;
  }
};

struct SplitShape {
  size_t index = 0;
  Basics times;
  int64_t day_base = 0;
  Acc day_heads;
  Acc day_head_deltas;
  Acc day_lengths;
  uint64_t day_runs = 0;
  int64_t day = 0;
  int64_t last_day = 0;
  uint64_t day_start = 0;
  uint64_t last_time = 0;
  ValueStream time;
};

}  // namespace

struct AutoProfile {
  const int64_t* data = nullptr;
  size_t size = 0;
  Basics b;
  ValueStream values;
  std::array<FrameShape, kFrameLogs.size()> frames;
  std::array<SplitShape, kSplitModuli.size()> splits;
  size_t split_count = 0;
  size_t run_count = 0;
  bool runs_ready = false;
  bool ids_ready = false;
  size_t dict_size = 0;
  double estimate = -1;
  ScratchVector<uint64_t> run_values;
  ScratchVector<uint64_t> run_deltas;
  ScratchVector<uint64_t> run_lengths;
  ScratchVector<int64_t> group_lows;
  ScratchVector<int64_t> group_highs;
  ScratchVector<int64_t> mini_delta_lows;
  ScratchVector<int64_t> mini_delta_highs;
  std::vector<uint64_t> zeros;
  std::vector<uint64_t> delta_lows;
  std::vector<uint64_t> delta_highs;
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
  std::array<std::vector<uint32_t>, 3> distinct;
  Previous previous;
  std::array<Tally, 5> dist;
  std::array<Tally, 5> lit_fo;
  std::array<std::vector<uint64_t>, 5> dist_max;
  std::array<Tally, 4> lit_inner;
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

uint64_t GcdOf(std::span<const int64_t> w) {
  const auto first = w[0];
  uint64_t gcd = 0;
  Basics probe;
  for (size_t i = 1; i < w.size() && gcd != 1; ++i) {
    const auto v = w[i];
    const auto d = v >= first
                     ? static_cast<uint64_t>(v) - static_cast<uint64_t>(first)
                     : static_cast<uint64_t>(first) - static_cast<uint64_t>(v);
    if (d != 0 && (gcd == 0 || !probe.Divides(d))) {
      gcd = std::gcd(gcd, d);
      probe.Divide(gcd, false);
    }
  }
  return std::max<uint64_t>(gcd, 1);
}

IRS_FORCE_INLINE __m256i MinI64(__m256i a, __m256i b) noexcept {
  return _mm256_blendv_epi8(a, b, _mm256_cmpgt_epi64(a, b));
}

IRS_FORCE_INLINE __m256i MaxI64(__m256i a, __m256i b) noexcept {
  return _mm256_blendv_epi8(a, b, _mm256_cmpgt_epi64(b, a));
}

IRS_FORCE_INLINE int64_t LowestOf(__m256i x) noexcept {
  alignas(32) std::array<int64_t, 4> t;
  _mm256_store_si256(reinterpret_cast<__m256i*>(t.data()), x);
  return std::min({t[0], t[1], t[2], t[3]});
}

IRS_FORCE_INLINE int64_t HighestOf(__m256i x) noexcept {
  alignas(32) std::array<int64_t, 4> t;
  _mm256_store_si256(reinterpret_cast<__m256i*>(t.data()), x);
  return std::max({t[0], t[1], t[2], t[3]});
}

size_t Sweep(std::span<const int64_t> w, AutoProfile& p) {
  const auto m = w.size();
  const auto* v = w.data();
  auto& glo = p.group_lows;
  auto& ghi = p.group_highs;
  auto& dlo = p.mini_delta_lows;
  auto& dhi = p.mini_delta_highs;
  glo.resize((m + kGroup - 1) / kGroup);
  ghi.resize(glo.size());
  dlo.resize((m + kMini - 1) / kMini);
  dhi.resize(dlo.size());
  size_t same = 0;
  for (size_t k = 0; k < dlo.size(); ++k) {
    const auto begin = k * kMini;
    const auto end = std::min(m, begin + kMini);
    auto dl = _mm256_set1_epi64x(std::numeric_limits<int64_t>::max());
    auto dh = _mm256_set1_epi64x(std::numeric_limits<int64_t>::min());
    auto sdl = std::numeric_limits<int64_t>::max();
    auto sdh = std::numeric_limits<int64_t>::min();
    for (auto g0 = begin; g0 < end; g0 += kGroup) {
      const auto g1 = std::min(end, g0 + kGroup);
      if (g1 - g0 == kGroup && g0 != 0) {
        auto lo = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(v + g0));
        auto hi = lo;
        for (auto i = g0; i < g1; i += 4) {
          const auto x =
            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(v + i));
          const auto y =
            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(v + i - 1));
          lo = MinI64(lo, x);
          hi = MaxI64(hi, x);
          const auto d = _mm256_sub_epi64(x, y);
          dl = MinI64(dl, d);
          dh = MaxI64(dh, d);
          same += static_cast<size_t>(
            std::popcount(static_cast<unsigned>(_mm256_movemask_pd(
              _mm256_castsi256_pd(_mm256_cmpeq_epi64(x, y))))));
        }
        glo[g0 / kGroup] = LowestOf(lo);
        ghi[g0 / kGroup] = HighestOf(hi);
        continue;
      }
      auto lo = v[g0];
      auto hi = v[g0];
      for (auto i = g0; i < g1; ++i) {
        lo = std::min(lo, v[i]);
        hi = std::max(hi, v[i]);
        if (i != 0) {
          const auto d = static_cast<int64_t>(static_cast<uint64_t>(v[i]) -
                                              static_cast<uint64_t>(v[i - 1]));
          sdl = std::min(sdl, d);
          sdh = std::max(sdh, d);
          same += v[i] == v[i - 1] ? 1 : 0;
        }
      }
      glo[g0 / kGroup] = lo;
      ghi[g0 / kGroup] = hi;
    }
    dlo[k] = std::min(LowestOf(dl), sdl);
    dhi[k] = std::max(HighestOf(dh), sdh);
  }
  return m == 0 ? 0 : m - same;
}

constexpr size_t kFrameIndex = static_cast<size_t>(
  std::find(kFrameLogs.begin(), kFrameLogs.end(), kFrameLog) -
  kFrameLogs.begin());

template<bool kFine, bool kSample>
void FrameMini(std::span<const int64_t> w, size_t begin, size_t end,
               size_t mini, const Basics& b, std::span<const uint64_t> glo,
               std::span<const uint64_t> ghi, AutoProfile& p) {
  const auto groups = (end - begin + kGroup - 1) / kGroup;
  for (size_t k = 0; k < kFrameLogs.size(); ++k) {
    auto& f = p.frames[k];
    const auto per = (size_t{1} << kFrameLogs[k]) / kGroup;
    for (size_t g0 = 0; g0 < groups; g0 += per) {
      const auto g1 = std::min(groups, g0 + per);
      auto from = glo[g0];
      auto to = ghi[g0];
      for (auto g = g0 + 1; g < g1; ++g) {
        from = std::min(from, glo[g]);
        to = std::max(to, ghi[g]);
      }
      f.froms.push_back(from);
      f.base_lo = std::min(f.base_lo, from);
      f.base_hi = std::max(f.base_hi, from);
      f.tops[mini] = std::max(f.tops[mini], to - from);
      if (!kSample || k != kFrameIndex) {
        continue;
      }
      const auto stop = std::min(end, begin + g1 * kGroup);
      for (auto i = begin + g0 * kGroup; i < stop; i += kFrameEvery) {
        const auto weight = std::min(kFrameEvery, stop - i);
        f.dist.template Put<kFine>(b.Scaled(w[i]) - from, weight);
        f.sampled += weight;
      }
    }
  }
}

void EmitDay(SplitShape& sp, uint64_t end) {
  sp.day_heads.Add(static_cast<uint64_t>(sp.day - sp.day_base));
  if (sp.day_runs != 0) {
    sp.day_head_deltas.Add(ZigZag(sp.day - sp.last_day));
  }
  sp.day_lengths.Add(end - sp.day_start - 1);
  sp.last_day = sp.day;
  ++sp.day_runs;
}

template<int64_t M, bool kFine>
void SplitMini(std::span<const int64_t> w, size_t begin, size_t end,
               size_t mini, SplitShape& sp) {
  auto& t = sp.time;
  auto lo = kNoValue;
  uint64_t hi = 0;
  auto dlo = std::numeric_limits<int64_t>::max();
  auto dhi = std::numeric_limits<int64_t>::min();
  for (auto i = begin; i < end; ++i) {
    const auto v = w[i];
    const auto q = FloorDiv(v, M);
    const auto r = static_cast<uint64_t>(v) -
                   static_cast<uint64_t>(q) * static_cast<uint64_t>(M);
    if (i == 0) {
      sp.day = q;
      sp.day_start = 0;
    } else if (q != sp.day) {
      EmitDay(sp, i);
      sp.day = q;
      sp.day_start = i;
    }
    const auto x = sp.times.Exact(r);
    lo = std::min(lo, x);
    hi = std::max(hi, x);
    t.values.template Put<kFine>(x);
    if (i != 0) {
      const auto d = static_cast<int64_t>(r - sp.last_time);
      dlo = std::min(dlo, d);
      dhi = std::max(dhi, d);
      const auto z = sp.times.Delta(static_cast<int64_t>(r),
                                    static_cast<int64_t>(sp.last_time));
      t.deltas.template Put<kFine>(z);
      if (i == 1) {
        t.first_delta = z;
      }
    }
    sp.last_time = r;
  }
  t.lows[mini] = lo;
  t.highs[mini] = hi;
  t.delta_lows[mini] = dlo;
  t.delta_highs[mini] = dhi;
}

template<bool kFine>
void SplitMiniAt(SplitShape& sp, std::span<const int64_t> w, size_t begin,
                 size_t end, size_t mini) {
  static_assert(kSplitModuli.size() == 4);
  switch (sp.index) {
    case 0:
      return SplitMini<kSplitModuli[0], kFine>(w, begin, end, mini, sp);
    case 1:
      return SplitMini<kSplitModuli[1], kFine>(w, begin, end, mini, sp);
    case 2:
      return SplitMini<kSplitModuli[2], kFine>(w, begin, end, mini, sp);
    default:
      return SplitMini<kSplitModuli[3], kFine>(w, begin, end, mini, sp);
  }
}

template<bool kFine>
void RunStats(const Basics& b, size_t m, const AutoScratch& s, AutoProfile& p,
              FrameShape* frame) {
  const auto n = s.runs.size();
  const auto* heads = s.runs.data();
  const auto* lengths = s.lengths.data();
  auto& xs = p.run_values;
  auto& ds = p.run_deltas;
  auto& ls = p.run_lengths;
  xs.resize(n);
  ds.resize(n == 0 ? 0 : n - 1);
  ls.resize(n);
  if (b.g == 1) {
    for (size_t r = 0; r < n; ++r) {
      xs[r] = static_cast<uint64_t>(heads[r]) - b.base;
    }
  } else {
    for (size_t r = 0; r < n; ++r) {
      xs[r] =
        ((static_cast<uint64_t>(heads[r]) - b.base) >> b.shift) * b.inverse;
    }
  }
  if (b.dg == 1) {
    for (size_t r = 1; r < n; ++r) {
      ds[r - 1] = ZigZag(static_cast<int64_t>(
        static_cast<uint64_t>(heads[r]) - static_cast<uint64_t>(heads[r - 1])));
    }
  } else {
    for (size_t r = 1; r < n; ++r) {
      ds[r - 1] = b.Delta(heads[r], heads[r - 1]);
    }
  }
  for (size_t r = 0; r < n; ++r) {
    ls[r] = lengths[r] - 1;
  }
  p.heads.Reset(b.bins, 1);
  p.heads.Fill<kFine>(xs);
  p.head_deltas.Reset(b.bins, 1);
  p.head_deltas.Fill<kFine>(ds);
  p.lengths.Reset(b.bins, 1);
  p.lengths.Fill<kFine>(ls);
  auto& vs = p.values;
  std::array<Dist, kLanes> lanes;
  size_t r = 0;
  for (; r + kLanes <= n; r += kLanes) {
    for (size_t l = 0; l < kLanes; ++l) {
      lanes[l].Put<kFine>(xs[r + l], lengths[r + l]);
    }
  }
  for (; r < n; ++r) {
    lanes[0].Put<kFine>(xs[r], lengths[r]);
  }
  for (const auto& lane : lanes) {
    vs.values.Merge(lane);
  }
  vs.deltas.Merge(p.head_deltas.dist());
  vs.deltas.Put<kFine>(0, m - n);
  if (frame == nullptr) {
    return;
  }
  const auto* rows = s.rows.data();
  const auto* froms = frame->froms.data();
  for (auto& lane : lanes) {
    lane.Reset();
  }
  for (r = 0; r + kLanes <= n; r += kLanes) {
    for (size_t l = 0; l < kLanes; ++l) {
      lanes[l].Put<kFine>(xs[r + l] - froms[rows[r + l] >> kFrameLog],
                          lengths[r + l]);
    }
  }
  for (; r < n; ++r) {
    lanes[0].Put<kFine>(xs[r] - froms[rows[r] >> kFrameLog], lengths[r]);
  }
  for (const auto& lane : lanes) {
    frame->dist.Merge(lane);
  }
  frame->sampled = m;
}

template<bool kFine, bool kTally>
void Scan(std::span<const int64_t> w, AutoScratch& s, AutoProfile& p) {
  const auto& b = p.b;
  const auto m = w.size();
  const auto minis = (m + kMini - 1) / kMini;
  auto& vs = p.values;
  vs.Reset(minis);
  const bool frames = m >= 4 * (size_t{1} << kFrameLogs.back());
  if (frames) {
    for (auto& f : p.frames) {
      f.Reset(minis);
    }
  }
  for (size_t j = 0; j < p.split_count; ++j) {
    auto& sp = p.splits[j];
    sp.time.Reset(minis);
    sp.day_heads.Reset(b.bins, 1);
    sp.day_head_deltas.Reset(b.bins, 1);
    sp.day_lengths.Reset(b.bins, 1);
    sp.day_runs = 0;
  }
  std::array<uint64_t, kMini / kGroup> glo;
  std::array<uint64_t, kMini / kGroup> ghi;
  [[maybe_unused]] std::array<Dist, kLanes> value_lanes;
  [[maybe_unused]] std::array<Dist, kLanes> delta_lanes;
  if (m > 1) {
    vs.first_delta = b.Delta(w[1], w[0]);
  }
  const auto values = [&]<bool kScaled>(size_t from,
                                        size_t to) IRS_FORCE_INLINE {
    for (auto i = from; i < to; ++i) {
      const auto raw = static_cast<uint64_t>(w[i]) - b.base;
      value_lanes[i % kLanes].template Put<kFine>(
        kScaled ? (raw >> b.shift) * b.inverse : raw);
    }
  };
  const auto deltas = [&]<bool kScaled>(size_t from,
                                        size_t to) IRS_FORCE_INLINE {
    for (auto i = from; i < to; ++i) {
      const auto d = static_cast<int64_t>(static_cast<uint64_t>(w[i]) -
                                          static_cast<uint64_t>(w[i - 1]));
      const auto q = kScaled
                       ? static_cast<int64_t>(
                           static_cast<uint64_t>(d >> b.shift) * b.inverse)
                       : d;
      delta_lanes[i % kLanes].template Put<kFine>(ZigZag(q));
    }
  };
  const bool scaled = b.g != 1;
  const bool delta_scaled = b.dg != 1;
  for (size_t k = 0; k < minis; ++k) {
    const auto begin = k * kMini;
    const auto end = std::min(m, begin + kMini);
    const auto groups = (end - begin + kGroup - 1) / kGroup;
    const auto* raw_lows = p.group_lows.data() + begin / kGroup;
    const auto* raw_highs = p.group_highs.data() + begin / kGroup;
    auto lo = kNoValue;
    uint64_t hi = 0;
    for (size_t j = 0; j < groups; ++j) {
      glo[j] = b.Scaled(raw_lows[j]);
      ghi[j] = b.Scaled(raw_highs[j]);
      lo = std::min(lo, glo[j]);
      hi = std::max(hi, ghi[j]);
    }
    vs.lows[k] = lo;
    vs.highs[k] = hi;
    vs.delta_lows[k] = p.mini_delta_lows[k];
    vs.delta_highs[k] = p.mini_delta_highs[k];
    if constexpr (kTally) {
      const auto first = std::max<size_t>(begin, 1);
      if (scaled) {
        values.template operator()<true>(begin, end);
      } else {
        values.template operator()<false>(begin, end);
      }
      if (delta_scaled) {
        deltas.template operator()<true>(first, end);
      } else {
        deltas.template operator()<false>(first, end);
      }
    }
    if (frames) {
      FrameMini<kFine, kTally>(w, begin, end, k, b, glo, ghi, p);
    }
    for (size_t j = 0; j < p.split_count; ++j) {
      SplitMiniAt<kFine>(p.splits[j], w, begin, end, k);
    }
  }
  if (m != 0) {
    for (size_t j = 0; j < p.split_count; ++j) {
      EmitDay(p.splits[j], m);
    }
  }
  if constexpr (kTally) {
    for (size_t lane = 0; lane < kLanes; ++lane) {
      vs.values.Merge(value_lanes[lane]);
      vs.deltas.Merge(delta_lanes[lane]);
    }
  } else {
    RunStats<kFine>(b, m, s, p, frames ? &p.frames[kFrameIndex] : nullptr);
  }
  if (m > 1) {
    vs.deltas.template Put<kFine>(vs.first_delta);
  }
}

void EnsureRuns(AutoScratch& s, AutoProfile& p) {
  if (!p.runs_ready) {
    FindRuns({p.data, p.size}, s);
    p.runs_ready = true;
  }
}

std::span<const int64_t> Heads(const AutoScratch& s, const AutoProfile& p) {
  return p.runs_ready ? std::span<const int64_t>{s.runs}
                      : std::span<const int64_t>{p.data, p.size};
}

void Profile(std::span<const int64_t> w, const AutoParams& params,
             AutoScratch& s, AutoProfile& p) {
  const auto m = w.size();
  auto& b = p.b;
  b = Basics{};
  b.bins = !params.plain && !params.direct;
  p.data = w.data();
  p.size = m;
  p.ids_ready = false;
  p.runs_ready = false;
  p.estimate = -1;
  p.run_count = Sweep(w, p);
  const bool tally = p.run_count * kRunShareOf >= m * kRunShare;
  if (!tally) {
    EnsureRuns(s, p);
  }
  if (m != 0) {
    const auto lo = *absl::c_min_element(p.group_lows);
    const auto hi = *absl::c_max_element(p.group_highs);
    b.base = static_cast<uint64_t>(lo);
    b.span = static_cast<uint64_t>(hi) - b.base;
    b.Divide(GcdOf(Heads(s, p)), b.span < kDeltaGcdSpan);
  }
  p.split_count = 0;
  if (params.split && m >= kSplitMinRows) {
    for (size_t k = 0; k < kSplitModuli.size(); ++k) {
      const auto day = static_cast<uint64_t>(kSplitModuli[k]);
      if (b.span < 2 * day || b.span / day > m) {
        continue;
      }
      auto& sp = p.splits[p.split_count++];
      sp.index = k;
      sp.times = Basics{};
      sp.times.bins = b.bins;
      const auto tg = std::gcd(b.g, day);
      sp.times.Divide(b.base % tg == 0 ? tg : 1, true);
      sp.day_base = FloorDiv(static_cast<int64_t>(b.base), kSplitModuli[k]);
    }
  }
  if (b.bins) {
    tally ? Scan<true, true>(w, s, p) : Scan<true, false>(w, s, p);
  } else {
    tally ? Scan<false, true>(w, s, p) : Scan<false, false>(w, s, p);
  }
}

size_t BuildIds(const Basics& b, size_t m, double estimate, AutoScratch& s,
                AutoProfile& p, bool& sorted) {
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
  if (estimate <= kHashedDict) {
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
  auto& items = p.encode.items;
  items.resize(heads.size());
  for (size_t r = 0; r < heads.size(); ++r) {
    items[r] = {static_cast<uint64_t>(heads[r]) - b.base,
                static_cast<uint32_t>(r)};
  }
  const auto* order = SortItems(items, p.encode.spare, 0, b.span);
  for (size_t k = 0; k < heads.size(); ++k) {
    if (k == 0 || order[k].key != order[k - 1].key) {
      dict.push_back(static_cast<int64_t>(b.base + order[k].key));
    }
    ids[order[k].id] = static_cast<uint32_t>(dict.size() - 1);
  }
  sorted = true;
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
  const auto dd = static_cast<double>(d);
  const auto minis = (m + kMini - 1) / kMini;
  for (size_t k = 0; k < kLocalLogs.size(); ++k) {
    const auto log = kLocalLogs[k];
    const auto size = size_t{1} << log;
    const auto frames = (m + size - 1) / size;
    uint64_t lists = 0;
    std::array<uint64_t, (size_t{1} << kLocalLogs.back()) + 1> rows_by{};
    auto& tops = p.highs;
    tops.assign(minis, 0);
    for (size_t f = 0; f < frames; ++f) {
      const auto distinct = std::max<uint64_t>(p.distinct[k][f], 1);
      lists += distinct;
      rows_by[distinct] += std::min(size, m - f * size);
      auto& top = tops[(f * size) / kMini];
      top = std::max(top, distinct - 1);
    }
    Tally uniform;
    for (size_t distinct = 1; distinct < rows_by.size(); ++distinct) {
      uniform.Uniform(distinct - 1, rows_by[distinct], b.bins);
    }
    p.zeros.assign(minis, 0);
    Stream latents;
    latents.count = n;
    latents.bp = static_cast<double>(BitpackSize(p.zeros, tops, m));
    double bits = 0;
    for (size_t j = 0; j < minis; ++j) {
      bits += static_cast<double>(std::min(kMini, m - j * kMini)) *
              std::bit_width(tops[j]);
    }
    latents.width = bits / n;
    FitPatchedMinis(uniform.dist.Widths(), n, p.zeros, tops, m, latents);
    latents.bins = b.bins
                     ? uniform.dist.Bins(uniform.lo, uniform.hi, n, b.scale)
                     : BinsEstimate{kInf, kInf, 0};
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
                             cl.access + dl.access + 2 * kBpDirect},
                     .first_width = dl.width,
                     .second_width = cl.width});
    }
  }
}

LeafPick EstimateDict(size_t m, const Basics& b, const AutoParams& params,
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
  const auto minis = (m + kMini - 1) / kMini;
  auto& order = p.order;
  OrderByCount(counts, order, p.encode.items, p.encode.spare);
  auto& frank = p.remap;
  frank.resize(d);
  for (uint32_t r = 0; r < d; ++r) {
    frank[order[r]] = r;
  }
  Dist code_dist;
  Dist rank_dist;
  for (uint32_t i = 0; i < d; ++i) {
    code_dist.Put<false>(i, counts[i]);
    rank_dist.Put<false>(i, counts[order[i]]);
  }
  auto& rank_tops = p.highs;
  rank_tops.assign(minis, 0);
  uint64_t top = 0;
  size_t current = 0;
  for (size_t r = 0; r < ids.size(); ++r) {
    const uint64_t rank = frank[ids[r]];
    const auto first = s.rows[r] / kMini;
    const auto last = (s.rows[r] + lengths[r] - 1) / kMini;
    if (first != current) {
      rank_tops[current] = std::max(rank_tops[current], top);
      current = first;
      top = 0;
    }
    top = std::max(top, rank);
    if (last != first) {
      rank_tops[current] = std::max(rank_tops[current], top);
      for (auto k = first + 1; k <= last; ++k) {
        rank_tops[k] = std::max(rank_tops[k], rank);
      }
      current = last;
    }
  }
  rank_tops[current] = std::max(rank_tops[current], top);
  auto& code_lows = p.froms;
  auto& code_highs = p.lows;
  code_lows.resize(minis);
  code_highs.resize(minis);
  const auto rank_of = [&](uint64_t latent) {
    const auto v = static_cast<int64_t>(b.base + latent * b.g);
    return static_cast<uint64_t>(absl::c_lower_bound(dict, v) - dict.begin());
  };
  for (size_t k = 0; k < minis; ++k) {
    code_lows[k] = rank_of(p.values.lows[k]);
    code_highs[k] = rank_of(p.values.highs[k]);
  }
  auto codes = ExactStream(code_lows, code_highs, code_dist, m, false);
  if (b.bins) {
    codes.bins = ValueBins(
      d, [](size_t i) { return i; }, [&](size_t i) { return counts[i]; }, m,
      b.scale);
  }
  p.zeros.assign(minis, 0);
  auto fcodes = ExactStream(p.zeros, rank_tops, rank_dist, m, false);
  if (b.bins) {
    fcodes.bins = ValueBins(
      d, [](size_t i) { return i; }, [&](size_t i) { return counts[order[i]]; },
      m, b.scale);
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
                           cl.access + dl.access + kDeltaRow * dd / kTouched},
                   .first_width = dl.width,
                   .second_width = cl.width});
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
    out.push_back({.kind = Kind::DictFreq,
                   .first = fl.leaf,
                   .second = cl.leaf,
                   .page = page,
                   .est = {1 + VarintBytes(d) +
                             VarintBytes(static_cast<uint64_t>(dict[0])) +
                             fl.bytes + cl.bytes,
                           fl.ns + cl.ns + kDictRow * n, cl.access + fl.access},
                   .first_width = fl.width,
                   .second_width = cl.width});
  }
  return dl;
}

struct PageLevels {
  size_t pages = 0;
  std::array<uint64_t, 4> sorted{};
  std::array<unsigned, 4> shifts{};
  std::array<size_t, 4> order{};
};

PageLevels LevelsOf(const AutoParams& params, size_t m) {
  PageLevels lv;
  lv.pages = std::min<size_t>(params.pages.size(), lv.sorted.size());
  std::array<uint64_t, 4> limits{};
  for (size_t k = 0; k < lv.pages; ++k) {
    const auto page = params.pages[k];
    limits[k] = page == 0 || m <= page ? kNoValue : page;
    lv.order[k] = k;
  }
  std::sort(lv.order.begin(),
            lv.order.begin() + static_cast<ptrdiff_t>(lv.pages),
            [&](size_t x, size_t y) { return limits[x] < limits[y]; });
  for (size_t j = 0; j < lv.pages; ++j) {
    lv.sorted[j] = limits[lv.order[j]];
    lv.shifts[j] = lv.sorted[j] == kNoValue
                     ? 0
                     : static_cast<unsigned>(std::countr_zero(lv.sorted[j]));
  }
  return lv;
}

template<bool kLookback, bool kLocal, bool kFine>
void WalkRuns(const Basics& b, size_t m, const PageLevels& lv, AutoScratch& s,
              AutoProfile& p) {
  const auto pages = lv.pages;
  if constexpr (kLookback) {
    for (size_t l = 0; l <= pages; ++l) {
      p.dist[l].Reset();
      p.lit_fo[l].Reset();
      p.dist_max[l].assign((m + kMini - 1) / kMini, 0);
    }
    for (size_t j = 0; j < pages; ++j) {
      p.lit_inner[j].Reset();
      p.ones[j] = 0;
    }
  }
  if constexpr (kLocal) {
    for (size_t k = 0; k < kLocalLogs.size(); ++k) {
      p.distinct[k].assign((m >> kLocalLogs[k]) + 1, 0);
    }
  }
  p.previous.Reset(p.ids, s.dict.size());
  std::array<uint64_t, 4> starts{};
  const auto& runs = s.runs;
  for (size_t r = 0; r < runs.size(); ++r) {
    const auto v = runs[r];
    const auto a = s.rows[r];
    const auto last = a + s.lengths[r] - 1;
    const uint64_t prev = p.previous.Swap(r, static_cast<uint32_t>(last));
    const bool seen = prev != Previous::kMissing;
    if constexpr (kLookback) {
      size_t level = pages;
      uint64_t d = 0;
      if (seen && a - prev <= kWindow) {
        d = a - prev;
        const auto x = prev ^ a;
        level = 0;
        for (size_t j = 0; j < pages; ++j) {
          level += x >= lv.sorted[j] ? 1 : 0;
        }
      }
      if (level < pages) {
        p.dist[level].template Add<kFine>(d);
        auto& top = p.dist_max[level][a >> 10];
        top = std::max(top, d);
      }
      if (level > 0) {
        p.lit_fo[level].template Add<kFine>(b.Scaled(v));
      }
      if (last != a) {
        for (size_t j = 0; j < pages; ++j) {
          const auto crossings = (last >> lv.shifts[j]) - (a >> lv.shifts[j]);
          if (lv.sorted[j] != kNoValue && crossings != 0) {
            starts[j] += crossings;
            p.lit_inner[j].template Add<kFine>(b.Scaled(v), crossings);
          }
        }
      }
    }
    if constexpr (kLocal) {
      for (size_t k = 0; k < kLocalLogs.size(); ++k) {
        const auto log = kLocalLogs[k];
        auto* distinct = p.distinct[k].data();
        const auto first = a >> log;
        distinct[first] += !seen || prev < first << log ? 1 : 0;
        for (auto f = first + 1; f <= last >> log; ++f) {
          ++distinct[f];
        }
      }
    }
  }
  if constexpr (kLookback) {
    const auto inside = m - runs.size();
    for (size_t j = 0; j < pages; ++j) {
      p.ones[j] = inside - starts[j];
    }
  }
}

void EstimateLookback(size_t m, const Basics& b, const AutoParams& params,
                      const PageLevels& lv, AutoProfile& p, Candidates& out) {
  const auto pages = lv.pages;
  const auto& order = lv.order;
  const auto n = static_cast<double>(m);
  const auto minis = (m + kMini - 1) / kMini;
  for (size_t j = 0; j < pages; ++j) {
    Tally lits = p.lit_inner[j];
    for (size_t l = j + 1; l <= pages; ++l) {
      lits.Merge(p.lit_fo[l]);
    }
    const auto& lit_fo = lits;
    const auto literals = lit_fo.count;
    const auto share = static_cast<double>(literals) / n;
    if (share > 0.95) {
      continue;
    }
    Tally distances;
    auto& lows = p.zeros;
    auto& highs = p.highs;
    lows.assign(minis, 0);
    highs.assign(minis, 0);
    for (size_t l = 0; l <= j; ++l) {
      distances.Merge(p.dist[l]);
      for (size_t k = 0; k < minis; ++k) {
        highs[k] = std::max(highs[k], p.dist_max[l][k]);
      }
    }
    if (p.ones[j] != 0) {
      distances.Add(1, b.bins, p.ones[j]);
    }
    if (literals != 0) {
      distances.Add(0, b.bins, literals);
    }
    const auto& dist = distances;
    double bits = 0;
    for (size_t k = 0; k < minis; ++k) {
      highs[k] = std::max<uint64_t>(highs[k], p.ones[j] != 0 ? 1 : 0);
      bits += static_cast<double>(std::min(kMini, m - k * kMini)) *
              std::bit_width(highs[k]);
    }
    const auto dist_stream =
      StreamOf(dist, static_cast<double>(BitpackSize(lows, highs, m)), bits / n,
               b.bins, b.scale);
    Seq q;
    if (literals == 0) {
      q.fo = q.de = Trivial(0);
    } else {
      const auto fo_span = lit_fo.hi - lit_fo.lo;
      q.fo = StreamOf(lit_fo, FlatBitpack(literals, fo_span),
                      std::bit_width(fo_span), b.bins, b.scale);
      q.de = q.fo;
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
       .est = {2 + VarintBytes(std::max<uint64_t>(literals, 1)) + dl.bytes +
                 v.est.bytes + Steps(n, page),
               dl.ns + v.est.ns + kLookbackRow * n,
               dl.access +
                 PerAccess(n, page, kResolveRow + share * literal_row)},
       .first_width = dl.width,
       .second_width = v.leaf.width});
  }
}

bool DeltaRanges(const ValueStream& vs, uint64_t dg,
                 std::vector<uint64_t>& lows, std::vector<uint64_t>& highs) {
  const auto minis = vs.delta_lows.size();
  lows.resize(minis);
  highs.resize(minis);
  const auto first = minis == 0 || vs.delta_lows[0] > vs.delta_highs[0]
                       ? int64_t{0}
                       : vs.delta_lows[0];
  const auto step = static_cast<int64_t>(dg);
  bool linear = true;
  for (size_t k = 0; k < minis; ++k) {
    auto dlo = vs.delta_lows[k];
    auto dhi = vs.delta_highs[k];
    if (dlo > dhi) {
      dlo = dhi = first;
    }
    linear &= dlo == dhi && dlo == first;
    dlo /= step;
    dhi /= step;
    const auto zlo = ZigZag(dlo);
    const auto zhi = ZigZag(dhi);
    highs[k] = std::max(zlo, zhi);
    lows[k] = dlo <= 0 && dhi >= 0 ? 0 : std::min(zlo, zhi);
  }
  return linear;
}

void EstimateFrame(size_t m, const Basics& b, const AutoParams& params,
                   AutoProfile& p, Candidates& out) {
  if (m < 4 * (size_t{1} << kFrameLogs.back())) {
    return;
  }
  const auto n = static_cast<double>(m);
  const auto minis = (m + kMini - 1) / kMini;
  p.zeros.assign(minis, 0);
  const auto& sampled = p.frames[kFrameIndex];
  const auto widths = sampled.dist.Widths();
  for (size_t k = 0; k < kFrameLogs.size(); ++k) {
    const auto& f = p.frames[k];
    const auto frames = f.froms.size();
    const auto head =
      1 + b.ForHead() + FlatBitpack(frames, f.base_hi - f.base_lo);
    Stream l;
    double bits = 0;
    for (size_t j = 0; j < minis; ++j) {
      bits += static_cast<double>(std::min(kMini, m - j * kMini)) *
              std::bit_width(f.tops[j]);
    }
    l.count = n;
    l.bp = static_cast<double>(BitpackSize(p.zeros, f.tops, m));
    l.width = bits / n;
    FitPatchedMinis(widths, static_cast<double>(sampled.sampled), p.zeros,
                    f.tops, m, l);
    l.bins = b.bins
               ? sampled.dist.Bins(0, *absl::c_max_element(sampled.tops), n, 1)
               : BinsEstimate{kInf, kInf, 0};
    for (const auto page : params.pages) {
      const Weights wt{params.lambda, params.mu, page, params.direct,
                       params.plain};
      const auto leaf = BestLeaf(l, wt, true);
      out.push_back(
        {.kind = Kind::Frame,
         .first = leaf.leaf,
         .second = leaf.leaf,
         .page = page,
         .frame = kFrameLogs[k],
         .est = {head + leaf.bytes,
                 leaf.ns + kFrameRow * n + (b.g > 1 ? kGcdRow * n : 0) +
                   kBpLatent * static_cast<double>(frames),
                 leaf.access + kBpDirect},
         .first_width = leaf.width});
    }
  }
}

void EstimateSplit(size_t m, const AutoParams& params, AutoProfile& p,
                   Candidates& out) {
  const auto n = static_cast<double>(m);
  const auto bins = p.b.bins;
  for (size_t j = 0; j < p.split_count; ++j) {
    auto& sp = p.splits[j];
    const auto day = static_cast<uint64_t>(kSplitModuli[sp.index]);
    AutoEstimate total{3 + VarintBytes(day) + 2 * VarintBytes(m), kSplitRow * n,
                       0};
    const auto add = [&](auto&& part) {
      AutoEstimate pick;
      auto cost = kInf;
      for (const auto page : params.pages) {
        const Weights w{params.lambda, params.mu, page, params.direct,
                        params.plain};
        const auto e = part(w);
        if (const auto c = params.Cost(e, n); c < cost) {
          cost = c;
          pick = e;
        }
      }
      total.bytes += pick.bytes;
      total.ns += pick.ns;
      total.access += pick.access;
    };
    {
      const auto runs = static_cast<double>(sp.day_runs);
      const auto lengths = sp.day_lengths.Finish();
      Seq q;
      q.fo = sp.day_heads.Finish();
      q.de = sp.day_head_deltas.Finish();
      q.fo_head = 2 + VarintBytes(static_cast<uint64_t>(sp.day_base));
      q.de_head = q.fo_head;
      add([&](const Weights& w) {
        const auto v = BestValues(q, w);
        const auto l = BestLeaf(lengths, w, false);
        return AutoEstimate{
          2 + VarintBytes(sp.day_runs) + v.est.bytes + l.bytes +
            Steps(runs, w.page),
          v.est.ns + l.ns + kRleRow * n + kRleRun * runs,
          v.est.access + l.access + PerAccess(runs, w.page, kPrefixRow)};
      });
    }
    {
      const auto& t = sp.time;
      Seq q;
      q.fo = ExactStream(t.lows, t.highs, t.values, m, bins);
      DeltaRanges(t, sp.times.dg, p.delta_lows, p.delta_highs);
      q.de = ExactStream(p.delta_lows, p.delta_highs, t.deltas, m, bins);
      q.gcd = sp.times.g > 1;
      q.fo_head = sp.times.ForHead();
      q.de_head = 1 + VarintBytes(day) + VarintBytes(sp.times.dg);
      add([&](const Weights& w) { return BestValues(q, w).est; });
    }
    out.push_back({.kind = Kind::Split,
                   .frame = static_cast<uint8_t>(sp.index + 1),
                   .est = total});
  }
}

size_t EnsureIds(AutoScratch& s, AutoProfile& p) {
  if (p.ids_ready) {
    return p.dict_size;
  }
  if (p.estimate < 0) {
    p.estimate = DistinctEstimate(Heads(s, p), s);
  }
  EnsureRuns(s, p);
  bool sorted = false;
  const auto distinct = BuildIds(p.b, p.size, p.estimate, s, p, sorted);
  if (!sorted) {
    SortIds(s, p);
  }
  p.counts.assign(distinct, 0);
  p.run_counts.assign(distinct, 0);
  for (size_t r = 0; r < p.ids.size(); ++r) {
    p.counts[p.ids[r]] += static_cast<uint32_t>(s.lengths[r]);
    ++p.run_counts[p.ids[r]];
  }
  p.ids_ready = true;
  p.dict_size = distinct;
  return distinct;
}

struct DebugClock {
  uint64_t profile = 0;
  uint64_t decide = 0;
  uint64_t encode = 0;
  uint64_t ids = 0;
  uint64_t walk = 0;
  uint64_t dict = 0;
  ~DebugClock() {
    if (std::getenv("SDB_DEBUG_INTS_CLOCK")) {
      std::fprintf(
        stderr,
        "clock profile=%.1fms decide=%.1fms encode=%.1fms ids=%.1fms "
        "walk=%.1fms dict=%.1fms\n",
        static_cast<double>(profile) / 3e6, static_cast<double>(decide) / 3e6,
        static_cast<double>(encode) / 3e6, static_cast<double>(ids) / 3e6,
        static_cast<double>(walk) / 3e6, static_cast<double>(dict) / 3e6);
    }
  }
};
DebugClock gDebugClock;

Candidates Decide(std::span<const int64_t> w, const AutoParams& params,
                  AutoScratch& s, AutoProfile& p);

constexpr size_t kSampleMini = 1024;
constexpr size_t kSampleStride = 8;
constexpr size_t kSampleMin = 4 * kSampleStride * kSampleMini;
constexpr double kSampleSlack = 1.0;

bool Coded(Kind kind) noexcept {
  return kind == Kind::Dict || kind == Kind::DictFreq || kind == Kind::Local ||
         kind == Kind::Lookback;
}

bool CodedMayWin(std::span<const int64_t> w, const AutoParams& params,
                 AutoScratch& s) {
  if (w.size() < kSampleMin) {
    return true;
  }
  if (!s.sample) {
    s.sample = std::make_unique<AutoScratch>();
  }
  auto& values = s.sample_values;
  values.clear();
  for (size_t i = 0; i < w.size(); i += kSampleStride * kSampleMini) {
    const auto take = std::min(kSampleMini, w.size() - i);
    values.insert(values.end(), w.begin() + static_cast<ptrdiff_t>(i),
                  w.begin() + static_cast<ptrdiff_t>(i + take));
  }
  auto& sub = *s.sample;
  auto& p = ProfileOf(sub);
  Profile(values, params, sub, p);
  auto coded = kInf;
  auto plain = kInf;
  for (const auto& x : Decide(values, params, sub, p)) {
    auto& best = Coded(x.kind) ? coded : plain;
    best = std::min(best, x.cost);
  }
  return coded <= plain * kSampleSlack;
}

Candidates Decide(std::span<const int64_t> w, const AutoParams& params,
                  AutoScratch& s, AutoProfile& p) {
  Candidates c;
  const auto& b = p.b;
  const auto m = w.size();
  const auto n = static_cast<double>(m);
  bool small = false;
  bool dict = false;
  size_t distinct = 0;
  const auto t0 = __rdtsc();
  if (m != 0) {
    p.estimate = DistinctEstimate(Heads(s, p), s);
    small = p.estimate <= kHashedDict;
    dict = p.estimate <= kDictExact && p.estimate <= n / 2;
    if (dict && b.bins) {
      distinct = EnsureIds(s, p);
    }
  }
  gDebugClock.ids += __rdtsc() - t0;
  auto best = kInf;
  const auto add = [&](const Candidate& x) {
    c.push_back(x);
    c.back().cost = params.Cost(x.est, n);
    best = std::min(best, c.back().cost);
  };
  const auto may_win = [&](double bytes, double ns) {
    return params.Cost({bytes, ns, 0}, n) < best;
  };
  const auto value = [&](size_t i) { return b.Scaled(s.dict[i]); };
  {
    const auto& vs = p.values;
    Seq q;
    q.fo = ExactStream(vs.lows, vs.highs, vs.values, m, b.bins);
    if (distinct != 0 && b.bins) {
      q.fo.bins =
        ValueBins(distinct, value, [&](size_t i) { return p.counts[i]; }, m, 1);
    }
    if (m > 1) {
      q.linear = DeltaRanges(vs, b.dg, p.delta_lows, p.delta_highs);
      q.de = ExactStream(p.delta_lows, p.delta_highs, vs.deltas, m, b.bins);
    } else {
      q.de = Trivial(0);
    }
    q.gcd = b.g > 1;
    q.fo_head = b.ForHead();
    q.de_head = 1 + VarintBytes(m == 0 ? 0 : static_cast<uint64_t>(w[0])) +
                VarintBytes(b.dg);
    for (const auto page : params.pages) {
      const Weights w{params.lambda, params.mu, page, params.direct,
                      params.plain};
      const auto f = BestLeaf(q.fo, w, true);
      add({.kind = Kind::For,
           .first = f.leaf,
           .second = f.leaf,
           .page = page,
           .est = {q.fo_head + f.bytes, f.ns + (q.gcd ? kGcdRow * n : 0),
                   f.access},
           .first_width = f.width});
      const auto d = BestLeaf(q.de, w, q.linear);
      if (params.direct && !(page == 0 && q.linear)) {
        continue;
      }
      add(
        {.kind = Kind::Delta,
         .first = d.leaf,
         .second = d.leaf,
         .page = page,
         .est = {q.de_head + 1 + d.bytes + Steps(n, page), d.ns + kDeltaRow * n,
                 d.access + (q.linear ? 0 : PerAccess(n, page, kPrefixRow))},
         .first_width = d.width});
    }
  }
  const auto settle = [&](size_t from) {
    for (auto i = from; i < c.size(); ++i) {
      c[i].cost = params.Cost(c[i].est, n);
      best = std::min(best, c[i].cost);
    }
  };
  if (m != 0) {
    const auto from = c.size();
    EstimateFrame(m, b, params, p, c);
    EstimateSplit(m, params, p, c);
    settle(from);
  }
  const auto runs = static_cast<double>(p.run_count);
  const bool rle = p.run_count * kRunShareOf < m * kRunShare &&
                   may_win(0, kRleRow * n + kRleRun * runs);
  if (rle) {
    const auto lengths = p.lengths.Finish();
    Seq q;
    q.fo = p.heads.Finish();
    if (distinct != 0 && b.bins) {
      q.fo.bins = ValueBins(
        distinct, value, [&](size_t i) { return p.run_counts[i]; }, p.run_count,
        1);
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
      add({.kind = Kind::Rle,
           .first = v.leaf.leaf,
           .second = l.leaf,
           .values = v.mode,
           .page = page,
           .est = {2 + VarintBytes(p.run_count) + v.est.bytes + l.bytes +
                     Steps(runs, page),
                   v.est.ns + l.ns + kRleRow * n + kRleRun * runs,
                   v.est.access + l.access + PerAccess(runs, page, kPrefixRow)},
           .first_width = v.leaf.width,
           .second_width = l.width});
    }
  }
  LeafPick dl;
  bool sampled = false;
  bool coded = true;
  const auto coded_may_win = [&] {
    if (!sampled) {
      sampled = true;
      coded = b.bins || CodedMayWin(w, params, s);
    }
    return coded;
  };
  dict = dict && may_win(0, (kDictRow + kBpLatent) * n) && coded_may_win();
  if (dict) {
    EnsureIds(s, p);
    const auto from = c.size();
    const auto t2 = __rdtsc();
    dl = EstimateDict(m, b, params, s, p, c);
    gDebugClock.dict += __rdtsc() - t2;
    settle(from);
  }
  const bool local = dict && small &&
                     m >= 4 * (size_t{1} << kLocalLogs.back()) &&
                     may_win(0, (kLocalRow + kBpLatent) * n);
  const auto literals = std::min(p.estimate, runs);
  const auto literal_bytes =
    literals * static_cast<double>(std::bit_width(b.Exact(b.span))) / 8;
  const auto pointer_bytes = params.plain ? (n - literals) / 8 : 0;
  const bool lookback =
    m != 0 && !params.direct && p.estimate < kLookbackHeads * runs &&
    may_win(literal_bytes + pointer_bytes, (kLookbackRow + kBpLatent) * n) &&
    coded_may_win();
  if (local || lookback) {
    EnsureIds(s, p);
    const auto levels = LevelsOf(params, m);
    const auto t1 = __rdtsc();
    const auto walk = [&]<bool kFine>() {
      if (!local) {
        WalkRuns<true, false, kFine>(b, m, levels, s, p);
      } else if (!lookback) {
        WalkRuns<false, true, kFine>(b, m, levels, s, p);
      } else {
        WalkRuns<true, true, kFine>(b, m, levels, s, p);
      }
    };
    if (b.bins) {
      walk.template operator()<true>();
    } else {
      walk.template operator()<false>();
    }
    gDebugClock.walk += __rdtsc() - t1;
    const auto from = c.size();
    if (local) {
      EstimateLocal(m, b, params, s, p, dl, c);
    }
    if (lookback) {
      EstimateLookback(m, b, params, levels, p, c);
    }
    settle(from);
  }
  absl::c_stable_sort(
    c, [](const Candidate& a, const Candidate& b) { return a.cost < b.cost; });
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
  auto& p = ProfileOf(scratch);
  const auto t0 = __rdtsc();
  Profile(values, params, scratch, p);
  const auto t1 = __rdtsc();
  auto c = Decide(values, params, scratch, p);
  gDebugClock.profile += t1 - t0;
  gDebugClock.decide += __rdtsc() - t1;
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
  auto& p = ProfileOf(scratch);
  auto& best = p.blocks[0];
  best.bytes.clear();
  best.parts.clear();
  if (!c.empty()) {
    if (p.data != values.data() || p.size != values.size()) {
      Profile(values, params, scratch, p);
    }
    size_t pick = 0;
    if (const char* force = std::getenv("SDB_DEBUG_FORCE_KIND")) {
      for (size_t i = 0; i < c.size(); ++i) {
        if (KindName(c[i].kind) == force) {
          pick = i;
          break;
        }
      }
    }
    const auto& x = c[pick];
    const bool coded = x.kind == Kind::Dict || x.kind == Kind::DictFreq ||
                       x.kind == Kind::Local || x.kind == Kind::Lookback;
    if (coded) {
      EnsureIds(scratch, p);
    } else if (x.kind == Kind::Rle) {
      EnsureRuns(scratch, p);
    }
    const Plan plan{.first = {&x.first, 1},
                    .second = {&x.second, 1},
                    .values = x.values,
                    .sampled = true,
                    .page = x.page,
                    .frame = x.frame,
                    .params = &params,
                    .scratch = &scratch,
                    .basics = &p.b,
                    .runs = scratch.runs,
                    .lengths = scratch.lengths,
                    .starts = scratch.rows,
                    .dict = coded ? std::span<const int64_t>{scratch.dict}
                                  : std::span<const int64_t>{},
                    .ids = coded ? std::span<const uint32_t>{p.ids}
                                 : std::span<const uint32_t>{},
                    .counts = coded ? std::span<const uint32_t>{p.counts}
                                    : std::span<const uint32_t>{},
                    .first_width = x.first_width,
                    .second_width = x.second_width};
    const auto t2 = __rdtsc();
    EncodeBlock(x.kind, values, plan, best);
    gDebugClock.encode += __rdtsc() - t2;
    if (std::getenv("SDB_DEBUG_INTS") && values.size() > 100000) {
      for (size_t i = 0; i < c.size(); ++i) {
        std::fprintf(stderr,
                     "cand %zu kind=%s first=%s second=%s page=%u frame=%u "
                     "bytes=%.0f ns=%.0f cost=%.0f\n",
                     i, std::string{KindName(c[i].kind)}.c_str(),
                     std::string{LeafName(c[i].first)}.c_str(),
                     std::string{LeafName(c[i].second)}.c_str(), c[i].page,
                     unsigned{c[i].frame}, c[i].est.bytes, c[i].est.ns,
                     c[i].cost);
      }
      std::fprintf(stderr,
                   "chosen %s actual=%zu distinct=%.0f runs=%zu rows=%zu\n",
                   best.Name().c_str(), best.bytes.size(), p.estimate,
                   scratch.runs.size(), values.size());
    }
  }
  out += best.bytes;
  if (choice != nullptr) {
    const auto page = c.empty() ? 0 : c[0].page;
    choice->name = best.Name();
    if (page != 0 && values.size() > page) {
      choice->name += "/p" + std::to_string(page);
    }
    choice->estimate = c.empty() ? AutoEstimate{} : c[0].est;
    choice->actual = static_cast<double>(best.bytes.size());
    choice->runner_up = false;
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
