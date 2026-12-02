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
#include <absl/container/flat_hash_set.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <string>
#include <vector>

#include "iresearch/formats/column/codecs/preset/preset.hpp"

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
constexpr unsigned kProbeBits = 11;
constexpr uint64_t kDirectSpan = 4;

unsigned RecentBits(size_t values, unsigned cap) noexcept {
  return static_cast<unsigned>(std::clamp(
    static_cast<int>(std::bit_width(values)) - 2, 4, static_cast<int>(cap)));
}

class Recent {
 public:
  explicit Recent(unsigned bits) : _bits{bits}, _buckets(size_t{1} << bits) {}

  void NextEpoch() noexcept { ++_epoch; }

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
  unsigned _bits;
  uint32_t _epoch = 1;
  std::vector<Bucket> _buckets;
};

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
    if (std::ranges::all_of(
          parts, [&](const auto& part) { return part == parts[0]; })) {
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

uint64_t ScaleOf(std::span<const int64_t> values, uint64_t base) {
  uint64_t gcd = 0;
  for (const auto v : values) {
    gcd = std::gcd(gcd, static_cast<uint64_t>(v) - base);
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
    values.empty() ? int64_t{0} : *std::ranges::min_element(values));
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
  for (size_t i = 1; i < n; ++i) {
    latents[i] =
      ZigZag(static_cast<int64_t>(static_cast<uint64_t>(values[i]) -
                                  static_cast<uint64_t>(values[i - 1])) /
             static_cast<int64_t>(gcd));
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
    values.empty() ? int64_t{0} : *std::ranges::min_element(values));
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
  std::vector<int64_t> runs;
  std::vector<uint64_t> lengths;
  for (size_t i = 0; i < values.size();) {
    auto j = i + 1;
    while (j < values.size() && values[j] == values[i]) {
      ++j;
    }
    runs.push_back(values[i]);
    lengths.push_back(j - i - 1);
    i = j;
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
  b.parts.push_back(
    PutValues(runs, plan.first, plan.values, plan.sampled, page, b.bytes));
  b.parts.emplace_back(
    LeafName(PutLatents(lengths, plan.second, plan.sampled, page, b.bytes)));
}

uint64_t Span(std::span<const int64_t> values) {
  if (values.empty()) {
    return 0;
  }
  const auto [lo, hi] = std::ranges::minmax(values);
  return static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo);
}

void DictCodes(std::span<const int64_t> values, std::vector<int64_t>& dict,
               std::vector<uint64_t>& codes) {
  const auto n = values.size();
  codes.resize(n);
  dict.clear();
  if (n == 0) {
    return;
  }
  const auto lo = *std::ranges::min_element(values);
  if (Span(values) < kDirectSpan * n) {
    std::vector<uint32_t> table(Span(values) + 1, 0);
    for (size_t i = 0; i < n; ++i) {
      if (i == 0 || values[i] != values[i - 1]) {
        auto& slot =
          table[static_cast<uint64_t>(values[i]) - static_cast<uint64_t>(lo)];
        if (slot == 0) {
          slot = 1;
          dict.push_back(values[i]);
        }
      }
    }
    std::ranges::sort(dict);
    for (size_t c = 0; c < dict.size(); ++c) {
      table[static_cast<uint64_t>(dict[c]) - static_cast<uint64_t>(lo)] =
        static_cast<uint32_t>(c);
    }
    for (size_t i = 0; i < n; ++i) {
      codes[i] =
        table[static_cast<uint64_t>(values[i]) - static_cast<uint64_t>(lo)];
    }
    return;
  }
  absl::flat_hash_map<int64_t, uint64_t> index;
  for (size_t i = 0; i < n; ++i) {
    if (i == 0 || values[i] != values[i - 1]) {
      index.try_emplace(values[i], 0);
    }
  }
  dict.reserve(index.size());
  for (const auto& entry : index) {
    dict.push_back(entry.first);
  }
  std::ranges::sort(dict);
  for (size_t i = 0; i < dict.size(); ++i) {
    index[dict[i]] = i;
  }
  for (size_t i = 0; i < n; ++i) {
    codes[i] = i != 0 && values[i] == values[i - 1]
                 ? codes[i - 1]
                 : index.find(values[i])->second;
  }
}

void PutDict(std::span<const int64_t> values, const Plan& plan, Block& b) {
  std::vector<int64_t> dict;
  std::vector<uint64_t> codes;
  DictCodes(values, dict, codes);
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
  DictCodes(values, dict, codes);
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
              std::vector<uint64_t>& codes) {
  DictCodes(values, dict, codes);
  std::vector<uint32_t> count(dict.size(), 0);
  for (const auto c : codes) {
    ++count[c];
  }
  std::vector<uint32_t> order(dict.size());
  std::iota(order.begin(), order.end(), 0);
  std::ranges::stable_sort(
    order, [&](uint32_t a, uint32_t b) { return count[a] > count[b]; });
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
  FreqDict(values, dict, codes);
  const auto base = dict.empty() ? 0 : *std::ranges::min_element(dict);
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
  Recent recent{RecentBits(n, kRecentBits)};
  std::vector<uint64_t> distances(n);
  std::vector<int64_t> literals;
  std::vector<uint64_t> counts(log == 0 ? 0 : PageCount(n, page) - 1);
  const auto shift = log == 0 ? 0 : std::countr_zero(page);
  for (uint64_t i = 0; i < n; ++i) {
    const auto start = log == 0 ? 0 : i >> shift << shift;
    const auto last = recent.Swap(values[i], static_cast<uint32_t>(i));
    if (last != Recent::kMissing && last >= start && i - last <= kWindow) {
      distances[i] = i - last;
    } else {
      literals.push_back(values[i]);
      if (log != 0 && (i >> shift) < counts.size()) {
        ++counts[i >> shift];
      }
    }
  }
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

Block EncodeBlock(Kind kind, std::span<const int64_t> values,
                  const Plan& plan) {
  Block b{.kind = kind};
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
  return b;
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
constexpr double kDictRow = 0.13;
constexpr double kLookbackRow = 0.87;
constexpr size_t kSampleSize = 1024;
constexpr size_t kMini = 1024;
constexpr size_t kProbes = 4;
constexpr size_t kProbe = 4096;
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
constexpr double kTrialGap = 0.25;
static size_t EnvSize(const char* name, size_t fallback) {
  const char* v = std::getenv(name);
  return v == nullptr ? fallback : static_cast<size_t>(std::atoll(v));
}
static const size_t kEstimateChunks = EnvSize("SDB_EST_CHUNKS", 8);
static const size_t kEstimateChunk = EnvSize("SDB_EST_CHUNK", 2048);
static const bool kMemoRelaxed = EnvSize("SDB_MEMO_RELAXED", 0) != 0;
constexpr bool kEstimateSampled = true;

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

std::span<uint64_t> Fill(std::vector<uint64_t>& v, size_t n) {
  if (v.size() < n) {
    v.resize(n);
  }
  return {v.data(), n};
}

BinsEstimate SampledBins(std::span<uint64_t> sample, uint64_t count,
                         std::span<const uint64_t> lows,
                         std::span<const uint64_t> highs) {
  uint64_t outliers = 0;
  auto lo = std::numeric_limits<uint64_t>::max();
  uint64_t hi = 0;
  for (size_t m = 0; m < lows.size(); ++m) {
    outliers += lows[m] < highs[m];
    lo = std::min(lo, lows[m]);
    hi = std::max(hi, highs[m]);
  }
  return EstimateBins(
    sample, count, outliers,
    lo > hi ? 0 : static_cast<unsigned>(std::bit_width(hi - lo)));
}

using Histogram = std::array<uint64_t, 65>;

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

double PackedBytes(std::span<const uint64_t> v, AutoScratch& s) {
  const auto chunks = (v.size() + kMini - 1) / kMini;
  const auto lows = Fill(s.lows, chunks);
  const auto highs = Fill(s.highs, chunks);
  for (size_t c = 0; c < chunks; ++c) {
    const auto [lo, hi] = std::ranges::minmax(
      v.subspan(c * kMini, std::min(kMini, v.size() - c * kMini)));
    lows[c] = lo;
    highs[c] = hi;
  }
  return 1 + static_cast<double>(BitpackSize(lows, highs, v.size()));
}

Stream Trivial(double count) {
  Stream s;
  s.count = count;
  s.bp = static_cast<double>(BitpackSize({}, {}, 0));
  s.patched = s.bp + kPatchHeadBytes;
  s.bins.huf = s.bins.fse = s.bp;
  return s;
}

Stream EstimateLatents(std::span<const uint64_t> l, AutoScratch& s) {
  if (l.empty()) {
    return Trivial(0);
  }
  Stream out;
  out.count = static_cast<double>(l.size());
  const auto minis = (l.size() + kMini - 1) / kMini;
  const auto lows = Fill(s.lows, minis);
  const auto highs = Fill(s.highs, minis);
  double bits = 0;
  for (size_t m = 0; m < minis; ++m) {
    const auto part =
      l.subspan(m * kMini, std::min(kMini, l.size() - m * kMini));
    const auto [lo, hi] = std::ranges::minmax(part);
    lows[m] = lo;
    highs[m] = hi;
    bits += static_cast<double>(part.size()) * std::bit_width(hi - lo);
  }
  out.bp = static_cast<double>(BitpackSize(lows, highs, l.size()));
  out.width = bits / out.count;
  {
    const auto min = *std::ranges::min_element(lows);
    Histogram hist{};
    for (const auto v : l) {
      ++hist[std::bit_width(v - min)];
    }
    FitPatched(hist, out);
  }
  const auto k = std::min(l.size(), kSampleSize);
  const auto step = l.size() / k;
  const auto sample = Fill(s.sample, k);
  for (size_t i = 0; i < k; ++i) {
    sample[i] = l[SampleAt(i, step)];
  }
  out.bins = SampledBins(sample, l.size(), lows, highs);
  return out;
}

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

Seq EstimateSeq(std::span<const int64_t> w, AutoScratch& s) {
  Seq q;
  const auto m = w.size();
  if (m == 0) {
    q.fo = q.de = Trivial(0);
    return q;
  }
  const auto [mn, mx] = std::ranges::minmax(w);
  const auto base = static_cast<uint64_t>(mn);
  const auto g = ScaleOf(w, base);
  q.gcd = g > 1;
  q.fo_head = 1 + VarintBytes(base) + VarintBytes(g);
  const auto dg = static_cast<uint64_t>(mx) - base < kDeltaGcdSpan ? g : 1;
  q.de_head = 1 + VarintBytes(static_cast<uint64_t>(w[0])) + VarintBytes(dg);
  const auto minis = (m + kMini - 1) / kMini;
  auto lows = Fill(s.lows, minis);
  auto highs = Fill(s.highs, minis);
  double bits = 0;
  for (size_t mb = 0; mb < minis; ++mb) {
    const auto part = w.subspan(mb * kMini, std::min(kMini, m - mb * kMini));
    const auto [lo, hi] = std::ranges::minmax(part);
    lows[mb] = (static_cast<uint64_t>(lo) - base) / g;
    highs[mb] = (static_cast<uint64_t>(hi) - base) / g;
    bits +=
      static_cast<double>(part.size()) * std::bit_width(highs[mb] - lows[mb]);
  }
  q.fo.count = static_cast<double>(m);
  q.fo.bp = static_cast<double>(BitpackSize(lows, highs, m));
  q.fo.width = bits / q.fo.count;
  const auto scaled = [&](int64_t v) {
    const auto x = static_cast<uint64_t>(v) - base;
    return g == 1 ? x : x / g;
  };
  {
    Histogram hist{};
    for (const auto v : w) {
      ++hist[std::bit_width(scaled(v))];
    }
    FitPatched(hist, q.fo);
  }
  const auto k = std::min(m, kSampleSize);
  auto sample = Fill(s.sample, k);
  for (size_t i = 0; i < k; ++i) {
    sample[i] = scaled(w[SampleAt(i, m / k)]);
  }
  q.fo.bins = SampledBins(sample, m, lows.first(minis), highs.first(minis));
  const auto d = m - 1;
  if (d == 0) {
    q.de = Trivial(0);
    return q;
  }
  const auto delta = [&](size_t j) {
    const auto d = static_cast<int64_t>(static_cast<uint64_t>(w[j + 1]) -
                                        static_cast<uint64_t>(w[j]));
    return ZigZag(dg == 1 ? d : d / static_cast<int64_t>(dg));
  };
  const auto dminis = (d + kMini - 1) / kMini;
  lows = Fill(s.lows, dminis);
  highs = Fill(s.highs, dminis);
  bits = 0;
  Histogram dhist{};
  for (size_t mb = 0; mb < dminis; ++mb) {
    const auto begin = mb * kMini;
    const auto end = std::min(d, begin + kMini);
    auto lo = std::numeric_limits<uint64_t>::max();
    uint64_t hi = 0;
    for (size_t j = begin; j < end; ++j) {
      const auto z = delta(j);
      lo = std::min(lo, z);
      hi = std::max(hi, z);
      ++dhist[std::bit_width(z)];
    }
    lows[mb] = lo;
    highs[mb] = hi;
    bits += static_cast<double>(end - begin) * std::bit_width(hi - lo);
  }
  q.de.count = static_cast<double>(d);
  q.de.bp = static_cast<double>(BitpackSize(lows, highs, d));
  q.de.width = bits / q.de.count;
  q.linear = std::all_of(lows.begin(), lows.begin() + dminis,
                         [&](uint64_t lo) { return lo == lows[0]; }) &&
             std::equal(lows.begin(), lows.begin() + dminis, highs.begin());
  FitPatched(dhist, q.de);
  const auto dk = std::min(d, kSampleSize);
  sample = Fill(s.sample, dk);
  for (size_t i = 0; i < dk; ++i) {
    sample[i] = delta(SampleAt(i, d / dk));
  }
  q.de.bins = SampledBins(sample, d, lows.first(dminis), highs.first(dminis));
  return q;
}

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
  constexpr size_t kBits = size_t{1} << kBitmapBits;
  auto& bitmap = s.bitmap;
  bitmap.assign(kBits / 64, 0);
  for (const auto v : values) {
    const auto h =
      (static_cast<uint64_t>(v) * 0x9E3779B97F4A7C15ULL) >> (64 - kBitmapBits);
    bitmap[h >> 6] |= uint64_t{1} << (h & 63);
  }
  size_t ones = 0;
  for (const auto word : bitmap) {
    ones += static_cast<size_t>(std::popcount(word));
  }
  if (ones >= kBits) {
    return static_cast<double>(values.size());
  }
  const auto m = static_cast<double>(kBits);
  return -m * std::log(static_cast<double>(kBits - ones) / m);
}

void EstimateDict(std::span<const int64_t> values, const AutoParams& params,
                  AutoScratch& s, Candidates& out) {
  const auto n = static_cast<double>(values.size());
  const auto distinct = DistinctEstimate(s.runs, s);
  if (distinct > kDictExact || distinct > n / 2) {
    return;
  }
  auto& dict = s.dict;
  dict.clear();
  const auto span = Span(s.runs);
  if (span < kDirectSpan * values.size()) {
    const auto lo = static_cast<uint64_t>(*std::ranges::min_element(s.runs));
    auto& present = s.bitmap;
    present.assign(span / 64 + 1, 0);
    for (const auto v : s.runs) {
      const auto at = static_cast<uint64_t>(v) - lo;
      present[at >> 6] |= uint64_t{1} << (at & 63);
    }
    for (size_t w = 0; w < present.size(); ++w) {
      for (auto word = present[w]; word != 0; word &= word - 1) {
        dict.push_back(static_cast<int64_t>(
          lo + w * 64 + static_cast<uint64_t>(std::countr_zero(word))));
      }
    }
  } else {
    absl::flat_hash_set<int64_t> seen;
    seen.reserve(static_cast<size_t>(distinct * 1.25) + 16);
    for (const auto v : s.runs) {
      seen.insert(v);
    }
    dict.assign(seen.begin(), seen.end());
    std::ranges::sort(dict);
  }
  const auto d = dict.size();
  auto& deltas = s.lengths;
  deltas.resize(d - 1);
  for (size_t i = 1; i < d; ++i) {
    deltas[i - 1] =
      static_cast<uint64_t>(dict[i]) - static_cast<uint64_t>(dict[i - 1]);
  }
  const auto dict_stream = EstimateLatents(deltas, s);
  const auto rank = [&](int64_t v) {
    return static_cast<uint64_t>(std::ranges::lower_bound(dict, v) -
                                 dict.begin());
  };
  Stream codes;
  codes.count = n;
  const auto minis = (values.size() + kMini - 1) / kMini;
  const auto lows = Fill(s.lows, minis);
  const auto highs = Fill(s.highs, minis);
  double bits = 0;
  for (size_t m = 0; m < minis; ++m) {
    const auto part =
      values.subspan(m * kMini, std::min(kMini, values.size() - m * kMini));
    const auto [lo, hi] = std::ranges::minmax(part);
    lows[m] = rank(lo);
    highs[m] = rank(hi);
    bits +=
      static_cast<double>(part.size()) * std::bit_width(highs[m] - lows[m]);
  }
  codes.bp = static_cast<double>(BitpackSize(lows, highs, values.size()));
  codes.width = bits / n;
  const auto k = std::min(values.size(), kSampleSize);
  const auto sample = Fill(s.sample, k);
  for (size_t i = 0; i < k; ++i) {
    sample[i] = rank(values[SampleAt(i, values.size() / k)]);
  }
  codes.bins = SampledBins(sample, values.size(), lows, highs);
  const auto dd = static_cast<double>(d);
  for (const auto page : params.pages) {
    const Weights w{params.lambda, params.mu, page, params.direct,
                    params.plain};
    const auto dl = BestLeaf(
      dict_stream, {params.lambda, params.mu, 0, params.direct, params.plain},
      false);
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
  std::vector<uint32_t> counts(d, 0);
  for (size_t i = 0; i < k; ++i) {
    ++counts[sample[i]];
  }
  std::vector<uint32_t> order(d);
  std::iota(order.begin(), order.end(), 0);
  std::ranges::stable_sort(
    order, [&](uint32_t a, uint32_t b) { return counts[a] > counts[b]; });
  std::vector<uint32_t> frank(d);
  for (uint32_t r = 0; r < d; ++r) {
    frank[order[r]] = r;
  }
  Stream fcodes = codes;
  {
    Histogram hist{};
    for (size_t i = 0; i < k; ++i) {
      ++hist[std::bit_width(uint64_t{frank[sample[i]]})];
    }
    const auto scale = n / static_cast<double>(k);
    for (auto& h : hist) {
      h = static_cast<uint64_t>(static_cast<double>(h) * scale + 0.5);
    }
    FitPatched(hist, fcodes);
  }
  std::vector<uint64_t> flat(d);
  for (uint32_t r = 0; r < d; ++r) {
    flat[r] =
      static_cast<uint64_t>(dict[order[r]]) - static_cast<uint64_t>(dict[0]);
  }
  const auto fdict = EstimateLatents(flat, s);
  for (const auto page : params.pages) {
    const Weights w{params.lambda, params.mu, page, params.direct,
                    params.plain};
    const auto dl = BestLeaf(
      fdict, {params.lambda, params.mu, 0, params.direct, params.plain}, false);
    const auto cl = BestLeaf(fcodes, w, true);
    out.push_back(
      {.kind = Kind::DictFreq,
       .first = dl.leaf,
       .second = cl.leaf,
       .page = page,
       .est = {1 + VarintBytes(d) +
                 VarintBytes(static_cast<uint64_t>(dict[0])) + dl.bytes +
                 cl.bytes,
               dl.ns + cl.ns + kDictRow * n, cl.access + dl.access}});
  }
  if (values.size() < 4 * (size_t{1} << kLocalLogs.back())) {
    return;
  }
  std::vector<int64_t> sorted;
  std::vector<uint64_t> codes_all;
  DictCodes(values, sorted, codes_all);
  std::vector<uint64_t> lists;
  std::vector<uint64_t> starts;
  std::vector<uint64_t> local;
  const auto dl =
    BestLeaf(dict_stream,
             {params.lambda, params.mu, 0, params.direct, params.plain}, false);
  for (const auto log : kLocalLogs) {
    LocalCodes(codes_all, sorted.size(), log, lists, starts, local);
    const auto side = 1 + VarintBytes(lists.size()) + PackedBytes(lists, s) +
                      PackedBytes(starts, s);
    const auto latents = EstimateLatents(local, s);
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
                               kBpLatent * static_cast<double>(lists.size()),
                             cl.access + dl.access + 2 * kBpDirect}});
    }
  }
}

void EstimateLookback(std::span<const int64_t> values, const AutoParams& params,
                      AutoScratch& s, Candidates& out) {
  const auto n = values.size();
  const auto window = std::min(kProbe, n);
  const auto windows = std::clamp<size_t>(n / kProbe, 1, kProbes);
  auto& distances = s.lengths;
  auto& rows = s.rows;
  distances.clear();
  rows.clear();
  Recent recent{RecentBits(window, kProbeBits)};
  for (size_t w = 0; w < windows; ++w) {
    const auto start = windows == 1 ? 0 : w * (n - window) / (windows - 1);
    recent.NextEpoch();
    for (size_t i = 0; i < window; ++i) {
      const auto last =
        recent.Swap(values[start + i], static_cast<uint32_t>(i));
      distances.push_back(last == Recent::kMissing ? 0 : i - last);
      rows.push_back(start + i);
    }
  }
  const auto probed = distances.size();
  auto& derived = s.derived;
  derived.resize(probed);
  const auto count = static_cast<double>(n);
  for (const auto page : params.pages) {
    const bool paged = page != 0 && n > page;
    s.literals.clear();
    for (size_t j = 0; j < probed; ++j) {
      const auto a = rows[j];
      const auto d = distances[j];
      const bool ok = d != 0 && (!paged || ((a - d) ^ a) < page);
      derived[j] = ok ? d : 0;
      if (!ok) {
        s.literals.push_back(values[a]);
      }
    }
    const auto share =
      static_cast<double>(s.literals.size()) / static_cast<double>(probed);
    if (share > 0.95) {
      continue;
    }
    double bits = 0;
    for (size_t at = 0; at < probed; at += window) {
      for (size_t m = 0; m < window; m += kMini) {
        const auto part =
          std::span{derived}.subspan(at + m, std::min(kMini, window - m));
        const auto [lo, hi] = std::ranges::minmax(part);
        bits += static_cast<double>(part.size()) * std::bit_width(hi - lo);
      }
    }
    const auto literals = std::max(1.0, share * count);
    Stream dist;
    dist.count = count;
    dist.width = bits / static_cast<double>(probed);
    dist.bp = count * dist.width / 8 + count / kMini * 2 + 24;
    const auto k = std::min(probed, kSampleSize);
    const auto sample = Fill(s.sample, k);
    for (size_t i = 0; i < k; ++i) {
      sample[i] = derived[SampleAt(i, probed / k)];
    }
    dist.bins = EstimateBins(sample, n);
    auto q = EstimateSeq(s.literals, s);
    q.Scale(literals / static_cast<double>(s.literals.size()));
    const Weights w{params.lambda, params.mu, page, params.direct,
                    params.plain};
    const auto v = BestValues(q, w);
    const auto dl = BestLeaf(dist, w, false);
    const auto literal_row =
      v.leaf.leaf == Leaf::Bitpack ? kBpUnpack : kHufRandom + kOffsets;
    out.push_back(
      {.kind = Kind::Lookback,
       .first = dl.leaf,
       .second = v.leaf.leaf,
       .values = v.mode,
       .page = page,
       .est = {2 + VarintBytes(static_cast<uint64_t>(literals)) + dl.bytes +
                 v.est.bytes + Steps(count, page),
               dl.ns + v.est.ns + kLookbackRow * count,
               dl.access +
                 PerAccess(count, page, kResolveRow + share * literal_row)}});
  }
}

void EstimateFrame(std::span<const int64_t> values, const AutoParams& params,
                   AutoScratch& s, Candidates& out) {
  const auto n = values.size();
  if (n < 4 * (size_t{1} << kFrameLogs.back())) {
    return;
  }
  const auto base = static_cast<uint64_t>(*std::ranges::min_element(values));
  const auto g = ScaleOf(values, base);
  const auto count = static_cast<double>(n);
  for (const auto log : kFrameLogs) {
    FrameLatents(values, log, base, g, s.rows, s.derived);
    const auto frames = s.rows.size();
    const auto head =
      1 + VarintBytes(base) + VarintBytes(g) + PackedBytes(s.rows, s);
    const auto latents = EstimateLatents(s.derived, s);
    for (const auto page : params.pages) {
      const Weights w{params.lambda, params.mu, page, params.direct,
                      params.plain};
      const auto l = BestLeaf(latents, w, true);
      out.push_back(
        {.kind = Kind::Frame,
         .first = l.leaf,
         .second = l.leaf,
         .page = page,
         .frame = log,
         .est = {head + l.bytes,
                 l.ns + kFrameRow * count + (g > 1 ? kGcdRow * count : 0) +
                   kBpLatent * static_cast<double>(frames),
                 l.access + kBpDirect}});
    }
  }
}

Candidates EstimateAll(std::span<const int64_t> values,
                       const AutoParams& params, AutoScratch& s);

void EstimateSplit(std::span<const int64_t> values, const AutoParams& params,
                   Candidates& out) {
  constexpr size_t kSamples = 2048;
  const auto n = values.size();
  if (n < 4 * kSamples || !params.split) {
    return;
  }
  auto whole = params;
  whole.split = false;
  const auto [mn, mx] = std::ranges::minmax(values);
  const auto span = static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
  std::vector<int64_t> days;
  std::vector<int64_t> times;
  for (size_t k = 0; k < kSplitModuli.size(); ++k) {
    const auto m = kSplitModuli[k];
    const auto day = static_cast<uint64_t>(m);
    if (span < 2 * day || span / day > n) {
      continue;
    }
    absl::flat_hash_map<int64_t, uint32_t> freq;
    uint32_t top = 0;
    for (size_t i = 0; i < kSamples; ++i) {
      const auto v = values[SampleAt(i, n / kSamples)];
      top = std::max(top, ++freq[v - FloorDiv(v, m) * m]);
    }
    if (top * 20 < kSamples && freq.size() * 4 > kSamples) {
      continue;
    }
    SplitParts(values, m, days, times);
    AutoScratch scratch;
    AutoEstimate total{3 + VarintBytes(day) + 2 * VarintBytes(n),
                       kSplitRow * static_cast<double>(n), 0};
    for (const auto* part : {&days, &times}) {
      const auto c =
        EstimateAll(*part, part == &days ? whole : params, scratch);
      const auto best = std::ranges::min_element(c, {}, &Candidate::cost);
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

Candidates EstimateAll(std::span<const int64_t> values,
                       const AutoParams& params, AutoScratch& s) {
  Candidates c;
  const auto n = static_cast<double>(values.size());
  bool linear = false;
  {
    const auto q = EstimateSeq(values, s);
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
    const auto m = values.size();
    s.runs.resize(m);
    s.lengths.resize(m);
    auto* run = s.runs.data();
    auto* length = s.lengths.data();
    size_t r = 0;
    for (size_t i = 0; i < m;) {
      auto j = i + 1;
      while (j < m && values[j] == values[i]) {
        ++j;
      }
      run[r] = values[i];
      length[r] = j - i - 1;
      ++r;
      i = j;
    }
    s.runs.resize(r);
    s.lengths.resize(r);
  }
  {
    const auto runs = static_cast<double>(s.runs.size());
    const auto lengths = EstimateLatents(s.lengths, s);
    const auto q = EstimateSeq(s.runs, s);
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
  EstimateDict(values, params, s, c);
  EstimateLookback(values, params, s, c);
  EstimateFrame(values, params, s, c);
  EstimateSplit(values, params, c);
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
      const auto it = std::ranges::lower_bound(sorted, value);
      if (it == sorted.end() || *it != value) {
        return 0;
      }
      const auto code = static_cast<uint64_t>(it - sorted.begin());
      const auto codes = Scratch(st.b, rows);
      DecodeLeaf(p, codes);
      return static_cast<uint64_t>(std::ranges::count(codes, code));
    }
    case Kind::DictFreq: {
      ++p;
      const auto size = GetVarint(p);
      const auto dict = Scratch(st.a, size);
      p = GetDictFreq(p, dict);
      const auto it = std::ranges::find(dict, probe);
      if (it == dict.end()) {
        return 0;
      }
      const auto code = static_cast<uint64_t>(it - dict.begin());
      const auto codes = Scratch(st.b, rows);
      DecodeLeaf(p, codes);
      return static_cast<uint64_t>(std::ranges::count(codes, code));
    }
    default: {
      const auto all = Scratch(st.c, rows);
      DecodeBlock(st, p, all);
      return static_cast<uint64_t>(std::ranges::count(all, probe));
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
    case Kind::Rle: {
      if (n == 0) {
        return;
      }
      auto k = _rle_page;
      auto j = _rle_run;
      auto end = _rle_end;
      if (_rle_row != begin) {
        k = PageFor(begin);
        const auto len = static_cast<size_t>(std::min<uint64_t>(
          _page, _items - static_cast<uint64_t>(k) * _page));
        const auto lengths = _codes.Prefix(k, len);
        end = _starts[k] + lengths[0] + 1;
        j = 0;
        while (j + 1 < len && end <= begin) {
          end += lengths[++j] + 1;
        }
      }
      size_t i = 0;
      while (true) {
        const auto len = static_cast<size_t>(std::min<uint64_t>(
          _page, _items - static_cast<uint64_t>(k) * _page));
        const auto lengths = _codes.Prefix(k, len);
        const auto values = _values.Values(k, len);
        while (true) {
          const auto take = std::min<uint64_t>(end - (begin + i), n - i);
          std::fill_n(bits + i, take, values[j]);
          i += take;
          if (i == n || j + 1 == len) {
            break;
          }
          end += lengths[++j] + 1;
        }
        if (i == n) {
          break;
        }
        ++k;
        j = 0;
        end = _starts[k] + _codes.Prefix(k, 1)[0] + 1;
      }
      _rle_row = begin + n;
      _rle_page = k;
      _rle_run = j;
      _rle_end = end;
      return;
    }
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
  _rle_row = UINT64_MAX;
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
    for (size_t i = 0; i < rows.size();) {
      const auto k = PageFor(rows[i]);
      const auto first = static_cast<uint64_t>(k) * _page;
      const auto len =
        static_cast<size_t>(std::min<uint64_t>(_page, _items - first));
      const auto lengths = _codes.Prefix(k, len);
      size_t j = 0;
      auto end = _starts[k] + lengths[0] + 1;
      for (; i < rows.size(); ++i) {
        while (end <= rows[i] && ++j < len) {
          end += lengths[j] + 1;
        }
        if (j >= len) {
          break;
        }
        out[i] = static_cast<int64_t>(_values.At(first + j));
      }
    }
    return;
  }
  if ((static_cast<Kind>(_kind) == Kind::For ||
       static_cast<Kind>(_kind) == Kind::Delta) &&
      _values.GatherSorted(rows, out)) {
    return;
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


struct IntsReport {
  std::atomic<uint64_t> calls{0}, rows{0}, hits{0}, sig{0}, size{0}, cap{0},
    fresh{0}, nomemo{0}, small{0}, est_ns{0}, trial_ns{0}, hit_ns{0};
  void Tick() {
    if (calls.fetch_add(1) % 8192 == 8191) {
      std::fprintf(stderr,
                   "INTS calls %lu rows %lu hits %lu sig %lu size %lu cap %lu "
                   "fresh %lu nomemo %lu small %lu est_ms %.0f trial_ms %.0f "
                   "hit_ms %.0f\n",
                   calls.load(), rows.load(), hits.load(), sig.load(),
                   size.load(), cap.load(), fresh.load(), nomemo.load(),
                   small.load(), est_ns.load() / 1e6, trial_ns.load() / 1e6,
                   hit_ns.load() / 1e6);
    }
  }
};
static IntsReport gIntsReport;

static uint64_t NowNs() {
  return static_cast<uint64_t>(
    std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::now().time_since_epoch())
      .count());
}

void EncodeIntsAuto(std::span<const int64_t> values, const AutoParams& params,
                    AutoScratch& scratch, std::string& out, AutoChoice* choice,
                    AutoMemo* memo) {
  constexpr uint32_t kMemoReuses = 15;
  static const double kMemoSlack =
    1.0 + static_cast<double>(EnvSize("SDB_MEMO_SLACK_PCT", 10)) / 100.0;
  uint8_t span_bits = 0;
  uint8_t run_bits = 0;
  gIntsReport.Tick();
  gIntsReport.rows += values.size();
  const auto t0 = NowNs();
  if (memo == nullptr) {
    ++gIntsReport.nomemo;
  } else if (!memo->valid) {
    ++gIntsReport.fresh;
  }
  if (memo != nullptr && !values.empty()) {
    const auto [mn, mx] = std::ranges::minmax(values);
    size_t runs = 1;
    for (size_t i = 1; i < values.size(); ++i) {
      runs += values[i] != values[i - 1];
    }
    span_bits = static_cast<uint8_t>(
      std::bit_width(static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn)));
    run_bits = static_cast<uint8_t>(kMemoRelaxed
                                      ? std::bit_width(values.size() / runs)
                                      : std::bit_width(runs));
    const auto near = [](uint8_t a, uint8_t b) {
      return (a > b ? a - b : b - a) <= (kMemoRelaxed ? 1 : 0);
    };
    const bool similar =
      near(memo->span_bits, span_bits) && near(memo->run_bits, run_bits);
    if (memo->valid && memo->reuses >= kMemoReuses) {
      ++gIntsReport.cap;
    } else if (memo->valid && !similar) {
      ++gIntsReport.sig;
    }
    if (memo->valid && memo->reuses < kMemoReuses && similar) {
      const auto first = static_cast<Leaf>(memo->first);
      const auto second = static_cast<Leaf>(memo->second);
      const Plan plan{.first = {&first, 1},
                      .second = {&second, 1},
                      .values = static_cast<Values>(memo->values),
                      .sampled = true,
                      .page = memo->page,
                      .frame = memo->frame,
                      .params = &params};
      auto block =
        EncodeBlock(static_cast<Kind>(memo->kind), values, plan);
      const auto per_row = static_cast<double>(block.bytes.size()) /
                           static_cast<double>(values.size());
      if (per_row > memo->bytes_per_row * kMemoSlack + 1.0 / 64) {
        ++gIntsReport.size;
      }
      if (per_row <= memo->bytes_per_row * kMemoSlack + 1.0 / 64) {
        out += block.bytes;
        ++gIntsReport.hits;
        gIntsReport.hit_ns += NowNs() - t0;
        ++memo->reuses;
        if (choice != nullptr) {
          choice->name = block.Name();
          choice->estimate = memo->est;
          choice->actual = static_cast<double>(block.bytes.size());
          choice->runner_up = false;
        }
        return;
      }
    }
  }
  Candidates c;
  const auto plan = std::ranges::find_if(scratch.plans, [&](const AutoPlan& p) {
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
  } else if (kEstimateSampled &&
             values.size() > kEstimateChunks * kEstimateChunk * 2) {
    auto& sample = scratch.sampled;
    sample.clear();
    const auto step = values.size() / kEstimateChunks;
    for (size_t k = 0; k < kEstimateChunks; ++k) {
      const auto from = values.begin() + static_cast<ptrdiff_t>(k * step);
      sample.insert(sample.end(), from,
                    from + static_cast<ptrdiff_t>(kEstimateChunk));
    }
    c = EstimateAll(sample, params, scratch);
    const auto scale = static_cast<double>(values.size()) /
                       static_cast<double>(sample.size());
    for (auto& x : c) {
      x.est.bytes *= scale;
      x.est.ns *= scale;
      x.cost = params.Cost(x.est, static_cast<double>(values.size()));
    }
    std::ranges::stable_sort(c, {}, &Candidate::cost);
  } else {
    ++gIntsReport.small;
    c = EstimateAll(values, params, scratch);
    std::ranges::stable_sort(c, {}, &Candidate::cost);
  }
  const auto t1 = NowNs();
  gIntsReport.est_ns += t1 - t0;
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
  Block best;
  auto best_cost = std::numeric_limits<double>::infinity();
  size_t which = 0;
  for (size_t t = 0; t < count; ++t) {
    const auto& x = c[trials[t]];
    const Plan plan{.first = {&x.first, 1},
                    .second = {&x.second, 1},
                    .values = x.values,
                    .sampled = true,
                    .page = x.page,
                    .frame = x.frame,
                    .params = &params};
    auto block = EncodeBlock(x.kind, values, plan);
    const auto cost = params.Cost(
      {static_cast<double>(block.bytes.size()), x.est.ns, x.est.access},
      static_cast<double>(values.size()));
    if (cost < best_cost) {
      best_cost = cost;
      best = std::move(block);
      which = trials[t];
    }
  }
  out += best.bytes;
  gIntsReport.trial_ns += NowNs() - t1;
  if (memo != nullptr && !c.empty() && !values.empty()) {
    const auto& x = c[which];
    *memo = {.valid = true,
             .kind = static_cast<uint8_t>(x.kind),
             .first = static_cast<uint8_t>(x.first),
             .second = static_cast<uint8_t>(x.second),
             .values = static_cast<uint8_t>(x.values),
             .frame = x.frame,
             .page = x.page,
             .est = x.est,
             .bytes_per_row = static_cast<double>(best.bytes.size()) /
                              static_cast<double>(values.size()),
             .reuses = 0,
             .span_bits = span_bits,
             .run_bits = run_bits};
  }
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
  auto c = EstimateAll(values, params, scratch);
  std::ranges::stable_sort(c, {}, &Candidate::cost);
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

}  // namespace codec_x
