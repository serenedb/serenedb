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
#include <cmath>
#include <duckdb/storage/compression/alp/alp_constants.hpp>
#include <functional>
#include <iresearch/utils/down_cast.hpp>
#include <limits>
#include <optional>
#include <string>
#include <vector>

#include "codec_x.h"

namespace codec_x {
namespace {

using AlpDouble = duckdb::AlpTypedConstants<double>;

enum class FKind : uint8_t {
  Bits,
  Alp,
  Mult,
  Dict,
};

constexpr std::array kFKinds{FKind::Bits, FKind::Alp, FKind::Mult, FKind::Dict};
constexpr size_t kVector = duckdb::AlpConstants::ALP_VECTOR_SIZE;
constexpr size_t kSampleVectors = duckdb::AlpConstants::RG_SAMPLES;
constexpr size_t kSamplesPerVector = duckdb::AlpConstants::SAMPLES_PER_VECTOR;
constexpr size_t kTopCombos = duckdb::AlpConstants::MAX_COMBINATIONS;
constexpr int kMaxExponent = AlpDouble::MAX_EXPONENT;
constexpr double kAlpLimit = duckdb::AlpConstants::ENCODING_UPPER_LIMIT;
constexpr size_t kMultSample = 512;
constexpr double kMultLimit = 0x1p62;
constexpr uint64_t kMagicBits =
  std::bit_cast<uint64_t>(AlpDouble::MAGIC_NUMBER);

std::string_view FKindName(FKind kind) {
  switch (kind) {
    case FKind::Bits:
      return "bits";
    case FKind::Alp:
      return "alp";
    case FKind::Mult:
      return "mult";
    case FKind::Dict:
      return "dict";
  }
  return "?";
}

int64_t Key(double x) noexcept {
  const auto s = std::bit_cast<int64_t>(x);
  return s ^ static_cast<int64_t>(static_cast<uint64_t>(s >> 63) >> 1);
}

double Unkey(int64_t k) noexcept {
  return std::bit_cast<double>(
    k ^ static_cast<int64_t>(static_cast<uint64_t>(k >> 63) >> 1));
}

int64_t KeyDiff(double x, double y) noexcept {
  return static_cast<int64_t>(static_cast<uint64_t>(Key(x)) -
                              static_cast<uint64_t>(Key(y)));
}

bool Same(double a, double b) noexcept {
  return std::bit_cast<uint64_t>(a) == std::bit_cast<uint64_t>(b);
}

std::span<int64_t> AsInts(std::span<double> out) {
  return {reinterpret_cast<int64_t*>(out.data()), out.size()};
}

struct FBlock {
  FKind kind = FKind::Bits;
  std::string bytes;
  std::string pick;
};

using Writer =
  std::function<std::string(std::span<const int64_t>, std::string*, bool)>;

std::vector<int64_t> Keys(std::span<const double> values) {
  std::vector<int64_t> keys(values.size());
  for (size_t i = 0; i < values.size(); ++i) {
    keys[i] = Key(values[i]);
  }
  return keys;
}

FBlock WriteBits(std::span<const int64_t> keys, const Writer& write) {
  FBlock b{.kind = FKind::Bits};
  b.bytes.push_back(static_cast<char>(FKind::Bits));
  b.bytes += write(keys, &b.pick, true);
  return b;
}

struct Combo {
  uint8_t e = 0;
  uint8_t f = 0;
  bool operator==(const Combo&) const = default;
};

double Fact(Combo c) noexcept {
  return static_cast<double>(duckdb::AlpConstants::FACT_ARR[c.f]);
}

double Frac(Combo c) noexcept { return AlpDouble::FRAC_ARR[c.e]; }

bool AlpExact(double x, Combo c, int64_t& v) noexcept {
  const auto scaled = x * AlpDouble::EXP_ARR[c.e] * AlpDouble::FRAC_ARR[c.f];
  if (!(std::abs(scaled) <= kAlpLimit)) {
    return false;
  }
  v = static_cast<int64_t>(scaled + AlpDouble::MAGIC_NUMBER -
                           AlpDouble::MAGIC_NUMBER);
  return Same(static_cast<double>(v) * Fact(c) * Frac(c), x);
}

uint64_t AlpCost(std::span<const double> sample, Combo c, bool penalize) {
  auto lo = std::numeric_limits<int64_t>::max();
  auto hi = std::numeric_limits<int64_t>::min();
  uint64_t exceptions = 0;
  for (const auto x : sample) {
    int64_t v;
    if (AlpExact(x, c, v)) {
      lo = std::min(lo, v);
      hi = std::max(hi, v);
    } else {
      ++exceptions;
    }
  }
  if (penalize && sample.size() - exceptions < 2) {
    return std::numeric_limits<uint64_t>::max();
  }
  const auto width =
    lo > hi
      ? 0
      : std::bit_width(static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo));
  return sample.size() * width + exceptions * (64 + 16);
}

void Sample(std::span<const double> vector, std::vector<double>& out) {
  out.clear();
  const auto step = std::max<size_t>(
    1, (vector.size() + kSamplesPerVector - 1) / kSamplesPerVector);
  for (size_t i = 0; i < vector.size(); i += step) {
    out.push_back(vector[i]);
  }
}

std::vector<Combo> TopCombos(std::span<const double> values) {
  const auto vectors = (values.size() + kVector - 1) / kVector;
  const auto stride = std::max<size_t>(1, vectors / kSampleVectors);
  std::array<std::array<uint32_t, kMaxExponent + 1>, kMaxExponent + 1> hits{};
  std::vector<double> sample;
  for (size_t v = 0; v < vectors; v += stride) {
    const auto begin = v * kVector;
    Sample(values.subspan(begin, std::min(kVector, values.size() - begin)),
           sample);
    Combo best{.e = kMaxExponent, .f = kMaxExponent};
    auto best_cost = std::numeric_limits<uint64_t>::max();
    for (int e = kMaxExponent; e >= 0; --e) {
      for (int f = e; f >= 0; --f) {
        const Combo c{.e = static_cast<uint8_t>(e),
                      .f = static_cast<uint8_t>(f)};
        const auto cost = AlpCost(sample, c, true);
        if (cost < best_cost) {
          best_cost = cost;
          best = c;
        }
      }
    }
    ++hits[best.e][best.f];
  }
  std::vector<std::pair<uint32_t, Combo>> ranked;
  for (int e = kMaxExponent; e >= 0; --e) {
    for (int f = e; f >= 0; --f) {
      if (hits[e][f] != 0) {
        ranked.push_back(
          {hits[e][f],
           {.e = static_cast<uint8_t>(e), .f = static_cast<uint8_t>(f)}});
      }
    }
  }
  std::ranges::stable_sort(
    ranked, [](const auto& a, const auto& b) { return a.first > b.first; });
  std::vector<Combo> top;
  for (size_t i = 0; i < std::min(kTopCombos, ranked.size()); ++i) {
    top.push_back(ranked[i].second);
  }
  return top;
}

Combo VectorCombo(std::span<const double> vector, std::span<const Combo> top,
                  std::vector<double>& sample) {
  if (top.size() == 1) {
    return top[0];
  }
  Sample(vector, sample);
  auto best = top[0];
  auto best_cost = std::numeric_limits<uint64_t>::max();
  unsigned worse = 0;
  for (const auto c : top) {
    const auto cost = AlpCost(sample, c, false);
    if (cost >= best_cost) {
      if (++worse == duckdb::AlpConstants::SAMPLING_EARLY_EXIT_THRESHOLD) {
        break;
      }
      continue;
    }
    best_cost = cost;
    best = c;
    worse = 0;
  }
  return best;
}

struct AlpParts {
  std::vector<Combo> top;
  std::vector<int64_t> ids;
  std::vector<int64_t> ints;
  std::vector<int64_t> positions;
  std::vector<int64_t> raws;
};

AlpParts MaterializeAlp(std::span<const double> values) {
  const auto n = values.size();
  AlpParts parts{.top = TopCombos(values)};
  const auto& top = parts.top;
  const auto vectors = (n + kVector - 1) / kVector;
  parts.ids.resize(vectors);
  parts.ints.resize(n);
  auto& ints = parts.ints;
  std::vector<double> sample;
  std::optional<int64_t> first;
  for (size_t v = 0; v < vectors; ++v) {
    const auto begin = v * kVector;
    const auto vector = values.subspan(begin, std::min(kVector, n - begin));
    const auto c = VectorCombo(vector, top, sample);
    parts.ids[v] = std::ranges::find(top, c) - top.begin();
    for (size_t i = 0; i < vector.size(); ++i) {
      int64_t encoded;
      if (AlpExact(vector[i], c, encoded)) {
        ints[begin + i] = encoded;
        if (!first) {
          first = encoded;
        }
      } else {
        parts.positions.push_back(static_cast<int64_t>(begin + i));
        parts.raws.push_back(Key(vector[i]));
      }
    }
  }
  for (const auto at : parts.positions) {
    ints[at] = at == 0 ? first.value_or(0) : ints[at - 1];
  }
  return parts;
}

FBlock WriteAlp(const AlpParts& parts, const Writer& write) {
  FBlock b{.kind = FKind::Alp};
  auto& out = b.bytes;
  out.push_back(static_cast<char>(FKind::Alp));
  out.push_back(static_cast<char>(parts.top.size()));
  for (const auto c : parts.top) {
    out.push_back(static_cast<char>(c.e));
    out.push_back(static_cast<char>(c.f));
  }
  if (parts.top.size() > 1) {
    out += write(parts.ids, nullptr, false);
  }
  out += write(parts.ints, &b.pick, true);
  PutVarint(out, parts.positions.size());
  if (!parts.positions.empty()) {
    out += write(parts.positions, nullptr, false);
    out += write(parts.raws, nullptr, true);
  }
  return b;
}

double PairGcd(double a, double b) {
  a = std::abs(a);
  b = std::abs(b);
  if (a < b) {
    std::swap(a, b);
  }
  const auto tolerance = a * 0x1p-36;
  for (int i = 0; i < 64 && b > tolerance; ++i) {
    auto r = std::fmod(a, b);
    r = std::min(r, b - r);
    a = b;
    b = r;
  }
  return a;
}

struct Base {
  double base = 1;
  double inv = 1;
};

void AddBases(double g, std::vector<Base>& out) {
  if (!(g > 0) || !std::isfinite(g)) {
    return;
  }
  out.push_back({g, 1 / g});
  const auto whole = std::nearbyint(g);
  if (whole >= 1 && std::abs(g - whole) <= 1e-9 * whole) {
    out.push_back({whole, 1 / whole});
  }
  const auto n = std::nearbyint(1 / g);
  if (n >= 1 && n <= 1e6 && std::abs(1 / g - n) <= 1e-6 * n) {
    out.push_back({1 / n, n});
  }
  const auto digits = static_cast<int>(std::ceil(-std::log10(g)));
  for (int d = digits - 1; d <= digits + 1; ++d) {
    if (d < 1 || d > 22) {
      continue;
    }
    const auto scale = AlpDouble::EXP_ARR[d];
    const auto m = std::nearbyint(g * scale);
    if (m >= 1 && m <= 10000 && std::abs(g * scale - m) <= 1e-6 * m) {
      out.push_back({m / scale, scale / m});
    }
  }
}

int64_t MultOf(double x, double inv) noexcept {
  const auto s = x * inv;
  return std::abs(s) < kMultLimit ? static_cast<int64_t>(std::nearbyint(s)) : 0;
}

uint64_t MultCost(std::span<const double> sample, Base c) {
  auto lo = std::numeric_limits<int64_t>::max();
  auto hi = std::numeric_limits<int64_t>::min();
  uint64_t adjust = 0;
  for (const auto x : sample) {
    const auto k = MultOf(x, c.inv);
    lo = std::min(lo, k);
    hi = std::max(hi, k);
    const auto d = KeyDiff(x, static_cast<double>(k) * c.base);
    if (d != 0) {
      adjust += 8 + std::bit_width(ZigZag(d));
    }
  }
  return sample.size() * std::bit_width(static_cast<uint64_t>(hi) -
                                        static_cast<uint64_t>(lo)) +
         adjust;
}

Base ChooseBase(std::span<const double> values) {
  std::vector<double> sample;
  const auto step = std::max<size_t>(1, values.size() / kMultSample);
  for (size_t j = 0; j < values.size() / step; ++j) {
    const auto x = values[SampleAt(j, step)];
    if (std::isfinite(x) && x != 0) {
      sample.push_back(x);
    }
  }
  std::vector<Base> bases{{}};
  std::vector<double> gcds;
  for (size_t i = 0; i + 1 < sample.size(); i += 2) {
    const auto g = PairGcd(sample[i], sample[i + 1]);
    if (g > 0 && std::isfinite(g)) {
      gcds.push_back(g);
    }
  }
  if (!gcds.empty()) {
    std::ranges::sort(gcds);
    auto mode = gcds[0];
    size_t longest = 0;
    for (size_t i = 0; i < gcds.size();) {
      auto j = i + 1;
      while (j < gcds.size() && gcds[j] <= gcds[i] * (1 + 1e-9)) {
        ++j;
      }
      if (j - i > longest) {
        longest = j - i;
        mode = gcds[i];
      }
      i = j;
    }
    for (const auto div : {1.0, 2.0, 4.0, 5.0, 10.0}) {
      AddBases(mode / div, bases);
    }
  }
  auto best = bases[0];
  auto best_cost = MultCost(sample, best);
  for (size_t i = 1; i < bases.size(); ++i) {
    const auto cost = MultCost(sample, bases[i]);
    if (cost < best_cost) {
      best_cost = cost;
      best = bases[i];
    }
  }
  return best;
}

struct MultParts {
  Base base;
  std::vector<int64_t> ks;
  std::vector<int64_t> adjust;
  bool any = false;
};

MultParts MaterializeMult(std::span<const double> values, Base c) {
  const auto n = values.size();
  MultParts parts{.base = c};
  parts.ks.resize(n);
  parts.adjust.resize(n);
  for (size_t i = 0; i < n; ++i) {
    const auto k = MultOf(values[i], c.inv);
    parts.ks[i] = k;
    parts.adjust[i] = KeyDiff(values[i], static_cast<double>(k) * c.base);
    parts.any |= parts.adjust[i] != 0;
  }
  return parts;
}

double MultHits(std::span<const double> values, Base c) {
  const auto step = std::max<size_t>(1, values.size() / 256);
  const auto seen = values.size() / step;
  size_t hits = 0;
  for (size_t j = 0; j < seen; ++j) {
    const auto x = values[SampleAt(j, step)];
    const auto k = MultOf(x, c.inv);
    hits += KeyDiff(x, static_cast<double>(k) * c.base) == 0;
  }
  return static_cast<double>(hits) /
         static_cast<double>(std::max<size_t>(1, seen));
}

FBlock WriteMult(const MultParts& parts, const Writer& write) {
  FBlock b{.kind = FKind::Mult};
  auto& out = b.bytes;
  out.push_back(static_cast<char>(FKind::Mult));
  const auto bits = std::bit_cast<uint64_t>(parts.base.base);
  out.append(reinterpret_cast<const char*>(&bits), sizeof(bits));
  out.push_back(static_cast<char>(parts.any));
  out += write(parts.ks, &b.pick, true);
  if (parts.any) {
    out += write(parts.adjust, nullptr, true);
  }
  return b;
}

struct DictParts {
  std::vector<int64_t> dict;
  std::vector<int64_t> codes;
};

DictParts MaterializeDict(std::span<const int64_t> keys) {
  absl::flat_hash_map<int64_t, int64_t> index;
  for (size_t i = 0; i < keys.size(); ++i) {
    if (i == 0 || keys[i] != keys[i - 1]) {
      index.try_emplace(keys[i], 0);
    }
  }
  DictParts parts;
  parts.dict.reserve(index.size());
  for (const auto& entry : index) {
    parts.dict.push_back(entry.first);
  }
  std::ranges::sort(parts.dict);
  for (size_t i = 0; i < parts.dict.size(); ++i) {
    index[parts.dict[i]] = static_cast<int64_t>(i);
  }
  parts.codes.resize(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    parts.codes[i] = i != 0 && keys[i] == keys[i - 1]
                       ? parts.codes[i - 1]
                       : index.find(keys[i])->second;
  }
  return parts;
}

FBlock WriteDict(const DictParts& parts, const Writer& write) {
  FBlock b{.kind = FKind::Dict};
  auto& out = b.bytes;
  out.push_back(static_cast<char>(FKind::Dict));
  PutVarint(out, parts.dict.size());
  out += write(parts.dict, nullptr, false);
  out += write(parts.codes, &b.pick, true);
  return b;
}

FBlock EncodeKind(FKind kind, std::span<const double> values, bool entropy) {
  const Writer write = [entropy](std::span<const int64_t> v, std::string* pick,
                                 bool) { return EncodeInts(v, entropy, pick); };
  switch (kind) {
    case FKind::Bits:
      return WriteBits(Keys(values), write);
    case FKind::Alp:
      return WriteAlp(MaterializeAlp(values), write);
    case FKind::Mult:
      return WriteMult(MaterializeMult(values, ChooseBase(values)), write);
    case FKind::Dict:
      return WriteDict(MaterializeDict(Keys(values)), write);
  }
  return {};
}

constexpr double kUnkeyRow = 0.05;
constexpr double kScaleRow = 0.12;
constexpr double kPatch = 3.0;
constexpr double kMultRow = 0.06;
constexpr double kAdjustRow = 0.25;
constexpr double kGatherRow = 0.2;
constexpr double kDictEntry = 0.3;
constexpr size_t kScreenChunks = 8;
constexpr double kScreenGap = 0.1;
constexpr double kReuseLambda = 0.2;

AutoEstimate operator+(AutoEstimate a, AutoEstimate b) {
  return {a.bytes + b.bytes, a.ns + b.ns, a.access + b.access};
}

std::vector<double> ScreenSample(std::span<const double> values) {
  const auto n = values.size();
  if (n <= 2 * kVector * kScreenChunks) {
    return {values.begin(), values.end()};
  }
  std::vector<double> out;
  out.reserve(kVector * kScreenChunks);
  const auto vectors = n / kVector;
  for (size_t c = 0; c < kScreenChunks; ++c) {
    const auto start = c * (vectors - 1) / (kScreenChunks - 1) * kVector;
    out.insert(out.end(), values.begin() + static_cast<ptrdiff_t>(start),
               values.begin() + static_cast<ptrdiff_t>(start + kVector));
  }
  return out;
}

AutoEstimate Scaled(AutoEstimate e, double factor) {
  return {e.bytes * factor, e.ns * factor, e.access};
}

FBlock EncodeAuto(std::span<const double> values, const AutoParams& params,
                  AutoScratch& scratch, AutoChoice& choice) {
  const auto flat = params.Flat();
  const AutoParams screen{params.lambda, 0, {0}, params.direct, params.plain};
  const auto n = static_cast<double>(values.size());
  const auto cost = [&](AutoEstimate e) { return params.Cost(e); };
  const auto estimate = [&](std::span<const int64_t> v) {
    return EstimateIntsAuto(v, screen, scratch);
  };
  const auto sample = ScreenSample(values);
  const auto s = static_cast<double>(sample.size());
  const auto factor = n / s;
  const auto sample_keys = Keys(sample);
  std::array<std::optional<AutoEstimate>, kFKinds.size()> est;
  std::array<size_t, kFKinds.size()> mains;
  mains.fill(SIZE_MAX);
  const auto main = [&](FKind kind, std::span<const int64_t> v) {
    const auto e = estimate(v);
    mains[static_cast<size_t>(kind)] = scratch.plans.size() - 1;
    return e;
  };
  est[static_cast<size_t>(FKind::Bits)] = Scaled(
    main(FKind::Bits, sample_keys) + AutoEstimate{0, kUnkeyRow * s}, factor);
  if (const auto parts = MaterializeAlp(sample);
      parts.positions.size() * 2 < sample.size()) {
    const auto exceptions = static_cast<double>(parts.positions.size());
    auto e = main(FKind::Alp, parts.ints) +
             AutoEstimate{0, kScaleRow * s + kPatch * exceptions};
    if (parts.top.size() > 1) {
      e = e + estimate(parts.ids);
    }
    if (!parts.positions.empty()) {
      e = e + estimate(parts.positions) + estimate(parts.raws);
    }
    est[static_cast<size_t>(FKind::Alp)] =
      Scaled(e, factor) +
      AutoEstimate{3 + 2 * static_cast<double>(parts.top.size())};
  }
  const auto base = ChooseBase(values);
  if (MultHits(values, base) >= 0.5) {
    const auto parts = MaterializeMult(sample, base);
    auto e = main(FKind::Mult, parts.ks) + AutoEstimate{0, kMultRow * s};
    if (parts.any) {
      e = e + estimate(parts.adjust) + AutoEstimate{0, kAdjustRow * s};
    }
    est[static_cast<size_t>(FKind::Mult)] =
      Scaled(e, factor) + AutoEstimate{10};
  }
  const auto keys = Keys(values);
  if (const auto distinct = DistinctInts(keys, scratch);
      distinct * 4 <= n && distinct <= 16384) {
    auto parts = MaterializeDict(sample_keys);
    const auto local =
      static_cast<double>(std::max<size_t>(1, parts.dict.size()));
    const auto spread = std::max(1.0, distinct / local);
    for (auto& code : parts.codes) {
      code = static_cast<int64_t>(static_cast<double>(code) * spread);
    }
    const auto entries = estimate(parts.dict);
    est[static_cast<size_t>(FKind::Dict)] =
      Scaled(main(FKind::Dict, parts.codes) + AutoEstimate{0, kGatherRow * s},
             factor) +
      AutoEstimate{(distinct < 128 ? 2.0 : 4.0) + entries.bytes * spread,
                   entries.ns * spread + kDictEntry * distinct};
  }
  std::array<std::vector<AutoPick>, kFKinds.size()> screened;
  for (size_t k = 0; k < kFKinds.size(); ++k) {
    if (mains[k] != SIZE_MAX) {
      screened[k] = std::move(scratch.plans[mains[k]].picks);
    }
  }
  std::vector<FKind> order;
  for (const auto kind : kFKinds) {
    if (est[static_cast<size_t>(kind)]) {
      order.push_back(kind);
    }
  }
  const auto cost_of = [&](FKind kind) {
    return cost(*est[static_cast<size_t>(kind)]);
  };
  std::ranges::sort(order, {}, cost_of);
  scratch.plans.clear();
  std::optional<AlpParts> alp;
  std::optional<MultParts> mult;
  std::optional<DictParts> dict;
  const auto materialize = [&](FKind kind) {
    if (kind == FKind::Alp && !alp) {
      alp = MaterializeAlp(values);
    } else if (kind == FKind::Mult && !mult) {
      mult = MaterializeMult(values, base);
    } else if (kind == FKind::Dict && !dict) {
      dict = MaterializeDict(keys);
    }
  };
  const auto full = [&](std::span<const int64_t> v, bool paged) {
    return EstimateIntsAuto(v, paged ? params : flat, scratch);
  };
  const auto exact = [&](FKind kind) {
    materialize(kind);
    switch (kind) {
      case FKind::Bits:
        return full(keys, true) + AutoEstimate{1, kUnkeyRow * n};
      case FKind::Alp: {
        auto e =
          full(alp->ints, true) +
          AutoEstimate{3 + 2 * static_cast<double>(alp->top.size()),
                       kScaleRow * n +
                         kPatch * static_cast<double>(alp->positions.size())};
        if (alp->top.size() > 1) {
          e = e + full(alp->ids, false);
        }
        if (!alp->positions.empty()) {
          e = e + full(alp->positions, false) + full(alp->raws, true);
        }
        return e;
      }
      case FKind::Mult: {
        auto e = full(mult->ks, true) + AutoEstimate{10, kMultRow * n};
        if (mult->any) {
          e = e + full(mult->adjust, true) + AutoEstimate{0, kAdjustRow * n};
        }
        return e;
      }
      case FKind::Dict: {
        const auto size = static_cast<double>(dict->dict.size());
        return full(dict->dict, false) + full(dict->codes, true) +
               AutoEstimate{size < 128 ? 2.0 : 4.0,
                            kGatherRow * n + kDictEntry * size};
      }
    }
    return AutoEstimate{};
  };
  auto kind = order[0];
  choice.runner_up = false;
  bool estimated = false;
  if (order.size() > 1 &&
      cost_of(order[1]) <= (1 + kScreenGap) * cost_of(order[0])) {
    const auto a = exact(order[0]);
    const auto b = exact(order[1]);
    est[static_cast<size_t>(order[0])] = a;
    est[static_cast<size_t>(order[1])] = b;
    estimated = true;
    if (cost(b) < cost(a)) {
      kind = order[1];
      choice.runner_up = true;
    }
  }
  materialize(kind);
  const bool reuse = params.mu == 0 && params.lambda <= kReuseLambda &&
                     params.pages.size() == 1 && params.pages[0] == 0;
  if (!estimated && reuse && !screened[static_cast<size_t>(kind)].empty()) {
    std::span<const int64_t> stream = keys;
    if (kind == FKind::Alp) {
      stream = alp->ints;
    } else if (kind == FKind::Mult) {
      stream = mult->ks;
    } else if (kind == FKind::Dict) {
      stream = dict->codes;
    }
    auto& plan = scratch.plans.emplace_back();
    plan.data = stream.data();
    plan.size = stream.size();
    plan.params = &params;
    plan.picks = std::move(screened[static_cast<size_t>(kind)]);
    for (auto& pick : plan.picks) {
      pick.est = Scaled(pick.est, factor);
      pick.cost *= factor;
    }
  }
  const Writer write = [&](std::span<const int64_t> v, std::string* pick,
                           bool paged) {
    std::string out;
    AutoChoice inner;
    EncodeIntsAuto(v, paged ? params : flat, scratch, out, &inner);
    if (pick != nullptr) {
      *pick = inner.name;
    }
    return out;
  };
  FBlock block;
  switch (kind) {
    case FKind::Bits:
      block = WriteBits(keys, write);
      break;
    case FKind::Alp:
      block = WriteAlp(*alp, write);
      break;
    case FKind::Mult:
      block = WriteMult(*mult, write);
      break;
    case FKind::Dict:
      block = WriteDict(*dict, write);
      break;
  }
  choice.name = std::string{FKindName(kind)} + "." + block.pick;
  choice.estimate = *est[static_cast<size_t>(kind)];
  choice.actual = static_cast<double>(block.bytes.size());
  return block;
}

struct FState final : State, IntScratch {
  std::vector<int64_t> s0;
  std::vector<int64_t> s1;
  std::vector<int64_t> s2;
  std::vector<double> dict;
  size_t open = SIZE_MAX;
  FKind kind = FKind::Bits;
  IntReader main;
  IntReader extra;
  std::array<Combo, kTopCombos> top;
  std::vector<int64_t> ids;
  std::vector<int64_t> positions;
  std::vector<double> values;
  std::vector<int64_t> picked;
  std::vector<int64_t> fixes;
  double base = 1;
  bool any = false;
};

std::span<int64_t> Ints(std::vector<int64_t>& v, size_t n) {
  if (v.size() < n) {
    v.resize(n);
  }
  return {v.data(), n};
}

void Unkeys(std::span<double> out) {
  auto* p = reinterpret_cast<const int64_t*>(out.data());
  auto* o = out.data();
  for (size_t i = 0; i < out.size(); ++i) {
    o[i] = Unkey(p[i]);
  }
}

bool Narrow(std::span<const double> out) {
  auto* p = reinterpret_cast<const int64_t*>(out.data());
  uint64_t bits = 0;
  for (size_t i = 0; i < out.size(); ++i) {
    bits |= static_cast<uint64_t>(p[i]) + (uint64_t{1} << 51);
  }
  return (bits >> 52) == 0;
}

template<bool N>
double ToDouble(int64_t v) noexcept {
  if constexpr (N) {
    return std::bit_cast<double>(static_cast<uint64_t>(v) + kMagicBits) -
           AlpDouble::MAGIC_NUMBER;
  } else {
    return static_cast<double>(v);
  }
}

template<bool N>
void ScaleAs(std::span<double> out, double fact, double frac) {
  auto* p = reinterpret_cast<const int64_t*>(out.data());
  auto* o = out.data();
  for (size_t i = 0; i < out.size(); ++i) {
    o[i] = ToDouble<N>(p[i]) * fact * frac;
  }
}

void Scale(std::span<double> out, double fact, double frac) {
  if (Narrow(out)) {
    ScaleAs<true>(out, fact, frac);
  } else {
    ScaleAs<false>(out, fact, frac);
  }
}

template<bool N>
void MultiplyAs(std::span<double> out, double base) {
  auto* p = reinterpret_cast<const int64_t*>(out.data());
  auto* o = out.data();
  for (size_t i = 0; i < out.size(); ++i) {
    o[i] = ToDouble<N>(p[i]) * base;
  }
}

void Multiply(std::span<double> out, double base) {
  if (Narrow(out)) {
    MultiplyAs<true>(out, base);
  } else {
    MultiplyAs<false>(out, base);
  }
}

template<bool N>
void AdjustAs(std::span<double> out, double base,
              std::span<const int64_t> adjust) {
  auto* p = reinterpret_cast<const int64_t*>(out.data());
  auto* o = out.data();
  for (size_t i = 0; i < out.size(); ++i) {
    o[i] = Unkey(static_cast<int64_t>(
      static_cast<uint64_t>(Key(ToDouble<N>(p[i]) * base)) +
      static_cast<uint64_t>(adjust[i])));
  }
}

void Adjust(std::span<double> out, double base,
            std::span<const int64_t> adjust) {
  if (Narrow(out)) {
    AdjustAs<true>(out, base, adjust);
  } else {
    AdjustAs<false>(out, base, adjust);
  }
}

const uint8_t* DecodeAlp(FState& st, const uint8_t* p, std::span<double> out) {
  const auto n = out.size();
  const auto vectors = (n + kVector - 1) / kVector;
  const size_t count = *p++;
  std::array<Combo, kTopCombos> top;
  for (size_t k = 0; k < count; ++k) {
    top[k] = {.e = p[0], .f = p[1]};
    p += 2;
  }
  const auto ids = Ints(st.s0, vectors);
  if (count > 1) {
    p = DecodeInts(st, p, ids);
  } else {
    std::ranges::fill(ids, 0);
  }
  p = DecodeInts(st, p, AsInts(out));
  for (size_t v = 0; v < vectors; ++v) {
    const auto begin = v * kVector;
    const auto c = top[ids[v]];
    Scale(out.subspan(begin, std::min(kVector, n - begin)), Fact(c), Frac(c));
  }
  const auto exceptions = GetVarint(p);
  if (exceptions != 0) {
    const auto positions = Ints(st.s1, exceptions);
    p = DecodeInts(st, p, positions);
    const auto raws = Ints(st.s2, exceptions);
    p = DecodeInts(st, p, raws);
    for (size_t k = 0; k < exceptions; ++k) {
      out[positions[k]] = Unkey(raws[k]);
    }
  }
  return p;
}

const uint8_t* DecodeMult(FState& st, const uint8_t* p, std::span<double> out) {
  uint64_t bits;
  std::memcpy(&bits, p, sizeof(bits));
  p += sizeof(bits);
  const auto base = std::bit_cast<double>(bits);
  const bool any = *p++ != 0;
  p = DecodeInts(st, p, AsInts(out));
  if (!any) {
    Multiply(out, base);
    return p;
  }
  const auto adjust = Ints(st.s0, out.size());
  p = DecodeInts(st, p, adjust);
  Adjust(out, base, adjust);
  return p;
}

const uint8_t* DecodeDict(FState& st, const uint8_t* p, std::span<double> out) {
  const auto size = GetVarint(p);
  const auto keys = Ints(st.s0, size);
  p = DecodeInts(st, p, keys);
  if (st.dict.size() < size) {
    st.dict.resize(size);
  }
  auto* dict = st.dict.data();
  for (size_t j = 0; j < size; ++j) {
    dict[j] = Unkey(keys[j]);
  }
  p = DecodeInts(st, p, AsInts(out));
  auto* codes = reinterpret_cast<const int64_t*>(out.data());
  auto* o = out.data();
  for (size_t i = 0; i < out.size(); ++i) {
    o[i] = dict[codes[i]];
  }
  return p;
}

const uint8_t* Data(const Encoded& e, size_t block) {
  return reinterpret_cast<const uint8_t*>(e.blocks[block].data());
}

void OpenFloats(FState& st, const uint8_t* p, size_t n) {
  st.kind = static_cast<FKind>(*p++);
  switch (st.kind) {
    case FKind::Bits:
      st.main.Open(p, n);
      return;
    case FKind::Alp: {
      const size_t count = *p++;
      for (size_t k = 0; k < count; ++k) {
        st.top[k] = {.e = p[0], .f = p[1]};
        p += 2;
      }
      st.ids.resize((n + kVector - 1) / kVector);
      if (count > 1) {
        p = DecodeInts(st, p, st.ids);
      } else {
        std::ranges::fill(st.ids, 0);
      }
      p = st.main.Open(p, n);
      st.positions.resize(GetVarint(p));
      if (!st.positions.empty()) {
        p = DecodeInts(st, p, st.positions);
        st.extra.Open(p, st.positions.size());
      }
      return;
    }
    case FKind::Mult: {
      uint64_t bits;
      std::memcpy(&bits, p, sizeof(bits));
      p += sizeof(bits);
      st.base = std::bit_cast<double>(bits);
      st.any = *p++ != 0;
      p = st.main.Open(p, n);
      if (st.any) {
        st.extra.Open(p, n);
      }
      return;
    }
    case FKind::Dict: {
      const auto size = GetVarint(p);
      const auto keys = Ints(st.s0, size);
      p = DecodeInts(st, p, keys);
      st.values.resize(size);
      for (size_t j = 0; j < size; ++j) {
        st.values[j] = Unkey(keys[j]);
      }
      st.main.Open(p, n);
      return;
    }
  }
}

double GetFloat(FState& st, uint32_t row) {
  switch (st.kind) {
    case FKind::Bits:
      return Unkey(st.main.Get(row));
    case FKind::Alp: {
      const auto it = std::ranges::lower_bound(st.positions, row);
      if (it != st.positions.end() && *it == row) {
        return Unkey(
          st.extra.Get(static_cast<uint64_t>(it - st.positions.begin())));
      }
      const auto c = st.top[st.ids[row / kVector]];
      return static_cast<double>(st.main.Get(row)) * Fact(c) * Frac(c);
    }
    case FKind::Mult: {
      const auto x = static_cast<double>(st.main.Get(row)) * st.base;
      if (!st.any) {
        return x;
      }
      return Unkey(
        static_cast<int64_t>(static_cast<uint64_t>(Key(x)) +
                             static_cast<uint64_t>(st.extra.Get(row))));
    }
    case FKind::Dict:
      return st.values[st.main.Get(row)];
  }
  return 0;
}

void GatherFloats(FState& st, std::span<const uint32_t> rows,
                  std::span<double> out) {
  const auto n = rows.size();
  const auto ints = Ints(st.picked, n);
  st.main.Gather(rows, ints);
  switch (st.kind) {
    case FKind::Bits:
      for (size_t i = 0; i < n; ++i) {
        out[i] = Unkey(ints[i]);
      }
      return;
    case FKind::Alp: {
      auto from = st.positions.begin();
      for (size_t i = 0; i < n; ++i) {
        const auto row = rows[i];
        from =
          std::lower_bound(from, st.positions.end(), static_cast<int64_t>(row));
        if (from != st.positions.end() && *from == row) {
          out[i] = Unkey(
            st.extra.Get(static_cast<uint64_t>(from - st.positions.begin())));
          continue;
        }
        const auto c = st.top[st.ids[row / kVector]];
        out[i] = static_cast<double>(ints[i]) * Fact(c) * Frac(c);
      }
      return;
    }
    case FKind::Mult: {
      if (!st.any) {
        for (size_t i = 0; i < n; ++i) {
          out[i] = static_cast<double>(ints[i]) * st.base;
        }
        return;
      }
      const auto fixes = Ints(st.fixes, n);
      st.extra.Gather(rows, fixes);
      for (size_t i = 0; i < n; ++i) {
        out[i] = Unkey(static_cast<int64_t>(
          static_cast<uint64_t>(Key(static_cast<double>(ints[i]) * st.base)) +
          static_cast<uint64_t>(fixes[i])));
      }
      return;
    }
    case FKind::Dict:
      for (size_t i = 0; i < n; ++i) {
        out[i] = st.values[ints[i]];
      }
      return;
  }
}

void DecodeFloats(FState& st, const uint8_t* p, std::span<double> out) {
  switch (static_cast<FKind>(*p++)) {
    case FKind::Bits:
      DecodeInts(st, p, AsInts(out));
      Unkeys(out);
      return;
    case FKind::Alp:
      DecodeAlp(st, p, out);
      return;
    case FKind::Mult:
      DecodeMult(st, p, out);
      return;
    case FKind::Dict:
      DecodeDict(st, p, out);
      return;
  }
}

constexpr uint32_t kSparseGather = 16;

class FArm final : public FloatArm {
 public:
  FArm(std::optional<FKind> kind, bool entropy)
    : _kind{kind}, _entropy{entropy} {
    _name = "x:f_" +
            (kind ? std::string{FKindName(*kind)} : std::string{"best"}) +
            (entropy ? "" : "_enc");
  }

  explicit FArm(const AutoArm& arm)
    : _entropy{true},
      _auto{true},
      _params{arm.params},
      _name{"x:f_auto_" + arm.suffix} {}

  std::string_view Name() const override { return _name; }

  Encoded Encode(const FloatColumn& column,
                 uint32_t block_rows) const override {
    Encoded e;
    AutoScratch scratch;
    for (size_t begin = 0; begin < column.values.size(); begin += block_rows) {
      const auto end = std::min(column.values.size(), begin + block_rows);
      const std::span values{column.values.data() + begin, end - begin};
      FBlock block;
      if (_auto) {
        AutoChoice choice;
        block = EncodeAuto(values, _params, scratch, choice);
        RecordChoice(choice, values.size(), e.chosen);
      } else if (_kind) {
        block = EncodeKind(*_kind, values, _entropy);
        e.chosen[block.pick] += values.size();
      } else {
        for (const auto kind : kFKinds) {
          auto candidate = EncodeKind(kind, values, _entropy);
          if (block.bytes.empty() ||
              candidate.bytes.size() < block.bytes.size()) {
            block = std::move(candidate);
          }
        }
        e.chosen[std::string{FKindName(block.kind)} + "." + block.pick] +=
          values.size();
      }
      e.blocks.push_back(std::move(block.bytes));
    }
    return e;
  }

  std::unique_ptr<State> Open(const Encoded&) const override {
    return std::make_unique<FState>();
  }

  void Decode(State& state, const Encoded& e, size_t block,
              std::span<double> out) const override {
    DecodeFloats(irs::utils::downCast<FState>(state), Data(e, block), out);
  }

  uint64_t CountEq(State& state, const Encoded& e, size_t block,
                   double value) const override {
    auto& st = irs::utils::downCast<FState>(state);
    const auto* p = Data(e, block);
    const auto rows = e.RowsIn(block);
    switch (static_cast<FKind>(*p++)) {
      case FKind::Bits:
        return CountInts(st, p, rows, Key(value));
      case FKind::Dict: {
        const auto size = GetVarint(p);
        const auto keys = Ints(st.s0, size);
        p = DecodeInts(st, p, keys);
        const auto key = Key(value);
        const auto it = std::ranges::lower_bound(keys, key);
        if (it == keys.end() || *it != key) {
          return 0;
        }
        return CountInts(st, p, rows, it - keys.begin());
      }
      default:
        return FloatArm::CountEq(state, e, block, value);
    }
  }

  double Get(State& state, const Encoded& e, size_t block,
             uint32_t row) const override {
    return GetFloat(Opened(state, e, block), row);
  }

  void Gather(State& state, const Encoded& e, size_t block,
              std::span<const uint32_t> rows,
              std::span<double> out) const override {
    if (rows.size() * kSparseGather < e.RowsIn(block)) {
      GatherFloats(Opened(state, e, block), rows, out);
      return;
    }
    FloatArm::Gather(state, e, block, rows, out);
  }

 private:
  static FState& Opened(State& state, const Encoded& e, size_t block) {
    auto& st = irs::utils::downCast<FState>(state);
    if (st.open != block) {
      OpenFloats(st, Data(e, block), e.RowsIn(block));
      st.open = block;
    }
    return st;
  }

  std::optional<FKind> _kind;
  bool _entropy;
  bool _auto = false;
  AutoParams _params;
  std::string _name;
};

[[maybe_unused]] const bool kRegistered = [] {
  for (const auto entropy : {true, false}) {
    for (const auto kind : kFKinds) {
      Register(std::make_unique<FArm>(kind, entropy));
    }
    Register(std::make_unique<FArm>(std::nullopt, entropy));
  }
  for (const auto& arm : AutoArms()) {
    Register(std::make_unique<FArm>(arm));
  }
  return true;
}();

}  // namespace
}  // namespace codec_x
