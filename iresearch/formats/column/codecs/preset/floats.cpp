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
#include <cstring>
#include <duckdb/storage/compression/alp/alp_constants.hpp>
#include <functional>
#include <limits>
#include <optional>
#include <string>
#include <vector>

#include "iresearch/formats/column/codecs/preset/preset.hpp"

namespace irs::codecs::preset {
namespace {

using AlpDouble = duckdb::AlpTypedConstants<double>;

enum class FKind : uint8_t {
  Bits,
  Alp,
  Mult,
};

constexpr std::array kFKinds{FKind::Bits, FKind::Alp, FKind::Mult};
constexpr size_t kVector = duckdb::AlpConstants::ALP_VECTOR_SIZE;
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

constexpr uint8_t kNoExponent = 0xFF;
constexpr double kExactLimit = 0x1p51;
constexpr double kExceptionBits = 64 + 16;

struct AlpTest {
  uint64_t exact = 0;
  int64_t lo = std::numeric_limits<int64_t>::max();
  int64_t hi = std::numeric_limits<int64_t>::min();

  double Bits(size_t n) const noexcept {
    const auto width =
      lo > hi
        ? 0
        : std::bit_width(static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo));
    return static_cast<double>(n) * width +
           static_cast<double>(n - exact) * kExceptionBits;
  }
};

AlpTest TestAlp(std::span<const double> xs, Combo c) noexcept {
  const auto e = c.e;
  const auto up = _mm256_set1_pd(AlpDouble::EXP_ARR[e]);
  const auto down = _mm256_set1_pd(AlpDouble::FRAC_ARR[e]);
  const auto shrink = _mm256_set1_pd(AlpDouble::FRAC_ARR[c.f]);
  const auto grow = _mm256_set1_pd(Fact(c));
  const auto magic = _mm256_set1_pd(AlpDouble::MAGIC_NUMBER);
  const auto limit = _mm256_set1_pd(kExactLimit);
  const auto magnitude =
    _mm256_castsi256_pd(_mm256_set1_epi64x(0x7FFF'FFFF'FFFF'FFFF));
  const auto magic_bits = _mm256_set1_epi64x(static_cast<int64_t>(kMagicBits));
  auto lo = _mm256_set1_epi64x(std::numeric_limits<int64_t>::max());
  auto hi = _mm256_set1_epi64x(std::numeric_limits<int64_t>::min());
  auto exact = _mm256_setzero_si256();
  const auto n = xs.size();
  size_t i = 0;
  for (; i + 4 <= n; i += 4) {
    const auto x = _mm256_loadu_pd(xs.data() + i);
    const auto s = _mm256_mul_pd(_mm256_mul_pd(x, up), shrink);
    const auto near =
      _mm256_cmp_pd(_mm256_and_pd(s, magnitude), limit, _CMP_LT_OQ);
    const auto t = _mm256_add_pd(s, magic);
    const auto back =
      _mm256_mul_pd(_mm256_mul_pd(_mm256_sub_pd(t, magic), grow), down);
    const auto ok = _mm256_and_si256(
      _mm256_castpd_si256(near),
      _mm256_cmpeq_epi64(_mm256_castpd_si256(back), _mm256_castpd_si256(x)));
    const auto v = _mm256_sub_epi64(_mm256_castpd_si256(t), magic_bits);
    lo = _mm256_blendv_epi8(lo, v,
                            _mm256_and_si256(ok, _mm256_cmpgt_epi64(lo, v)));
    hi = _mm256_blendv_epi8(hi, v,
                            _mm256_and_si256(ok, _mm256_cmpgt_epi64(v, hi)));
    exact = _mm256_sub_epi64(exact, ok);
  }
  alignas(32) std::array<int64_t, 4> lows;
  alignas(32) std::array<int64_t, 4> highs;
  alignas(32) std::array<int64_t, 4> counts;
  _mm256_store_si256(reinterpret_cast<__m256i*>(lows.data()), lo);
  _mm256_store_si256(reinterpret_cast<__m256i*>(highs.data()), hi);
  _mm256_store_si256(reinterpret_cast<__m256i*>(counts.data()), exact);
  AlpTest r;
  for (size_t k = 0; k < 4; ++k) {
    r.lo = std::min(r.lo, lows[k]);
    r.hi = std::max(r.hi, highs[k]);
    r.exact += static_cast<uint64_t>(counts[k]);
  }
  for (; i < n; ++i) {
    int64_t v;
    if (!AlpExact(xs[i], c, v) ||
        !(std::abs(static_cast<double>(v)) < kExactLimit)) {
      continue;
    }
    r.lo = std::min(r.lo, v);
    r.hi = std::max(r.hi, v);
    ++r.exact;
  }
  return r;
}

constexpr Combo kNoCombo{.e = kNoExponent, .f = kNoExponent};

Combo AtScale(int scale, int f) noexcept {
  f = std::min(f, kMaxExponent - scale);
  return {.e = static_cast<uint8_t>(scale + f), .f = static_cast<uint8_t>(f)};
}

Combo ScanCombos(std::span<const double> xs) {
  auto best = kNoCombo;
  auto best_bits = std::numeric_limits<double>::infinity();
  for (int e = 0; e <= kMaxExponent; ++e) {
    for (int f = 0; f <= e; ++f) {
      const Combo c{.e = static_cast<uint8_t>(e), .f = static_cast<uint8_t>(f)};
      const auto bits = TestAlp(xs, c).Bits(xs.size());
      if (bits < best_bits) {
        best_bits = bits;
        best = c;
      }
    }
  }
  return best;
}

Combo PickCombo(std::span<const double> xs, Combo start, Combo& hint,
                AlpTest& found) {
  const auto n = xs.size();
  if (start == kNoCombo) {
    if (hint == kNoCombo) {
      hint = ScanCombos(xs);
    }
    start = hint;
  }
  int scale = start.e - start.f;
  int f = start.f;
  auto best = TestAlp(xs, start);
  auto best_bits = best.Bits(n);
  for (int step : {-1, 1}) {
    for (auto next = scale + step; next >= 0 && next <= kMaxExponent;
         next += step) {
      const auto t = TestAlp(xs, AtScale(next, f));
      const auto bits = t.Bits(n);
      if (!(bits < best_bits)) {
        break;
      }
      best = t;
      best_bits = bits;
      scale = next;
    }
  }
  if (best.exact * 100 < n * 99) {
    for (int k = 0; scale + k <= kMaxExponent; ++k) {
      if (k == f) {
        continue;
      }
      const auto t = TestAlp(xs, AtScale(scale, k));
      if (t.Bits(n) < best_bits) {
        best = t;
        best_bits = t.Bits(n);
        f = k;
      }
    }
  }
  if (best.exact * 2 <= n) {
    return kNoCombo;
  }
  found = best;
  hint = AtScale(scale, f);
  return hint;
}

struct FloatProfile {
  std::vector<int64_t> keys;
  std::vector<uint64_t> key_spans;
  std::vector<Combo> combos;
  Combo uniform = kNoCombo;
  std::vector<AlpTest> alp;
  std::vector<double> lows;
  std::vector<double> highs;
  size_t runs = 0;
};

void ProfileFloats(std::span<const double> values, FloatProfile& fp) {
  const auto n = values.size();
  const auto vectors = (n + kVector - 1) / kVector;
  fp.keys.resize(n);
  fp.key_spans.resize(vectors);
  fp.combos.assign(vectors, kNoCombo);
  fp.alp.assign(vectors, AlpTest{});
  fp.lows.resize(vectors);
  fp.highs.resize(vectors);
  size_t same = 0;
  auto start = kNoCombo;
  auto hint = kNoCombo;
  for (size_t v = 0; v < vectors; ++v) {
    const auto begin = v * kVector;
    const auto xs = values.subspan(begin, std::min(kVector, n - begin));
    auto klo = std::numeric_limits<int64_t>::max();
    auto khi = std::numeric_limits<int64_t>::min();
    auto lo = std::numeric_limits<double>::infinity();
    auto hi = -std::numeric_limits<double>::infinity();
    for (size_t i = 0; i < xs.size(); ++i) {
      const auto k = Key(xs[i]);
      fp.keys[begin + i] = k;
      klo = std::min(klo, k);
      khi = std::max(khi, k);
      if (std::isfinite(xs[i])) {
        lo = std::min(lo, xs[i]);
        hi = std::max(hi, xs[i]);
      }
    }
    for (auto i = std::max<size_t>(begin, 1); i < begin + xs.size(); ++i) {
      same += fp.keys[i] == fp.keys[i - 1] ? 1 : 0;
    }
    fp.key_spans[v] = static_cast<uint64_t>(khi) - static_cast<uint64_t>(klo);
    fp.lows[v] = lo;
    fp.highs[v] = hi;
    AlpTest found;
    const auto c = PickCombo(xs, start, hint, found);
    fp.combos[v] = c;
    start = c;
    if (c != kNoCombo) {
      fp.alp[v] = found;
    }
  }
  fp.runs = n - same;
  std::array<uint64_t, kMaxExponent + 1> rows{};
  std::array<std::array<uint64_t, kMaxExponent + 1>, kMaxExponent + 1>
    factors{};
  uint64_t covered = 0;
  for (size_t v = 0; v < vectors; ++v) {
    if (const auto c = fp.combos[v]; c != kNoCombo) {
      rows[c.e - c.f] += fp.alp[v].exact;
      factors[c.e - c.f][c.f] += fp.alp[v].exact;
      covered += fp.alp[v].exact;
    }
  }
  uint64_t sum = 0;
  for (int scale = 0; scale <= kMaxExponent && covered != 0; ++scale) {
    sum += rows[scale];
    if (sum * 100 < covered * 99) {
      continue;
    }
    int f = 0;
    uint64_t most = 0;
    for (int k = 0; scale + k <= kMaxExponent; ++k) {
      uint64_t uses = 0;
      for (int s = 0; s <= scale; ++s) {
        uses += factors[s][k];
      }
      if (uses > most) {
        most = uses;
        f = k;
      }
    }
    fp.uniform = AtScale(scale, f);
    break;
  }
}

struct AlpParts {
  std::vector<Combo> top;
  std::vector<int64_t> ids;
  std::vector<int64_t> ints;
  std::vector<int64_t> positions;
  std::vector<int64_t> raws;
};

AlpParts MaterializeAlp(std::span<const double> values,
                        const FloatProfile& fp) {
  const auto n = values.size();
  AlpParts parts{.top = {fp.uniform}};
  const auto c = fp.uniform;
  const auto vectors = (n + kVector - 1) / kVector;
  parts.ids.assign(vectors, 0);
  parts.ints.resize(n);
  auto& ints = parts.ints;
  std::optional<int64_t> first;
  for (size_t v = 0; v < vectors; ++v) {
    const auto begin = v * kVector;
    const auto vector = values.subspan(begin, std::min(kVector, n - begin));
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
    absl::c_sort(gcds);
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
  const auto inv = _mm256_set1_pd(c.inv);
  const auto base = _mm256_set1_pd(c.base);
  const auto limit = _mm256_set1_pd(kMultLimit);
  const auto magnitude =
    _mm256_castsi256_pd(_mm256_set1_epi64x(0x7FFF'FFFF'FFFF'FFFF));
  auto hits = _mm256_setzero_si256();
  const auto n = values.size();
  size_t i = 0;
  for (; i + 4 <= n; i += 4) {
    const auto x = _mm256_loadu_pd(values.data() + i);
    const auto s = _mm256_mul_pd(x, inv);
    const auto near =
      _mm256_cmp_pd(_mm256_and_pd(s, magnitude), limit, _CMP_LT_OQ);
    const auto k = _mm256_and_pd(
      _mm256_round_pd(s, _MM_FROUND_TO_NEAREST_INT | _MM_FROUND_NO_EXC), near);
    const auto back = _mm256_mul_pd(k, base);
    hits = _mm256_sub_epi64(hits, _mm256_cmpeq_epi64(_mm256_castpd_si256(back),
                                                     _mm256_castpd_si256(x)));
  }
  alignas(32) std::array<int64_t, 4> lanes;
  _mm256_store_si256(reinterpret_cast<__m256i*>(lanes.data()), hits);
  auto total = static_cast<uint64_t>(lanes[0] + lanes[1] + lanes[2] + lanes[3]);
  for (; i < n; ++i) {
    const auto k = MultOf(values[i], c.inv);
    total += KeyDiff(values[i], static_cast<double>(k) * c.base) == 0 ? 1 : 0;
  }
  return n == 0 ? 1 : static_cast<double>(total) / static_cast<double>(n);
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

constexpr double kUnkeyRow = 0.05;
constexpr double kScaleRow = 0.12;
constexpr double kPatch = 3.0;
constexpr double kMultRow = 0.06;
constexpr double kAdjustRow = 0.25;
constexpr double kIntRow = 0.2;
constexpr double kAdjustBytes = 2;
constexpr double kPositionBytes = 2;
constexpr double kCleanAlp = 1000;
constexpr double kExactMult = 0.5;

double Packed(size_t rows, uint64_t span) noexcept {
  return static_cast<double>(rows) * std::bit_width(span) / 8;
}

double RowsIn(size_t v, size_t n) noexcept {
  return static_cast<double>(std::min(kVector, n - v * kVector));
}

FBlock EncodeAuto(std::span<const double> values, const AutoParams& params,
                  AutoScratch& scratch, AutoChoice& choice) {
  const auto flat = params.Flat();
  const auto rows = values.size();
  const auto n = static_cast<double>(rows);
  FloatProfile fp;
  ProfileFloats(values, fp);
  const auto& keys = fp.keys;
  const auto vectors = fp.key_spans.size();
  const auto shrink = rows == 0 ? 1.0 : static_cast<double>(fp.runs) / n;
  const auto distinct = rows == 0 ? 0.0 : DistinctInts(keys, scratch);
  const auto coded = [&](double packed, double entry_bits) {
    const auto dict = (distinct * entry_bits +
                       static_cast<double>(fp.runs) *
                         std::bit_width(static_cast<uint64_t>(distinct))) /
                      8;
    return std::min(packed * shrink, dict);
  };
  std::array<std::optional<AutoEstimate>, kFKinds.size()> est;
  double key_bytes = 0;
  double alp_bytes = 0;
  double exceptions = 0;
  const int scale = fp.uniform == kNoCombo ? -1 : fp.uniform.e - fp.uniform.f;
  for (size_t v = 0; v < vectors; ++v) {
    const auto count = RowsIn(v, rows);
    key_bytes += Packed(static_cast<size_t>(count), fp.key_spans[v]);
    const auto c = fp.combos[v];
    const auto& t = fp.alp[v];
    if (c == kNoCombo || c.e - c.f > scale || t.lo > t.hi) {
      exceptions += count;
      continue;
    }
    const auto span = static_cast<double>(static_cast<uint64_t>(t.hi) -
                                          static_cast<uint64_t>(t.lo)) *
                      AlpDouble::EXP_ARR[scale - (c.e - c.f)];
    alp_bytes += Packed(static_cast<size_t>(count),
                        static_cast<uint64_t>(std::min(span, kMultLimit)));
    exceptions += count - static_cast<double>(t.exact);
  }
  est[static_cast<size_t>(FKind::Bits)] = AutoEstimate{
    1 + coded(key_bytes, 8 * sizeof(double)), (kUnkeyRow + kIntRow) * n};
  auto kind = FKind::Bits;
  if (scale >= 0 && exceptions * 2 < n) {
    est[static_cast<size_t>(FKind::Alp)] =
      AutoEstimate{3 + coded(alp_bytes, rows == 0 ? 0 : 8 * alp_bytes / n) +
                     exceptions * (sizeof(double) + kPositionBytes),
                   (kScaleRow + kIntRow) * n + kPatch * exceptions};
    if (exceptions * kCleanAlp <= n ||
        params.Cost(*est[static_cast<size_t>(FKind::Alp)], n) <
          params.Cost(*est[static_cast<size_t>(FKind::Bits)], n)) {
      kind = FKind::Alp;
    }
  }
  const auto base = ChooseBase(values);
  if (const auto hits = MultHits(values, base); hits >= kExactMult) {
    double bytes = 0;
    for (size_t v = 0; v < vectors; ++v) {
      if (fp.lows[v] <= fp.highs[v]) {
        bytes += Packed(static_cast<size_t>(RowsIn(v, rows)),
                        static_cast<uint64_t>(std::min(
                          kMultLimit, (fp.highs[v] - fp.lows[v]) * base.inv)));
      }
    }
    const bool any = hits < 1;
    est[static_cast<size_t>(FKind::Mult)] =
      AutoEstimate{10 + coded(bytes, rows == 0 ? 0 : 8 * bytes / n) +
                     (any ? (1 - hits) * n * kAdjustBytes : 0),
                   (kMultRow + kIntRow + (any ? kAdjustRow : 0)) * n};
    if (params.Cost(*est[static_cast<size_t>(FKind::Mult)], n) <
        params.Cost(*est[static_cast<size_t>(kind)], n)) {
      kind = FKind::Mult;
    }
  }
  choice.runner_up = false;
  std::optional<AlpParts> alp;
  std::optional<MultParts> mult;
  if (kind == FKind::Alp) {
    alp = MaterializeAlp(values, fp);
  } else if (kind == FKind::Mult) {
    mult = MaterializeMult(values, base);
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
  }
  choice.name = std::string{FKindName(kind)} + "." + block.pick;
  choice.estimate = *est[static_cast<size_t>(kind)];
  choice.actual = static_cast<double>(block.bytes.size());
  return block;
}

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

}  // namespace

struct FloatReader::State : IntScratch {
  FKind kind = FKind::Bits;
  IntReader main;
  IntReader extra;
  std::array<Combo, kTopCombos> top{};
  std::vector<int64_t> ids;
  std::vector<int64_t> positions;
  std::vector<int64_t> picked;
  std::vector<int64_t> fixes;
  double base = 1;
  bool any = false;
};

FloatReader::FloatReader() : _state{std::make_unique<State>()} {}

FloatReader::~FloatReader() = default;

void FloatReader::Open(const uint8_t* p, uint64_t rows) {
  auto& st = *_state;
  st.kind = static_cast<FKind>(*p++);
  switch (st.kind) {
    case FKind::Bits:
      st.main.Open(p, rows);
      return;
    case FKind::Alp: {
      const size_t count = *p++;
      for (size_t k = 0; k < count; ++k) {
        st.top[k] = {.e = p[0], .f = p[1]};
        p += 2;
      }
      st.ids.resize((rows + kVector - 1) / kVector);
      if (count > 1) {
        p = DecodeInts(st, p, st.ids);
      } else {
        absl::c_fill(st.ids, 0);
      }
      p = st.main.Open(p, rows);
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
      p = st.main.Open(p, rows);
      if (st.any) {
        st.extra.Open(p, rows);
      }
      return;
    }
  }
}

void FloatReader::Read(uint64_t begin, std::span<double> out) {
  auto& st = *_state;
  const auto n = out.size();
  st.main.Read(begin, AsInts(out));
  switch (st.kind) {
    case FKind::Bits:
      Unkeys(out);
      return;
    case FKind::Alp: {
      for (auto at = begin; at < begin + n;) {
        const auto v = at / kVector;
        const auto end = std::min<uint64_t>(begin + n, (v + 1) * kVector);
        const auto c = st.top[st.ids[v]];
        Scale(out.subspan(at - begin, end - at), Fact(c), Frac(c));
        at = end;
      }
      const auto from =
        absl::c_lower_bound(st.positions, static_cast<int64_t>(begin));
      for (auto it = from;
           it != st.positions.end() && static_cast<uint64_t>(*it) < begin + n;
           ++it) {
        out[static_cast<uint64_t>(*it) - begin] =
          Unkey(st.extra.Get(static_cast<uint64_t>(it - st.positions.begin())));
      }
      return;
    }
    case FKind::Mult: {
      if (!st.any) {
        Multiply(out, st.base);
        return;
      }
      const auto adjust = Ints(st.fixes, n);
      st.extra.Read(begin, adjust);
      Adjust(out, st.base, adjust);
      return;
    }
  }
}

double FloatReader::Get(uint64_t row) {
  auto& st = *_state;
  switch (st.kind) {
    case FKind::Bits:
      return Unkey(st.main.Get(row));
    case FKind::Alp: {
      const auto it =
        absl::c_lower_bound(st.positions, static_cast<int64_t>(row));
      if (it != st.positions.end() && static_cast<uint64_t>(*it) == row) {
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
  }
  return 0;
}

void FloatReader::Gather(std::span<const uint32_t> rows,
                         std::span<double> out) {
  auto& st = *_state;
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
        if (from != st.positions.end() && static_cast<uint32_t>(*from) == row) {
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
  }
}

void EncodeFloatsAuto(std::span<const double> values, const AutoParams& params,
                      AutoScratch& scratch, std::string& out,
                      AutoChoice* choice) {
  AutoChoice local;
  auto& picked = choice != nullptr ? *choice : local;
  out += EncodeAuto(values, params, scratch, picked).bytes;
}

std::string DescribeFloats(const uint8_t* in) {
  return std::string{FKindName(static_cast<FKind>(in[0]))};
}

}  // namespace irs::codecs::preset
