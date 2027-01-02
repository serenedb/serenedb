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

#include "iresearch/utils/encoding/number_estimate.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <functional>
#include <limits>
#include <numeric>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/best_width.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
#include "iresearch/utils/encoding/sampling.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kPicks = 256;
inline constexpr size_t kRowsForStride = 256;
inline constexpr size_t kCell = 8;
inline constexpr size_t kMostCuts = 256;
inline constexpr double kCutSlack = 1.2;
inline constexpr size_t kMostPicks = 4096 + 2;
inline constexpr uint64_t kFlip = uint64_t{1} << 63;
inline constexpr double kFar = std::numeric_limits<double>::max();
inline constexpr double kLeastInBins = 0.1;
inline constexpr double kFewBits = 0.3;
inline constexpr double kCoded = ReadNanos::kPlain + ReadNanos::kTree;
inline constexpr double kBinned = ReadNanos::kPlain + ReadNanos::kTree / 2;

constexpr unsigned WidthOf(uint64_t value) noexcept {
  return static_cast<unsigned>(std::bit_width(value));
}

const auto kLog2 = [] {
  std::array<float, kMostPicks + 1> logs{};
  for (size_t i = 1; i != logs.size(); ++i) {
    logs[i] = std::log2(static_cast<float>(i));
  }
  return logs;
}();

struct Leaf {
  NumberKind kind = NumberKind::Packed;
  double bits = kFar;
  double nanos = 0;
  bool based = false;
  uint64_t least = 0;
  uint64_t most = 0;
  double rise_bits = kFar;

  double Score(double price) const noexcept { return bits + nanos / price; }
};

struct Spread {
  uint64_t low;
  uint64_t high;
  int64_t low_step;
  int64_t high_step;
  int64_t least_rise;
};

Spread SpreadOf(std::span<const uint64_t> piece) noexcept {
  return WithAvx512([piece] IRS_FORCE_INLINE {
    const auto* const values = piece.data();
    const size_t size = piece.size();
    uint64_t low = values[0];
    uint64_t high = values[0];
    for (size_t i = 0; i != size; ++i) {
      low = std::min(low, values[i]);
      high = std::max(high, values[i]);
    }
    int64_t low_step = std::numeric_limits<int64_t>::max();
    int64_t high_step = std::numeric_limits<int64_t>::min();
    int64_t least_rise = std::numeric_limits<int64_t>::max();
    for (size_t i = 1; i != size; ++i) {
      const auto step = static_cast<int64_t>(values[i] - values[i - 1]);
      low_step = std::min(low_step, step);
      high_step = std::max(high_step, step);
      least_rise = std::min(least_rise, step == 0 ? least_rise : step);
    }
    return Spread{low, high, low_step, high_step, least_rise};
  });
}

struct Numbered {
  std::vector<uint64_t> values;
  std::vector<uint32_t> counts;
  std::vector<uint32_t> places;
  std::vector<uint32_t> in_piece;
  size_t in_halves = 0;
  std::vector<uint32_t> runs;

  Numbered(const Sample& sample, uint64_t least, uint64_t most)
    : places(sample.Size()) {
    SDB_ASSERT(sample.Size() <= kMostPicks);
    const size_t slots = std::bit_ceil(sample.Size() + sample.Size() / 2 + 2);
    if (most - least < slots) {
      Number<true>(sample, slots, least);
    } else {
      Number<false>(sample, slots, least);
    }
  }

  template<bool kNear>
  void Number(const Sample& sample, size_t slots, uint64_t least) {
    const auto shift = 64 - static_cast<unsigned>(std::countr_zero(slots));
    constexpr uint16_t kFree = 0xFFFF;
    std::vector<uint16_t> table(slots, kFree);
    std::vector<uint32_t> seen;
    uint32_t piece = 1;
    size_t row = 0;
    sample.ForEachPiece([&](std::span<const uint64_t> part) {
      uint32_t here = 0;
      const auto add = [&](std::span<const uint64_t> some) {
        for (size_t i = 0; i != some.size();) {
          const uint64_t value = some[i];
          size_t slot = kNear
                          ? value - least
                          : (value ^ value >> 32) * 0x9E3779B97F4A7C15 >> shift;
          while (!kNear && table[slot] != kFree &&
                 values[table[slot]] != value) {
            slot = (slot + 1) & (slots - 1);
          }
          if (table[slot] == kFree) {
            table[slot] = static_cast<uint16_t>(values.size());
            values.push_back(value);
            counts.push_back(0);
            runs.push_back(0);
            seen.push_back(0);
          }
          const uint32_t code = table[slot];
          here += seen[code] != piece ? 1 : 0;
          seen[code] = piece;
          const size_t from = i;
          do {
            places[row++] = code;
          } while (++i != some.size() && some[i] == value);
          counts[code] += static_cast<uint32_t>(i - from);
          ++runs[code];
        }
      };
      const size_t half = (part.size() + 1) / 2;
      add(part.first(half));
      in_halves += here;
      add(part.subspan(half));
      in_piece.push_back(here);
      ++piece;
    });
  }

  void Order() {
    const size_t size = values.size();
    std::vector<ordering::WordRow> sorted(size);
    for (size_t i = 0; i != size; ++i) {
      sorted[i] = {.word = values[i], .row = i};
    }
    ordering::RadixSortInPlace(std::span{sorted}, ordering::kByWord);
    std::vector<uint32_t> rank(size);
    std::vector<uint32_t> sorted_counts(size);
    for (uint32_t i = 0; i != size; ++i) {
      const auto [value, from] = sorted[i];
      values[i] = value;
      rank[from] = i;
      sorted_counts[i] = counts[from];
    }
    counts = std::move(sorted_counts);
    for (auto& place : places) {
      place = rank[place];
    }
  }

  double LeastDifferent() const noexcept {
    const auto once = static_cast<double>(absl::c_count(runs, 1U));
    const auto twice = static_cast<double>(absl::c_count(runs, 2U));
    return static_cast<double>(values.size()) +
           once * once / std::max(2 * twice, 1.0);
  }

  double Growth() const noexcept {
    if (in_piece.size() < 2) {
      return 0;
    }
    double each = 0;
    for (const uint32_t here : in_piece) {
      each += here;
    }
    each /= static_cast<double>(in_piece.size());
    return std::clamp(std::log(static_cast<double>(values.size()) / each) /
                        std::log(static_cast<double>(in_piece.size())),
                      0.0, 1.0);
  }
};

class Estimator {
 public:
  Estimator(const NumberConfig& config, double directory)
    : _config{config}, _price{config.bit_price}, _directory{directory} {}

  Leaf BestLeaf(const Sample& sample) {
    Leaf best;
    const double n = static_cast<double>(sample.Size());
    if (sample.Size() == 0) {
      return {NumberKind::Line, 0, 0};
    }
    const auto offer = [&](const Leaf& leaf) {
      if (leaf.Score(_price) < best.Score(_price)) {
        best = leaf;
      }
    };
    uint64_t least = std::numeric_limits<uint64_t>::max();
    uint64_t most = 0;
    PackedWidth packed;
    PackedWidth delta;
    std::vector<uint64_t> rests;
    const auto add = [&](PackedWidth& to, uint64_t top,
                         ReadNanos::OfShare nanos) {
      const auto bits_to_read = [&](size_t outside) {
        return ReadNanos::BitsOutside(nanos, _price, outside, rests.size());
      };
      const auto here = WithAvx512([&] IRS_FORCE_INLINE {
        return BestRange(rests.data(), rests.size(), top, [&](size_t outside) {
          const auto size = static_cast<double>(rests.size());
          const auto some = static_cast<double>(outside);
          return PlacesBits(some / size) * size + bits_to_read(outside);
        });
      });
      to.cost += here.width.cost - bits_to_read(here.width.outside);
      to.outside += here.width.outside;
    };
    double narrow = 0;
    double narrow_steps = 0;
    int64_t least_rise = std::numeric_limits<int64_t>::max();
    int64_t most_rise = std::numeric_limits<int64_t>::min();
    sample.ForEachPiece([&](std::span<const uint64_t> piece) {
      const auto [low, high, low_step, high_step, rise] = SpreadOf(piece);
      least_rise = std::min(least_rise, rise);
      most_rise = std::max(most_rise, high_step);
      least = std::min(least, low);
      most = std::max(most, high);
      narrow += static_cast<double>(piece.size()) * WidthOf(high - low);
      rests.resize(piece.size());
      for (size_t i = 0; i != piece.size(); ++i) {
        rests[i] = piece[i] - low;
      }
      add(packed, high - low, ReadNanos::Packed);
      if (piece.size() > 1) {
        const auto top =
          static_cast<uint64_t>(high_step) - static_cast<uint64_t>(low_step);
        narrow_steps += static_cast<double>(piece.size()) * WidthOf(top);
        rests.pop_back();
        for (size_t i = 1; i != piece.size(); ++i) {
          rests[i - 1] =
            piece[i] - piece[i - 1] - static_cast<uint64_t>(low_step);
        }
        add(delta, top, ReadNanos::Delta);
      }
    });
    const auto share = [&](const PackedWidth& from) {
      return static_cast<double>(from.outside) / n;
    };
    offer({NumberKind::Packed, packed.cost / n + _directory,
           ReadNanos::Packed(share(packed))});
    const auto ranged = [&] {
      best.least = least;
      best.most = most;
      if (least_rise <= most_rise) {
        best.rise_bits = WidthOf(static_cast<uint64_t>(most_rise) -
                                 static_cast<uint64_t>(least_rise));
      }
      return best;
    };
    if (least == most) {
      return ranged();
    }
    if (_config.Allows(NumberKind::Delta)) {
      offer({NumberKind::Delta, delta.cost / n + 1.5 * _directory,
             ReadNanos::Delta(share(delta))});
    }
    if (_config.Allows(NumberKind::Bins) && packed.cost / n > 0.5 &&
        best.Score(_price) > kLeastInBins + kBinned / _price) {
      const bool based = narrow / n + 1 < WidthOf(most - least);
      _picks.clear();
      const size_t stride = OddStep(sample.Size(), kPicks);
      size_t at = 0;
      sample.ForEachPiece([&](std::span<const uint64_t> piece) {
        const uint64_t low = based ? *absl::c_min_element(piece) : 0;
        for (size_t i = at % stride; i < piece.size(); i += stride) {
          _picks.push_back(piece[i] - low);
        }
        at += piece.size();
      });
      offer({NumberKind::Bins, BitsInBins() + _directory * 2 + sample.idle,
             kBinned, based});
      if (_config.Allows(NumberKind::DeltaBins) &&
          narrow_steps / n < WidthOf(most - least) + 2 && sample.Size() > 64) {
        _picks.clear();
        sample.ForEachPiece([&](std::span<const uint64_t> piece) {
          for (size_t i = 1; i < piece.size(); i += stride) {
            _picks.push_back((piece[i] - piece[i - 1]) ^ kFlip);
          }
        });
        if (!_picks.empty()) {
          offer({NumberKind::DeltaBins,
                 BitsInBins() + _directory * 2 + sample.idle,
                 kBinned + ReadNanos::kSum});
        }
      }
    }
    return ranged();
  }

  void Options(const Sample& sample, const Outlook& outlook, unsigned depth,
               std::vector<Option>& to) {
    const auto leaf = BestLeaf(sample);
    to.push_back({.kind = leaf.kind,
                  .bits = leaf.bits,
                  .nanos = leaf.nanos,
                  .based = leaf.based});
    if (depth == 0 || sample.Size() < 32) {
      return;
    }
    if (leaf.kind == NumberKind::Delta && leaf.bits < kFewBits &&
        _config.Allows(NumberKind::Stride)) {
      to.push_back({.kind = NumberKind::Stride,
                    .bits = leaf.bits + _directory,
                    .nanos = ReadNanos::Stride(1) + leaf.nanos,
                    .stride = 1});
    }
    if (leaf.bits < 0.05) {
      return;
    }
    Numbered numbered{sample, leaf.least, leaf.most};
    const double distinct = Different(sample, leaf, numbered, outlook);
    const double changes =
      outlook.changes == Outlook::kUnknown ? sample.Changes() : outlook.changes;
    double best = leaf.Score(_price);
    bool ordered = false;
    for (const auto& look :
         Looks(sample, leaf, numbered, distinct, changes, outlook)) {
      if (look.score > _config.slack * best) {
        break;
      }
      const size_t from = to.size();
      if (!ordered && (look.kind == NumberKind::Dictionary ||
                       look.kind == NumberKind::Lists)) {
        numbered.Order();
        ordered = true;
      }
      switch (look.kind) {
        case NumberKind::Patch:
          AddUsual(sample, numbered, outlook, depth, to);
          break;
        case NumberKind::Runs:
          AddRuns(sample, changes, outlook, depth, to);
          break;
        case NumberKind::Dictionary:
          AddDictionary(sample, numbered, distinct, outlook, depth, to);
          break;
        default:
          AddLists(sample, numbered, outlook, depth, to);
          break;
      }
      for (size_t i = from; i != to.size(); ++i) {
        best = std::min(best, to[i].Score(_price));
      }
    }
    AddTuples(sample, numbered, outlook, to);
    AddStride(sample, leaf, depth, to);
    if (outlook.floats) {
      AddDecimals(sample, outlook, depth, to);
    }
    for (const auto& option : to) {
      best = std::min(best, option.Score(_price));
    }
    AddCuts(sample, leaf, outlook, depth, best, to);
  }

  Option Best(const Sample& sample, const Outlook& outlook, unsigned depth) {
    if (sample.Size() == 0) {
      return {.kind = NumberKind::Line};
    }
    std::vector<Option> options;
    Options(sample, outlook, depth, options);
    return *absl::c_min_element(options, [&](const Option& a, const Option& b) {
      return a.Score(_price) < b.Score(_price);
    });
  }

 private:
  struct Look {
    double score;
    NumberKind kind;
  };

  double Different(const Sample& sample, const Leaf& leaf,
                   const Numbered& numbered, const Outlook& outlook) const {
    constexpr double kClose = 1.3;
    constexpr double kWorthCounting = 1.04;
    const auto seen = static_cast<double>(numbered.values.size());
    if (sample.share == 1) {
      return seen;
    }
    const auto size = static_cast<double>(outlook.size);
    const double growing =
      std::min(seen * std::pow(1 / sample.share, numbered.Growth()), size);
    if (!outlook.count_different ||
        !_config.Allows(NumberKind::Dictionary)) {
      return growing;
    }
    const double least = numbered.LeastDifferent();
    if (growing <= kClose * least || least * 2 > size ||
        DictionaryScore(leaf, least, size) * kWorthCounting >
          leaf.Score(_price)) {
      return growing;
    }
    return (*outlook.count_different)();
  }

  static double EntryBits(const Leaf& leaf, double distinct) noexcept {
    const auto values = static_cast<double>(leaf.most - leaf.least) + 1;
    return std::min(64.0, std::log2(values / distinct + 1) + 2);
  }

  double DictionaryScore(const Leaf& leaf, double distinct,
                         double size) const noexcept {
    return distinct * EntryBits(leaf, distinct) / size +
           std::log2(distinct + 1) +
           (ReadNanos::Packed(0) + ReadNanos::kDictionary) / _price;
  }

  std::vector<Look> Looks(const Sample& sample, const Leaf& leaf,
                          const Numbered& numbered, double distinct,
                          double changes, const Outlook& outlook) const {
    std::vector<Look> looks;
    const auto& counts = numbered.counts;
    const auto n = static_cast<double>(sample.Size());
    const auto size = static_cast<double>(outlook.size);
    const auto seen = static_cast<double>(counts.size());
    double entropy = 0;
    uint32_t often = 0;
    uint32_t once = 0;
    for (const uint32_t count : counts) {
      entropy -= count * static_cast<double>(kLog2[count]);
      often = std::max(often, count);
      once += count == 1 ? 1 : 0;
    }
    entropy = entropy / n + std::log2(n);
    const double unseen = std::log2(std::max(distinct / seen, 1.0)) * once / n;
    const double range =
      std::log2(static_cast<double>(leaf.most - leaf.least) + 1);
    const double packed = ReadNanos::Packed(0) / _price;
    const double binned = kBinned / _price;
    const auto look = [&](NumberKind kind, double score) {
      if (_config.Allows(kind)) {
        looks.push_back({score, kind});
      }
    };
    if (changes <= 0.6) {
      look(NumberKind::Runs, PlacesBits(changes) +
                               std::min({changes * (entropy + unseen),
                                         changes * leaf.rise_bits, leaf.bits}) +
                               ReadNanos::Runs(changes) / _price);
    }
    if (const double others = 1 - often / n; others <= 0.5) {
      const double apart =
        entropy * n - often * std::log2(n / static_cast<double>(often));
      const double among =
        others == 0 ? 0 : apart / (others * n) + std::log2(others);
      look(NumberKind::Patch,
           PlacesBits(others) +
             std::min(others * (among + unseen), leaf.bits + 0.3) +
             ReadNanos::Usual(others) / _price);
    }
    const double entry = EntryBits(leaf, distinct);
    if (distinct <= size / 2) {
      double codes = std::min(std::log2(distinct + 1) + packed,
                              entropy + unseen + 0.1 + binned);
      if (leaf.kind == NumberKind::Delta ||
          leaf.kind == NumberKind::DeltaBins) {
        const double gap = std::max(range - std::log2(distinct), 0.0);
        codes = std::min(
          codes, std::max(leaf.bits - 0.9 * gap, 1.0) + leaf.nanos / _price);
      }
      look(NumberKind::Dictionary,
           distinct * entry / size + codes + ReadNanos::kDictionary / _price);
    }
    if (outlook.size > 2 * kBlockRows && seen >= 8) {
      double whole = 0;
      double index = 0;
      for (const uint32_t here : numbered.in_piece) {
        whole += here;
        index += WidthOf(here - 1);
      }
      const auto pieces = static_cast<double>(numbered.in_piece.size());
      const double share =
        Share(sample, whole, static_cast<double>(numbered.in_halves));
      const double here = whole / pieces;
      const double values =
        std::min({std::log2(std::exp2(range) / here + 1) + 1.5, leaf.bits + 0.5,
                  distinct * entry / std::max(size * share, 1.0) +
                    std::log2(distinct / here + 1) + 1.5});
      const double places = std::min(
        index / pieces + packed,
        std::max(entropy - std::log2(std::max(seen / here, 1.0)), 0.0) + 0.05 +
          binned);
      if (share <= 0.9) {
        look(NumberKind::Lists,
             share * values + places + ReadNanos::kLists / _price);
      }
    }
    absl::c_sort(looks, [](const Look& a, const Look& b) {
      return a.score != b.score ? a.score < b.score : a.kind < b.kind;
    });
    return looks;
  }

  static double Share(const Sample& sample, double whole, double half) {
    const double share = whole / static_cast<double>(sample.Size());
    const double times = static_cast<double>(kBlockRows * sample.ends.size()) /
                         static_cast<double>(sample.Size());
    if (sample.share == 1 || times <= 1) {
      return share;
    }
    return share *
           std::pow(times, std::clamp(std::log2(whole / half), 0.0, 1.0) - 1);
  }

  double BitsInBins() {
    SortNumbers(_picks);
    const std::span<const uint64_t> picks{_picks};
    const size_t n = picks.size();
    double bits = 0;
    size_t most = 0;
    for (size_t at = 0; at != n;) {
      size_t to = std::min(n, at + kCell);
      const uint64_t last = picks[to - 1];
      size_t low = to - 1;
      while (low != at && picks[low - 1] == last) {
        --low;
      }
      while (to != n && picks[to] == last) {
        ++to;
      }
      if (low != at && to - low > kCell / 2) {
        to = low;
      }
      const auto count = static_cast<double>(to - at);
      const auto range = static_cast<double>(picks[to - 1] - picks[at]);
      bits += count * (kLog2[n] - kLog2[to - at]);
      if (range != 0) {
        bits += count * std::log2(range * count / (count - 1) + 1);
      }
      most = std::max(most, to - at);
      at = to;
    }
    if (2 * most > n) {
      const auto share = static_cast<double>(most) / static_cast<double>(n);
      const double coded = most == n ? 0
                                     : -share * std::log2(share) -
                                         (1 - share) * std::log2(1 - share);
      bits += static_cast<double>(n) * (1 - coded);
    }
    return bits / static_cast<double>(n) + kLeastInBins;
  }

  static Outlook Child(const Outlook& outlook, double size) noexcept {
    Outlook child;
    child.size = static_cast<size_t>(size);
    child.type_bits = outlook.type_bits;
    return child;
  }

  void AddUsual(const Sample& sample, const Numbered& numbered,
                const Outlook& outlook, unsigned depth,
                std::vector<Option>& to) {
    const auto most = absl::c_max_element(numbered.counts);
    const uint64_t usual =
      numbered.values[static_cast<size_t>(most - numbered.counts.begin())];
    const auto n = static_cast<double>(sample.Size());
    const double share = 1 - static_cast<double>(*most) / n;
    Sample others;
    sample.ForEachPiece([&](std::span<const uint64_t> piece) {
      for (const uint64_t value : piece) {
        if (value != usual) {
          others.values.push_back(value);
        }
      }
      others.ends.push_back(static_cast<uint32_t>(others.values.size()));
    });
    others.share = sample.share;
    const auto child =
      Best(others, Child(outlook, share * static_cast<double>(outlook.size)),
           depth - 1);
    to.push_back({.kind = NumberKind::Patch,
                  .bits = PlacesBits(share) + share * child.bits,
                  .nanos = ReadNanos::Usual(share) + share * child.nanos,
                  .base = usual});
  }

  void AddRuns(const Sample& sample, double changes, const Outlook& outlook,
               unsigned depth, std::vector<Option>& to) {
    Sample runs;
    Sample lengths;
    sample.ForEachPiece([&](std::span<const uint64_t> piece) {
      size_t from = 0;
      for (size_t i = 1; i <= piece.size(); ++i) {
        if (i == piece.size() || piece[i] != piece[i - 1]) {
          runs.values.push_back(piece[i - 1]);
          if (from != 0 && i != piece.size()) {
            lengths.values.push_back(i - from);
          }
          from = i;
        }
      }
      runs.ends.push_back(static_cast<uint32_t>(runs.values.size()));
      lengths.ends.push_back(static_cast<uint32_t>(lengths.values.size()));
    });
    runs.share = sample.share;
    lengths.share = sample.share;
    const double share = std::max(changes, 1e-6);
    const auto child =
      Best(runs, Child(outlook, share * static_cast<double>(outlook.size)),
           depth - 1);
    const Option set{.kind = NumberKind::Runs,
                     .bits = PlacesBits(share) + share * child.bits,
                     .nanos = ReadNanos::Runs(share) + share * child.nanos};
    to.push_back(set);
    if (_config.Allows(NumberKind::RunsAt) && lengths.Size() >= 8) {
      const auto starts = BestLeaf(lengths);
      to.push_back({.kind = NumberKind::RunsAt,
                    .bits = share * (starts.bits + child.bits) + 0.02,
                    .nanos = ReadNanos::Runs(share) +
                             (starts.nanos + child.nanos) * share});
    }
  }

  void AddDictionary(const Sample& sample, const Numbered& numbered,
                     double distinct, const Outlook& outlook, unsigned depth,
                     std::vector<Option>& to) {
    const auto size = static_cast<double>(outlook.size);
    const auto& counts = numbered.counts;
    const auto& places = numbered.places;
    const auto seen = static_cast<double>(counts.size());
    const double scale = distinct / seen;
    const double range =
      static_cast<double>(numbered.values.back() - numbered.values.front()) + 1;
    const double entry =
      std::min<double>(outlook.floats ? outlook.type_bits : 64,
                       std::log2(range / distinct + 1) + 2);
    const double entries = distinct * entry / size + 0.01;
    Sample codes;
    codes.ends = sample.ends;
    codes.share = sample.share;
    codes.idle = sample.idle;
    codes.values.resize(sample.Size());
    for (size_t i = 0; i != places.size(); ++i) {
      codes.values[i] =
        static_cast<uint64_t>(static_cast<double>(places[i]) * scale);
    }
    auto child_outlook = Child(outlook, size);
    child_outlook.changes = outlook.changes;
    NumberConfig inner = _config;
    inner.off |= 1U << static_cast<unsigned>(NumberKind::Dictionary) |
                 1U << static_cast<unsigned>(NumberKind::Cut) |
                 1U << static_cast<unsigned>(NumberKind::Runs) |
                 1U << static_cast<unsigned>(NumberKind::Patch);
    Estimator deeper{inner, _directory};
    const bool dense =
      outlook.dense || numbered.values.back() - numbered.values.front() + 1 ==
                         numbered.values.size();
    if (!dense) {
      const auto by_value = deeper.Best(codes, child_outlook, depth - 1);
      to.push_back({.kind = NumberKind::Dictionary,
                    .bits = entries + by_value.bits,
                    .nanos = ReadNanos::kDictionary + by_value.nanos});
    }
    std::vector<uint32_t> order(counts.size());
    absl::c_iota(order, 0U);
    absl::c_stable_sort(
      order, [&](uint32_t a, uint32_t b) { return counts[a] > counts[b]; });
    size_t often = 0;
    while (often != order.size() && often < 64 && counts[order[often]] > 2) {
      ++often;
    }
    if (often >= 2) {
      std::vector<uint64_t> ranks(order.size());
      for (size_t i = 0; i != order.size(); ++i) {
        ranks[order[i]] =
          i < often
            ? i
            : often + static_cast<uint64_t>(
                        static_cast<double>(i - often) *
                        (distinct - static_cast<double>(often)) /
                        std::max(1.0, seen - static_cast<double>(often)));
      }
      for (size_t i = 0; i != places.size(); ++i) {
        codes.values[i] = ranks[places[i]];
      }
      const auto by_count = deeper.BestLeaf(codes);
      to.push_back({.kind = NumberKind::Dictionary,
                    .bits = entries + by_count.bits,
                    .nanos = ReadNanos::kDictionary + by_count.nanos,
                    .frequent = true});
    }
  }

  void AddLists(const Sample& sample, const Numbered& numbered,
                const Outlook& outlook, unsigned depth,
                std::vector<Option>& to) {
    Sample index;
    Sample entries;
    index.ends = sample.ends;
    index.share = sample.share;
    index.idle = sample.idle;
    entries.share = sample.share;
    index.values.resize(sample.Size());
    const size_t words = numbered.values.size() / 64 + 1;
    std::vector<uint64_t> mask(words);
    std::vector<uint32_t> before(words);
    size_t from = 0;
    for (const uint32_t end : sample.ends) {
      absl::c_fill(mask, 0);
      for (size_t i = from; i != end; ++i) {
        const uint32_t place = numbered.places[i];
        mask[place / 64] |= uint64_t{1} << place % 64;
      }
      uint32_t rank = 0;
      for (size_t w = 0; w != words; ++w) {
        before[w] = rank;
        for (uint64_t word = mask[w]; word != 0; word &= word - 1) {
          entries.values.push_back(
            numbered
              .values[w * 64 + static_cast<size_t>(std::countr_zero(word))]);
          ++rank;
        }
      }
      entries.ends.push_back(static_cast<uint32_t>(entries.values.size()));
      for (size_t i = from; i != end; ++i) {
        const uint32_t place = numbered.places[i];
        const uint64_t below = (uint64_t{1} << place % 64) - 1;
        index.values[i] =
          before[place / 64] +
          static_cast<uint32_t>(std::popcount(mask[place / 64] & below));
      }
      from = end;
    }
    const double share = Share(sample, static_cast<double>(entries.Size()),
                               static_cast<double>(numbered.in_halves));
    const auto values =
      Best(entries, Child(outlook, share * static_cast<double>(outlook.size)),
           std::min(depth - 1, 1U));
    const auto places = BestLeaf(index);
    to.push_back(
      {.kind = NumberKind::Lists,
       .bits = share * values.bits + places.bits + 0.015,
       .nanos = ReadNanos::kLists + share * values.nanos + places.nanos});
  }

  void AddTuples(const Sample& sample, const Numbered& numbered,
                 const Outlook& outlook, std::vector<Option>& to) {
    const auto& counts = numbered.counts;
    const auto& codes = numbered.places;
    if (counts.size() > 16 || counts.size() < 2 ||
        !_config.Allows(NumberKind::Tuples)) {
      return;
    }
    for (unsigned log2 = 1; log2 != 4; ++log2) {
      const size_t arity = size_t{1} << log2;
      const size_t count = codes.size() / arity;
      std::vector<uint32_t> tuples(count);
      for (size_t i = 0; i != count; ++i) {
        for (size_t j = 0; j != arity; ++j) {
          tuples[i] = tuples[i] << 4 | codes[i * arity + j];
        }
      }
      SortNumbers(tuples);
      std::vector<uint32_t> times;
      for (size_t i = 0; i != count;) {
        size_t j = i;
        while (j != count && tuples[j] == tuples[i]) {
          ++j;
        }
        times.push_back(static_cast<uint32_t>(j - i));
        i = j;
      }
      absl::c_sort(times, std::greater<>{});
      const auto once = static_cast<double>(absl::c_count(times, 1U));
      const double unseen =
        sample.share < 1 ? once * (1 / sample.share - 1) * 0.5 : 0;
      if (times.size() * 4 > count) {
        break;
      }
      double bits = 0;
      double least = 1;
      for (size_t i = 0; i != times.size(); ++i) {
        const double part =
          static_cast<double>(times[i]) / static_cast<double>(count);
        bits += part * std::max(least, std::log2(1 / part) + 0.05);
      }
      const double table =
        (static_cast<double>(times.size()) + unseen) *
        static_cast<double>(arity * (WidthOf(counts.size()) + 1));
      to.push_back(
        {.kind = NumberKind::Tuples,
         .bits = (bits + sample.idle) / static_cast<double>(arity) +
                 table / static_cast<double>(outlook.size) + 0.01,
         .nanos = ReadNanos::kTuples + kCoded / static_cast<double>(arity),
         .log2 = static_cast<uint8_t>(log2)});
    }
  }

  void AddStride(const Sample& sample, const Leaf& leaf, unsigned depth,
                 std::vector<Option>& to) {
    if (leaf.bits < kFewBits || !_config.Allows(NumberKind::Stride)) {
      return;
    }
    const auto piece = std::span{sample.values}.first(
      std::min<size_t>(sample.ends[0], kRowsForStride));
    const size_t n = piece.size();
    const auto repeats = [&](size_t stride) {
      size_t equal = 0;
      for (size_t i = 2 * stride; i < n; ++i) {
        equal += piece[i] - piece[i - stride] ==
                     piece[i - stride] - piece[i - 2 * stride]
                   ? 1
                   : 0;
      }
      return equal;
    };
    size_t best = 0;
    const size_t steady = repeats(1);
    size_t most = std::max(n / 4, steady);
    for (size_t stride = 2; stride <= 64 && 4 * stride < n; ++stride) {
      const size_t equal = repeats(stride);
      if (equal > most + n / 64) {
        most = equal;
        best = stride;
      }
    }
    if (best != 0) {
      AddSteps(sample, leaf, best, depth, to);
    }
    if (steady > n / 4 && (leaf.kind == NumberKind::Delta ||
                           leaf.kind == NumberKind::DeltaBins)) {
      AddSteps(sample, leaf, 1, depth, to);
    }
  }

  void AddSteps(const Sample& sample, const Leaf& leaf, size_t stride,
                unsigned depth, std::vector<Option>& to) {
    Sample steps;
    steps.share = sample.share;
    steps.idle = sample.idle;
    int64_t least = std::numeric_limits<int64_t>::max();
    sample.ForEachPiece([&](std::span<const uint64_t> from) {
      for (size_t i = stride; i < from.size(); ++i) {
        const uint64_t step = from[i] - from[i - stride];
        least = std::min(least, static_cast<int64_t>(step));
        steps.values.push_back(step);
      }
      steps.ends.push_back(static_cast<uint32_t>(steps.values.size()));
    });
    for (auto& value : steps.values) {
      value -= static_cast<uint64_t>(least);
    }
    NumberConfig inner = _config;
    inner.off |= 1U << static_cast<unsigned>(NumberKind::Stride);
    Estimator deeper{inner, _directory};
    const auto child =
      deeper.Best(steps, {.size = steps.Size() * 8, .changes = 1}, depth - 1);
    to.push_back({.kind = NumberKind::Stride,
                  .bits = child.bits + static_cast<double>(stride) * leaf.bits /
                                         static_cast<double>(kBlockRows),
                  .nanos = ReadNanos::Stride(stride) + child.nanos,
                  .stride = static_cast<uint32_t>(stride)});
  }

  struct CutAt {
    uint64_t base;
    uint64_t unit;
    double score = 0;
  };

  struct Halves {
    Sample high;
    Sample low;
    uint64_t rest = 0;
  };

  static Halves Split(const Sample& sample, const CutAt& cut) {
    Halves halves;
    halves.high.ends = sample.ends;
    halves.high.share = sample.share;
    halves.high.idle = sample.idle;
    halves.low.ends = sample.ends;
    halves.low.share = sample.share;
    halves.low.idle = sample.idle;
    const size_t n = sample.Size();
    halves.high.values.resize(n);
    halves.low.values.resize(n);
    const auto split = [&](auto divide) IRS_FORCE_INLINE {
      for (size_t i = 0; i != n; ++i) {
        const uint64_t from = sample.values[i] - cut.base;
        const uint64_t part = divide(from);
        const uint64_t left = from - part * cut.unit;
        halves.high.values[i] = part;
        halves.low.values[i] = left;
        halves.rest |= left;
      }
    };
    if (std::has_single_bit(cut.unit)) {
      split([shift = std::countr_zero(cut.unit)](uint64_t value) {
        return value >> shift;
      });
    } else {
      split([unit = cut.unit](uint64_t value) { return value / unit; });
    }
    return halves;
  }

  static double ClassBits(const std::array<uint32_t, 65>& widths,
                          double n) noexcept {
    double bits = 0;
    for (unsigned width = 0; width != widths.size(); ++width) {
      if (widths[width] != 0) {
        bits +=
          widths[width] * (static_cast<double>(kLog2[static_cast<size_t>(n)]) -
                           static_cast<double>(kLog2[widths[width]]) +
                           (width == 0 ? 0 : width - 1));
      }
    }
    return bits / n;
  }

  double RoughScore(const Sample& sample) const noexcept {
    std::array<uint32_t, 65> widths{};
    std::array<uint32_t, 65> steps{};
    double narrow = 0;
    size_t changes = 0;
    uint64_t all_least = std::numeric_limits<uint64_t>::max();
    uint64_t all_most = 0;
    sample.ForEachPiece([&](std::span<const uint64_t> piece) {
      const auto [low, high] = absl::c_minmax_element(piece);
      const uint64_t least = *low;
      all_least = std::min(all_least, least);
      all_most = std::max(all_most, *high);
      narrow += static_cast<double>(piece.size()) * WidthOf(*high - least);
      for (const uint64_t value : piece) {
        ++widths[WidthOf(value - least)];
      }
      for (size_t i = 1; i != piece.size(); ++i) {
        const auto step = static_cast<int64_t>(piece[i] - piece[i - 1]);
        ++steps[WidthOf(static_cast<uint64_t>(step << 1 ^ step >> 63))];
        changes += step != 0 ? 1 : 0;
      }
    });
    const auto n = static_cast<double>(sample.Size());
    const double change = static_cast<double>(changes) / n;
    const double values = ClassBits(widths, n);
    double repeated = kFar;
    if (values > 1) {
      const Numbered numbered{sample, all_least, all_most};
      double entropy = 0;
      double once = 0;
      for (const uint32_t count : numbered.counts) {
        entropy -= count * static_cast<double>(kLog2[count]);
        once += count == 1 ? 1 : 0;
      }
      repeated = entropy / n + std::log2(n) + once / n * values +
                 (ReadNanos::kDictionary + kBinned) / _price;
    }
    return std::min({repeated, narrow / n + ReadNanos::Packed(0) / _price,
                     values + kBinned / _price,
                     ClassBits(steps, n) + (kBinned + ReadNanos::kSum) / _price,
                     PlacesBits(change) +
                       std::min(values, change * narrow / n) +
                       ReadNanos::Runs(change) / _price});
  }

  static Sample FewOf(const Sample& sample) {
    constexpr size_t kFew = 1024;
    if (sample.Size() <= kFew) {
      return sample;
    }
    Sample few;
    few.share = sample.share;
    few.idle = sample.idle;
    const size_t each = kFew / sample.ends.size();
    sample.ForEachPiece([&](std::span<const uint64_t> piece) {
      const auto part = piece.first(std::min(each, piece.size()));
      few.values.insert(few.values.end(), part.begin(), part.end());
      few.ends.push_back(static_cast<uint32_t>(few.values.size()));
    });
    return few;
  }

  void AddCut(const Sample& sample, const CutAt& cut, const Outlook& outlook,
              unsigned depth, std::vector<Option>& to) {
    const auto halves = Split(sample, cut);
    NumberConfig inner = _config;
    inner.off |= 1U << static_cast<unsigned>(NumberKind::Cut);
    Estimator deeper{inner, _directory};
    const auto child = Child(outlook, static_cast<double>(outlook.size));
    const auto a = deeper.Best(halves.high, child, depth - 1);
    Option b;
    if (halves.rest != 0) {
      b = deeper.Best(halves.low, child, std::min(depth - 1, 1U));
    }
    to.push_back({.kind = NumberKind::Cut,
                  .bits = a.bits + b.bits + 0.001,
                  .nanos = ReadNanos::kCut + a.nanos + b.nanos,
                  .unit = cut.unit,
                  .base = cut.base});
  }

  void AddCuts(const Sample& sample, const Leaf& leaf, const Outlook& outlook,
               unsigned depth, double best, std::vector<Option>& to) {
    if (!_config.Allows(NumberKind::Cut) || leaf.bits < 2) {
      return;
    }
    auto cuts = CutsOf(sample, leaf, outlook);
    if (cuts.empty()) {
      return;
    }
    const auto few = FewOf(sample);
    for (auto& cut : cuts) {
      const auto halves = Split(few, cut);
      cut.score = RoughScore(halves.high) +
                  (halves.rest == 0 ? 0 : RoughScore(halves.low)) +
                  ReadNanos::kCut / _price;
    }
    std::ranges::swap(cuts.front(), *absl::c_min_element(
                                      cuts, [](const CutAt& a, const CutAt& b) {
                                        return a.score < b.score;
                                      }));
    if (cuts.front().score <= kCutSlack * best) {
      AddCut(sample, cuts.front(), outlook, depth, to);
    }
  }

  std::vector<CutAt> CutsOf(const Sample& sample, const Leaf& leaf,
                            const Outlook& outlook) const {
    std::vector<CutAt> cuts;
    const uint64_t least = leaf.least;
    const uint64_t most = leaf.most;
    if (!outlook.floats) {
      const auto [unit, base] = CommonUnit(sample.values);
      if (unit > 1 && most / unit != least / unit) {
        cuts.push_back({least - (least - base) % unit, unit});
      }
    }
    if (outlook.type_bits < 32 || leaf.bits < 10) {
      return cuts;
    }
    if (outlook.type_bits == 64 && !outlook.floats) {
      for (const uint64_t day :
           {uint64_t{86400}, uint64_t{86400000}, uint64_t{86400000000}}) {
        if (most / day != least / day && (most - least) / day < 40000 &&
            (cuts.empty() || cuts.front().unit != day)) {
          cuts.push_back({0, day});
          break;
        }
      }
    }
    std::array<uint32_t, 64> flips{};
    for (size_t i = 1; i < sample.Size(); i += 4) {
      uint64_t changed = sample.values[i] ^ sample.values[i - 1];
      for (; changed != 0; changed &= changed - 1) {
        ++flips[static_cast<size_t>(std::countr_zero(changed))];
      }
    }
    const auto often = static_cast<uint32_t>(sample.Size() / 4 * 2 / 5);
    unsigned shift = 0;
    while (shift != 63 && flips[shift] < often &&
           (shift == 0 || flips[shift] == 0)) {
      ++shift;
    }
    while (shift != 63 && flips[shift] >= often) {
      ++shift;
    }
    while (shift != 63 && flips[shift] == 0) {
      ++shift;
    }
    unsigned from_top = WidthOf(most ^ least);
    while (from_top != 0 && flips[from_top - 1] < often) {
      --from_top;
    }
    unsigned last = 0;
    for (const unsigned at : {shift, from_top, outlook.type_bits / 2}) {
      if (at >= 8 && at + 4 <= outlook.type_bits && at != last &&
          most >> at != least >> at) {
        cuts.push_back({0, uint64_t{1} << at});
        last = at;
      }
    }
    return cuts;
  }

  void AddDecimals(const Sample& sample, const Outlook& outlook, unsigned depth,
                   std::vector<Option>& to);

  static std::pair<uint64_t, uint64_t> CommonUnit(
    std::span<const uint64_t> values) {
    constexpr size_t kGaps = 256;
    const size_t step = OddStep(values.size(), kGaps);
    std::vector<uint64_t> found;
    uint64_t last_gap = 0;
    for (size_t i = step; i < values.size(); i += step) {
      const uint64_t a = values[i];
      const uint64_t b = values[i - step];
      if (a == b) {
        continue;
      }
      const uint64_t gap = a > b ? a - b : b - a;
      if (last_gap != 0) {
        found.push_back(std::gcd(gap, last_gap));
      }
      last_gap = gap;
    }
    if (found.size() < 16) {
      return {0, 0};
    }
    SortNumbers(found);
    uint64_t unit = 0;
    size_t most = found.size() / 3;
    for (size_t i = 0; i != found.size();) {
      size_t j = i;
      while (j != found.size() && found[j] == found[i]) {
        ++j;
      }
      if (found[i] > 1 && j - i > most) {
        most = j - i;
        unit = found[i];
      }
      i = j;
    }
    if (unit == 0) {
      return {0, 0};
    }
    std::vector<uint64_t> rests;
    for (size_t i = 0; i < values.size(); i += step) {
      rests.push_back(values[i] % unit);
    }
    SortNumbers(rests);
    size_t longest = 0;
    uint64_t usual = 0;
    for (size_t i = 0; i != rests.size();) {
      size_t j = i;
      while (j != rests.size() && rests[j] == rests[i]) {
        ++j;
      }
      if (j - i > longest) {
        longest = j - i;
        usual = rests[i];
      }
      i = j;
    }
    if (unit == 2 && longest * 10 < rests.size() * 9) {
      return {0, 0};
    }
    return {unit, usual};
  }

  const NumberConfig& _config;
  double _price;
  double _directory;
  std::vector<uint64_t> _picks;
};

template<typename F>
double SmallestDivisor(F value, double most) noexcept {
  const double x = std::fabs(static_cast<double>(value));
  if (!(x < 1e15)) {
    return 0;
  }
  const auto target = static_cast<F>(x);
  double h0 = 0;
  double h1 = 1;
  double k0 = 1;
  double k1 = 0;
  double rest = x;
  for (int i = 0; i != 48; ++i) {
    const double whole = std::floor(rest);
    const double h2 = whole * h1 + h0;
    const double k2 = whole * k1 + k0;
    if (k2 > most || h2 > 0x1p51) {
      return 0;
    }
    h0 = std::exchange(h1, h2);
    k0 = std::exchange(k1, k2);
    if (static_cast<F>(h1 / k1) == target) {
      return k1;
    }
    const double part = rest - whole;
    if (part < 1e-300) {
      return 0;
    }
    rest = 1 / part;
  }
  return 0;
}

template<typename F>
std::vector<DecimalStep> StepsFor(const std::vector<F>& picks) {
  std::vector<DecimalStep> steps;
  const auto failures = [&](const DecimalStep& step) {
    size_t failed = 0;
    int64_t n = 0;
    for (const F value : picks) {
      failed += IsWhole(step, value, n) ? 0 : 1;
    }
    return failed;
  };
  const unsigned highest = sizeof(F) == 8 ? 18 : 10;
  std::array<uint32_t, 20> digits{};
  for (const F value : picks) {
    unsigned places = 0;
    int64_t n = 0;
    while (places <= highest &&
           !IsWhole({DecimalForm::Divisor, 0, 0, kPowers[places]}, value, n)) {
      ++places;
    }
    ++digits[places];
  }
  size_t above = picks.size();
  unsigned places = 0;
  for (; places <= highest; ++places) {
    above -= digits[places];
    if (above * 20 <= picks.size()) {
      break;
    }
  }
  if (places <= highest) {
    DecimalStep best;
    size_t least = picks.size();
    for (unsigned factor = 0; places + factor <= highest + 4; ++factor) {
      const DecimalStep step{DecimalForm::Powers,
                             static_cast<uint8_t>(places + factor),
                             static_cast<uint8_t>(factor), 1};
      const size_t failed = failures(step);
      if (failed < least) {
        least = failed;
        best = step;
        if (failed <= above) {
          break;
        }
      }
    }
    if (least * 5 < picks.size()) {
      steps.push_back(best);
    }
    if (least * 50 > picks.size()) {
      steps.push_back({DecimalForm::Divisor, 0, 0, kPowers[places]});
    }
    return steps;
  }
  std::vector<double> divisors;
  for (const F value : picks) {
    const double divisor = SmallestDivisor(value, sizeof(F) == 8 ? 1e12 : 1e6);
    if (divisor >= 1) {
      divisors.push_back(divisor);
    }
  }
  if (divisors.size() * 2 < picks.size()) {
    return steps;
  }
  absl::c_sort(divisors);
  uint64_t common = 1;
  for (size_t i = 0; i != divisors.size();) {
    size_t j = i;
    while (j != divisors.size() && divisors[j] == divisors[i]) {
      ++j;
    }
    if (j - i >= 2) {
      const auto divisor = static_cast<uint64_t>(divisors[i]);
      const uint64_t joined = common / std::gcd(common, divisor);
      if (static_cast<double>(joined) * divisors[i] > 1e12) {
        break;
      }
      common = joined * divisor;
    }
    i = j;
  }
  if (common > 1) {
    const DecimalStep step{DecimalForm::Divisor, 0, 0,
                           static_cast<double>(common)};
    if (failures(step) * 5 < picks.size()) {
      steps.push_back(step);
    }
  }
  return steps;
}

void Estimator::AddDecimals(const Sample& sample, const Outlook& outlook,
                            unsigned depth, std::vector<Option>& to) {
  if (!_config.Allows(NumberKind::Decimal)) {
    return;
  }
  const auto add = [&]<typename F, typename Bits> {
    std::vector<F> picks;
    const size_t step = OddStep(sample.Size(), 256);
    for (size_t i = 0; i < sample.Size(); i += step) {
      const auto value = std::bit_cast<F>(static_cast<Bits>(sample.values[i]));
      if (std::isfinite(value) && value != 0) {
        picks.push_back(value);
      }
    }
    if (picks.empty()) {
      return;
    }
    for (const auto& way : StepsFor(picks)) {
      Sample whole;
      whole.ends = sample.ends;
      whole.share = sample.share;
      whole.idle = sample.idle;
      std::vector<int64_t> numbers(sample.Size());
      int64_t least = std::numeric_limits<int64_t>::max();
      size_t failed = 0;
      int64_t last = 0;
      for (size_t i = 0; i != numbers.size(); ++i) {
        int64_t n = 0;
        if (!IsWhole(way, std::bit_cast<F>(static_cast<Bits>(sample.values[i])),
                     n)) {
          ++failed;
          n = last;
        }
        numbers[i] = n;
        last = n;
        least = std::min(least, n);
      }
      whole.values.resize(numbers.size());
      for (size_t i = 0; i != numbers.size(); ++i) {
        whole.values[i] = static_cast<uint64_t>(numbers[i] - least);
      }
      const double share =
        static_cast<double>(failed) / static_cast<double>(sample.Size());
      const auto child =
        Best(whole,
             {.size = outlook.size,
              .changes = outlook.changes == Outlook::kUnknown || failed != 0
                           ? Outlook::kUnknown
                           : outlook.changes,
              .type_bits = 64},
             depth);
      to.push_back(
        {.kind = NumberKind::Decimal,
         .bits = child.bits + PlacesBits(share) + share * outlook.type_bits,
         .nanos = child.nanos + ReadNanos::kPlace * share +
                  (way.form == DecimalForm::Divisor ? ReadNanos::kDivisor
                                                    : ReadNanos::kPowers),
         .step = way});
    }
  };
  if (outlook.type_bits == 64) {
    add.template operator()<double, uint64_t>();
  } else if (outlook.type_bits == 32) {
    add.template operator()<float, uint32_t>();
  }
}

}  // namespace

double Sample::Changes() const noexcept {
  size_t changes = 0;
  size_t pairs = 0;
  ForEachPiece([&](std::span<const uint64_t> piece) {
    pairs += piece.size() - 1;
    for (size_t i = 1; i != piece.size(); ++i) {
      changes += piece[i] != piece[i - 1] ? 1 : 0;
    }
  });
  return pairs == 0 ? 1
                    : static_cast<double>(changes) / static_cast<double>(pairs);
}

double PlacesBits(double share) noexcept {
  const auto count = static_cast<size_t>(share * kBlockRows);
  const size_t next = std::min<size_t>(count + 1, kBlockRows);
  const double part = share * kBlockRows - static_cast<double>(count);
  const auto bits = [](size_t at) {
    return 8.0 * kFullShapes[at].bytes / static_cast<double>(kBlockRows);
  };
  return bits(count) * (1 - part) + bits(next) * part + 0.012;
}

BinChoice SplitBins(std::span<const uint64_t> sorted, size_t room,
                    size_t most_cuts, double price) {
  const size_t n = sorted.size();
  SDB_ASSERT(n <= kMostPicks && most_cuts <= kMostCuts);
  std::array<uint32_t, kMostCuts + 1> cuts;
  size_t m = 0;
  cuts[0] = 0;
  for (size_t at = 0; at != n;) {
    const size_t left = most_cuts - m;
    const size_t step = std::max<size_t>(1, (n - at + left - 1) / left);
    size_t to = std::min(n, at + step);
    const uint64_t value = sorted[to - 1];
    size_t low = to - 1;
    while (low != at && sorted[low - 1] == value) {
      --low;
    }
    while (to != n && sorted[to] == value) {
      ++to;
    }
    if (low != at && (to - low) * 2 >= step && m + 2 <= most_cuts) {
      to = low;
    }
    cuts[++m] = static_cast<uint32_t>(to);
    at = to;
  }
  const auto penalty = static_cast<float>(price);
  const auto cost = [&](size_t from, size_t to) IRS_FORCE_INLINE {
    const size_t count = cuts[to] - cuts[from];
    const unsigned width = WidthOf(sorted[cuts[to] - 1] - sorted[cuts[from]]);
    return static_cast<float>(count) *
             (static_cast<float>(width) + kLog2[n] - kLog2[count]) +
           penalty;
  };
  std::array<float, kMostCuts + 1> best;
  std::array<uint16_t, kMostCuts + 1> from;
  best[0] = 0;
  for (size_t to = 1; to <= m; ++to) {
    float least = std::numeric_limits<float>::max();
    size_t taken = 0;
    for (size_t at = 0; at != to; ++at) {
      const float total = best[at] + cost(at, to);
      taken = total < least ? at : taken;
      least = std::min(total, least);
    }
    best[to] = least;
    from[to] = static_cast<uint16_t>(taken);
  }
  std::vector<uint16_t> edges;
  for (size_t to = m; to != 0; to = from[to]) {
    edges.push_back(static_cast<uint16_t>(to));
  }
  edges.push_back(0);
  absl::c_reverse(edges);
  float bits = best[m];
  const size_t k = edges.size() - 1;
  if (k > room) {
    constexpr float kNever = std::numeric_limits<float>::max();
    std::vector<float> last(k + 1, kNever);
    std::vector<std::vector<uint16_t>> ways;
    last[0] = 0;
    for (size_t bins = 1; bins <= room; ++bins) {
      std::vector<float> next(k + 1, kNever);
      auto& way = ways.emplace_back(k + 1);
      for (size_t to = bins; to <= k; ++to) {
        for (size_t at = bins - 1; at != to; ++at) {
          if (last[at] == kNever) {
            continue;
          }
          const float total = last[at] + cost(edges[at], edges[to]);
          if (total < next[to]) {
            next[to] = total;
            way[to] = static_cast<uint16_t>(at);
          }
        }
      }
      last = std::move(next);
    }
    bits = last[k];
    std::vector<uint16_t> kept{edges[k]};
    size_t to = k;
    for (size_t bins = room; bins-- != 0;) {
      to = ways[bins][to];
      kept.push_back(edges[to]);
    }
    absl::c_reverse(kept);
    edges = std::move(kept);
  }
  BinChoice choice;
  choice.lows.push_back(sorted[0]);
  for (size_t i = 1; i + 1 != edges.size(); ++i) {
    const size_t at = cuts[edges[i]];
    const uint64_t low = sorted[at];
    const uint64_t top = sorted[at - 1];
    const uint64_t end = sorted[cuts[edges[i + 1]] - 1];
    const auto before = static_cast<double>(at - cuts[edges[i - 1]]);
    const auto after = static_cast<double>(cuts[edges[i + 1]] - at);
    const uint64_t from = choice.lows.back();
    const double stretch_before =
      before * (WidthOf(low - 1 - from) - WidthOf(top - from));
    const double stretch_after =
      after * (WidthOf(end - top - 1) - WidthOf(end - low));
    choice.lows.push_back(stretch_after <= stretch_before ? top + 1 : low);
  }
  choice.bits = (bits - penalty * static_cast<float>(choice.lows.size())) /
                  static_cast<float>(n) +
                0.03;
  return choice;
}

std::vector<Option> Estimate(const Sample& sample, const Outlook& outlook,
                             const NumberConfig& config, unsigned depth) {
  const double directory =
    16.0 / static_cast<double>(std::min<size_t>(outlook.size, kBlockRows)) +
    64.0 / static_cast<double>(std::max<size_t>(outlook.size, 1));
  const double busy = 1 / (1 + sample.idle);
  NumberConfig inner = config;
  inner.bit_price *= busy;
  Estimator estimator{inner, directory};
  std::vector<Option> options;
  estimator.Options(sample, outlook, std::min(depth, 2U), options);
  for (auto& option : options) {
    option.bits *= busy;
  }
  absl::c_stable_sort(options, [&](const Option& a, const Option& b) {
    return a.Score(config.bit_price) < b.Score(config.bit_price);
  });
  return options;
}

}  // namespace irs::encoding
