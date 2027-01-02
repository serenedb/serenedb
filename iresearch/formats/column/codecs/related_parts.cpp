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

#include "iresearch/formats/column/codecs/related_parts.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/number_bounds.hpp"
#include "iresearch/formats/column/codecs/number_config.hpp"
#include "iresearch/formats/column/codecs/number_types.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/encoding/block_bounds.hpp"
#include "iresearch/utils/encoding/number_estimate.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
#include "iresearch/utils/encoding/sampling.hpp"
#include "iresearch/utils/encoding/shared_index.hpp"

namespace irs::codecs {
namespace {

using encoding::BlocksOf;
using encoding::Buffer;
using encoding::kBlockRows;
using encoding::PartCursor;
using encoding::RowsOf;
using encoding::SharedIndex;

inline constexpr size_t kSampledBlocks = 4;
inline constexpr size_t kEstimatedBlocks = 8;
inline constexpr size_t kMostSampled = kSampledBlocks * kBlockRows;
inline constexpr size_t kSampleWords = kMostSampled / 64;
inline constexpr size_t kPartners = 2;
inline constexpr size_t kLeastBytes = 256;
inline constexpr double kLeastSaved = 512;
inline constexpr double kPromising = 0.6;
inline constexpr double kPromisingBeside = 0.85;
inline constexpr double kPromisingStarts = 0.95;
inline constexpr double kReadAloneCompact = 0.5;
inline constexpr size_t kNearInBlock = 32;
inline constexpr size_t kNear = kSampledBlocks * kNearInBlock;
inline constexpr double kLeastShare = 0.001;
inline constexpr double kPlaceBits = 5;
inline constexpr uint32_t kMissing = ~uint32_t{0};
inline constexpr double kNever = std::numeric_limits<double>::infinity();
inline constexpr uint64_t kScatter = 0x9E3779B97F4A7C15;

enum class Role : uint8_t {
  Free,
  Source,
  Dependent,
};

enum class Over : uint8_t {
  Runs,
  Values,
  Distance,
};

struct Column {
  EncodedPart* part;
  size_t begin = 0;
  size_t end = 0;
  size_t entries = 0;
  size_t texts = 0;
  NullsIn nulls = NullsIn::Nowhere;
  std::span<const byte_type> bounds;
  Role role = Role::Free;
  bool whole = false;
  double changes = 0;
  std::array<SharedIndex, 2> over;
  std::array<uint64_t, kNear> near{};
  std::array<uint64_t, kSampleWords> changed{};
  std::vector<uint32_t> ids;

  const SharedIndex& IndexOver(Over what) const noexcept {
    SDB_ASSERT(what != Over::Distance);
    return over[static_cast<size_t>(what)];
  }

  size_t EndOf(Over what) const noexcept {
    return what == Over::Distance ? end : IndexOver(what).end;
  }

  double Bits() const noexcept { return 8 * static_cast<double>(end - begin); }
};

struct Partner {
  size_t source;
  Over over;
  double bits;
};

struct Pair {
  size_t source;
  size_t dependent;
  Over over;
  double saved;
};

template<typename U>
struct DecodedRows {
  ScratchVector<U> values;
  std::vector<uint8_t> any;
  std::vector<uint32_t> nulls;
};

template<typename F>
decltype(auto) WithStored(const Column& column, F&& f) {
  if (column.part->kind == Kind::Texts) {
    return f.template operator()<uint32_t>(uint32_t{0});
  }
  return Resolve<NumericAxis>(
    column.part->physical, [&]<typename T> -> decltype(auto) {
      return f.template operator()<StoredOf<T>>(kBias<T>);
    });
}

bool OneNumberPerRow(duckdb::PhysicalType physical) {
  return Resolve<NumericAxis>(physical,
                              []<typename T> { return kOneNumber<T>; });
}

bool IsWhole(duckdb::PhysicalType physical) {
  return Resolve<NumericAxis>(physical, []<typename T> {
    return kOneNumber<T> && std::is_integral_v<T>;
  });
}

std::span<const byte_type> BytesOf(const EncodedPart& part) noexcept {
  return {part.bytes.data(), part.size};
}

template<typename U>
class StoredRows {
 public:
  StoredRows(const Column& column, U bias)
    : _rows{column.part->rows}, _bias{bias} {
    if (column.part->kind == Kind::Plain) {
      _plain = column.part->bytes.data();
      return;
    }
    PartCursor in{BytesOf(*column.part)};
    in.Advance(column.begin);
    _numbers = encoding::OpenNumbers<U>(in, _rows);
    _nulls.Open(column.nulls, _numbers.get(), in, _rows);
  }

  void Read(size_t block, U* out) {
    if (!_plain) {
      _numbers->Read(block, out);
      return;
    }
    const size_t rows = RowsOf(block, _rows);
    std::memcpy(out, _plain + block * kBlockRows * sizeof(U), rows * sizeof(U));
    for (size_t i = 0; i != rows; ++i) {
      out[i] = static_cast<U>(out[i] - _bias);
    }
  }

  const uint64_t* Valid(size_t block) { return _nulls.Valid(block); }

 private:
  uint64_t _rows;
  U _bias;
  const byte_type* _plain = nullptr;
  encoding::NumbersPtr<U> _numbers;
  RowNulls _nulls;
};

class Relations {
 public:
  Relations(std::span<EncodedPart> parts, encoding::NumberWriter& numbers)
    : _parts{parts}, _numbers{numbers} {
    for (const auto& part : parts) {
      _rows = std::max(_rows, part.rows);
    }
  }

  void Run() {
    FindEqual();
    for (auto& part : _parts) {
      if (part.rows == _rows && part.source == EncodedPart::kAlone) {
        Open(part);
      }
    }
    if (_columns.size() > 1) {
      for (auto& column : _columns) {
        Sample(column);
      }
      FindPartners();
      Estimate();
      Assign();
    }
    LevelSizes();
  }

 private:
  void FindEqual() {
    std::vector<uint32_t> by_size;
    for (uint32_t i = 0; i != _parts.size(); ++i) {
      if (_parts[i].size >= kLeastBytes) {
        by_size.push_back(i);
      }
    }
    absl::c_stable_sort(by_size, [&](uint32_t a, uint32_t b) {
      return _parts[a].size < _parts[b].size;
    });
    for (size_t first = 0; first != by_size.size();) {
      const size_t size = _parts[by_size[first]].size;
      size_t end = first + 1;
      for (; end != by_size.size() && _parts[by_size[end]].size == size;
           ++end) {
        const auto same = std::find_if(
          by_size.begin() + static_cast<ptrdiff_t>(first),
          by_size.begin() + static_cast<ptrdiff_t>(end), [&](uint32_t other) {
            return IsEqual(_parts[other], _parts[by_size[end]]);
          });
        if (same != by_size.begin() + static_cast<ptrdiff_t>(end)) {
          Refer(_parts[by_size[end]], *same);
        }
      }
      first = end;
    }
  }

  static bool IsEqual(const EncodedPart& a, const EncodedPart& b) {
    return a.source == EncodedPart::kAlone && a.kind == b.kind &&
           a.rows == b.rows && a.pieces == b.pieces &&
           duckdb::GetTypeIdSize(a.physical) ==
             duckdb::GetTypeIdSize(b.physical) &&
           std::memcmp(a.bytes.data(), b.bytes.data(), a.size) == 0;
  }

  void Refer(EncodedPart& part, size_t source) {
    part.source = source;
    part.source_size = part.size;
    part.bytes.assign(1, PartHead{.nulls = NullsIn::Elsewhere}.Byte());
    part.size = 1;
    part.front_size = 1;
    _sources.push_back(source);
  }

  void Open(EncodedPart& part) {
    if (part.size < kLeastBytes) {
      return;
    }
    Column column{.part = &part, .end = part.size};
    PartCursor in{BytesOf(part)};
    PartHead head;
    if (part.kind == Kind::Texts) {
      head = PartHead::From(in.ReadByte());
      if (!head.dictionary) {
        return;
      }
      column.entries = in.ReadVarint();
      part.least = 0;
      part.most = column.entries - 1;
    } else if (part.kind == Kind::Numbers && OneNumberPerRow(part.physical)) {
      head = PartHead::From(in.ReadByte());
    } else if (part.kind != Kind::Plain) {
      return;
    }
    column.nulls = head.nulls;
    column.whole = part.kind != Kind::Texts && IsWhole(part.physical);
    if (part.kind != Kind::Plain) {
      column.begin = in.Position();
      WithStored(column, [&]<typename U>(U) { FindIndexes<U>(in, column); });
      FindBounds(head, column);
    }
    const size_t place = static_cast<size_t>(&part - _parts.data());
    column.role =
      absl::c_linear_search(_sources, place) ? Role::Source : Role::Free;
    _columns.push_back(std::move(column));
  }

  template<typename U>
  void FindIndexes(PartCursor in, Column& column) const {
    for (auto& index : encoding::IndexesOf<U>(in, _rows)) {
      const bool values =
        index.levels.back().kind == encoding::NumberKind::Dictionary;
      auto& best = column.over[values ? 1 : 0];
      if (index.size * 2 <= _rows && (best.size == 0 || index.end < best.end)) {
        best = std::move(index);
      }
    }
    encoding::OpenNumbers<U>(in, _rows);
    column.end = in.Position();
    auto& dense = column.over[1];
    const auto& part = *column.part;
    if (dense.size == 0 && part.least < part.most &&
        part.most - part.least < _rows / 2) {
      dense.size = part.most - part.least + 1;
      dense.end = column.end;
      dense.levels.push_back({
        .kind = encoding::NumberKind::Dictionary,
        .word = static_cast<uint8_t>(std::countr_zero(sizeof(U))),
        .offset = column.begin,
        .size = dense.size,
        .base = part.least,
      });
    }
    for (auto& level : dense.levels) {
      level.clamped = column.nulls == NullsIn::Values;
    }
  }

  static IRS_FORCE_INLINE bool Differ(uint32_t a, uint32_t b) noexcept {
    return a != b && a != kMissing && b != kMissing;
  }

  void FindBounds(const PartHead& head, Column& column) const {
    const auto bytes = BytesOf(*column.part);
    PartCursor in{bytes};
    in.Advance(column.end);
    if (head.nulls == NullsIn::RowSet) {
      encoding::RowSet nulls;
      nulls.Open(in, _rows);
    }
    const size_t from = in.Position();
    if (head.bounds) {
      encoding::BlockBounds bounds;
      bounds.Open(in, _rows);
    }
    column.bounds = bytes.subspan(from, in.Position() - from);
    if (head.dictionary) {
      in.Align();
      column.texts = in.Position();
    }
  }

  void Sample(Column& column) {
    const size_t blocks = BlocksOf(_rows);
    const size_t taken = std::min(blocks, kSampledBlocks);
    column.ids.reserve(kMostSampled);
    WithStored(column, [&]<typename U>(U bias) {
      StoredRows<U> rows{column, bias};
      U values[kBlockRows];
      for (size_t i = 0; i != taken; ++i) {
        const size_t block = i * blocks / taken;
        rows.Read(block, values);
        for (size_t at = 0; at != kNearInBlock; ++at) {
          const size_t step = RowsOf(block, _rows) / kNearInBlock;
          column.near[i * kNearInBlock + at] =
            values[step == 0 ? 0 : encoding::ScatteredAt(at, step)];
        }
        const auto* const valid = rows.Valid(block);
        for (size_t row = 0; row != RowsOf(block, _rows); ++row) {
          uint32_t id;
          if constexpr (sizeof(U) == sizeof(uint64_t)) {
            id = static_cast<uint32_t>(values[row] * kScatter >> 32);
          } else {
            id = values[row];
          }
          id -= id == kMissing ? 1 : 0;
          const bool there = !valid || (valid[row / 64] >> row % 64 & 1) != 0;
          column.ids.push_back(there ? id : kMissing);
        }
      }
    });
    size_t changes = 0;
    uint32_t last = kMissing;
    for (size_t i = 0; i != column.ids.size(); ++i) {
      const uint32_t id = column.ids[i];
      last = i % kBlockRows == 0 ? kMissing : last;
      const bool changed = Differ(id, last);
      column.changed[i / 64] |= uint64_t{changed} << i % 64;
      changes += changed ? 1 : 0;
      last = id == kMissing ? last : id;
    }
    column.changes = 1 + Whole(changes, column.ids.size());
  }

  double Whole(size_t sampled, size_t rows) const noexcept {
    return static_cast<double>(sampled) * static_cast<double>(_rows) /
           static_cast<double>(rows);
  }

  size_t FindBefore(const Column& column) {
    constexpr size_t kSlots = 4 * kMostSampled;
    _slots.assign(kSlots, 0);
    const auto& ids = column.ids;
    _before.resize(ids.size());
    size_t repeats = 0;
    for (uint32_t i = 0; i != ids.size(); ++i) {
      auto slot = static_cast<size_t>(uint64_t{ids[i]} * kScatter >> 50);
      while (_slots[slot] != 0 && ids[_slots[slot] - 1] != ids[i]) {
        slot = (slot + 1) % kSlots;
      }
      _before[i] = _slots[slot] == 0 ? i : _slots[slot] - 1;
      repeats += _slots[slot] == 0 ? 0 : 1;
      _slots[slot] = i + 1;
    }
    return repeats;
  }

  static double BitsOfValues(const Column& column) noexcept {
    const auto& runs = column.IndexOver(Over::Runs);
    return runs.size == 0 ? column.Bits()
                          : 8 * static_cast<double>(column.end - runs.end);
  }

  static double BitsEach(const Column& column) noexcept {
    return std::min<double>(
      BitsOfValues(column) / column.changes,
      8 * static_cast<double>(duckdb::GetTypeIdSize(column.part->physical)));
  }

  static double BitsGiven(const Column& column, double groups,
                          double others) noexcept {
    const double each = BitsEach(column);
    return groups * each + others * (each / 2 + kPlaceBits);
  }

  static double MostOthers(const Column& column, const SharedIndex& index,
                           double groups) noexcept {
    return (kPromising * column.Bits() - BitsBeside(column, index.end) -
            BitsGiven(column, groups, 0)) /
           (BitsEach(column) / 2 + kPlaceBits);
  }

  void Offer(size_t dependent, size_t source, Over over, double bits) {
    auto& partners = _partners[dependent];
    const auto& column = _columns[dependent];
    if (bits > PromisingFor(column, over) * column.Bits()) {
      return;
    }
    partners.push_back({source, over, bits});
    absl::c_sort(partners, [](const Partner& a, const Partner& b) {
      return a.bits != b.bits ? a.bits < b.bits : a.source < b.source;
    });
    if (partners.size() > kPartners) {
      partners.pop_back();
    }
  }

  static bool IsCompact(const Column& column) noexcept {
    return column.part->compression.kind == CompressionKind::Compact;
  }

  static double BitsBeside(const Column& column, size_t end) noexcept {
    return 8 * static_cast<double>(end) *
           (IsCompact(column) ? kReadAloneCompact : 1);
  }

  static double PromisingFor(const Column& column, Over over) noexcept {
    switch (over) {
      case Over::Runs:
        return IsCompact(column) ? kPromisingStarts : kPromising;
      case Over::Values:
        return kPromising;
      case Over::Distance:
        return kPromisingBeside;
    }
    SDB_UNREACHABLE();
  }

  static bool CanPay(const Column& column, const SharedIndex& index) noexcept {
    return index.size != 0 &&
           BitsBeside(column, index.end) < kPromising * column.Bits();
  }

  static bool CanStandBeside(const Column& column,
                             const Column& source) noexcept {
    return column.whole && source.whole && source.part->kind == Kind::Numbers &&
           BitsBeside(column, source.end) < kPromisingBeside * column.Bits();
  }

  static double BitsApart(const Column& column, const Column& source) noexcept {
    size_t bits = 0;
    uint64_t last = column.near[0] - source.near[0];
    for (size_t i = 1; i != kNear; ++i) {
      const uint64_t apart = column.near[i] - source.near[i];
      const uint64_t rise = apart - last;
      bits += static_cast<size_t>(
        std::bit_width(rise >> 63 == 0 ? rise : uint64_t{0} - rise));
      last = apart;
    }
    return static_cast<double>(bits) / (kNear - 1);
  }

  void FindPartners() {
    _partners.resize(_columns.size());
    const double all = absl::c_accumulate(
      _columns, 0.0,
      [](double sum, const Column& column) { return sum + column.Bits(); });
    const size_t sampled = _columns.front().ids.size();
    std::vector<double> over_starts(_columns.size() * _columns.size(), kNever);
    for (size_t source = 0; source != _columns.size(); ++source) {
      const auto& from = _columns[source];
      const auto& runs = from.IndexOver(Over::Runs);
      const auto& values = from.IndexOver(Over::Values);
      bool looked = false;
      size_t repeats = 0;
      for (size_t to = 0; to != _columns.size(); ++to) {
        const auto& column = _columns[to];
        if (to == source || column.role == Role::Source ||
            column.Bits() < kLeastShare * all) {
          continue;
        }
        if (CanPay(column, runs)) {
          size_t apart = 0;
          for (size_t word = 0; word != kSampleWords; ++word) {
            apart += static_cast<size_t>(
              std::popcount(column.changed[word] & ~from.changed[word]));
          }
          over_starts[source * _columns.size() + to] =
            BitsBeside(column, runs.end) +
            BitsGiven(column, from.changes, 2 * Whole(apart, sampled));
        }
        if (CanStandBeside(column, from)) {
          Offer(to, source, Over::Distance,
                BitsBeside(column, from.end) +
                  static_cast<double>(_rows) * BitsApart(column, from));
        }
        if (!CanPay(column, values)) {
          continue;
        }
        if (!looked) {
          looked = true;
          repeats = FindBefore(from);
        }
        if (repeats * 8 < sampled) {
          continue;
        }
        const auto groups = static_cast<double>(sampled - repeats);
        const double most = MostOthers(column, values, groups) *
                            static_cast<double>(repeats) /
                            static_cast<double>(_rows);
        size_t others = 0;
        const auto* const ids = column.ids.data();
        const auto* const before = _before.data();
        for (size_t i = 0;
             i != sampled && static_cast<double>(others) <= most;) {
          for (const size_t end = std::min(sampled, i + kBlockRows); i != end;
               ++i) {
            others += Differ(ids[i], ids[before[i]]) ? 1 : 0;
          }
        }
        if (static_cast<double>(others) <= most) {
          Offer(to, source, Over::Values,
                BitsBeside(column, values.end) +
                  BitsGiven(column, groups, Whole(others, repeats)));
        }
      }
    }
    OfferStarts(over_starts);
  }

  void OfferStarts(std::span<const double> bits) {
    const size_t size = _columns.size();
    const auto saved = [&](size_t source, size_t to) {
      const auto& column = _columns[to];
      return std::max(0.0, PromisingFor(column, Over::Runs) * column.Bits() -
                             bits[source * size + to]);
    };
    std::vector<uint8_t> settled(size);
    std::vector<uint8_t> follows(size);
    for (;;) {
      size_t best = size;
      double most = 0;
      for (size_t source = 0; source != size; ++source) {
        double all = 0;
        for (size_t to = 0; to != size && follows[source] == 0; ++to) {
          all += settled[to] == 0 ? saved(source, to) : 0;
        }
        best = all > most ? source : best;
        most = std::max(most, all);
      }
      if (best == size) {
        return;
      }
      settled[best] = 1;
      for (size_t to = 0; to != size; ++to) {
        if (settled[to] == 0 && saved(best, to) > 0) {
          _partners[to].push_back({best, Over::Runs, bits[best * size + to]});
          settled[to] = 1;
          follows[to] = 1;
        }
      }
    }
  }

  ScratchVector<uint32_t> GroupsOver(size_t source, Over over) const {
    const auto& column = _columns[source];
    return encoding::GroupsOf(BytesOf(*column.part), _rows,
                              column.IndexOver(over));
  }

  template<typename U>
  DecodedRows<U> Decode(const Column& column, U bias) const {
    StoredRows<U> rows{column, bias};
    DecodedRows<U> decoded;
    decoded.values.resize(BlocksOf(_rows) * kBlockRows);
    for (size_t block = 0; block != BlocksOf(_rows); ++block) {
      rows.Read(block, decoded.values.data() + block * kBlockRows);
      const auto* const valid = rows.Valid(block);
      if (!valid) {
        continue;
      }
      decoded.any.resize(_rows);
      for (size_t i = 0; i != RowsOf(block, _rows); ++i) {
        if ((valid[i / 64] >> i % 64 & 1) == 0) {
          decoded.any[block * kBlockRows + i] = 1;
          decoded.nulls.push_back(
            static_cast<uint32_t>(block * kBlockRows + i));
        }
      }
    }
    decoded.values.resize(_rows);
    return decoded;
  }

  static bool Floats(const Column& column) noexcept {
    return column.part->physical == duckdb::PhysicalType::FLOAT ||
           column.part->physical == duckdb::PhysicalType::DOUBLE;
  }

  void Estimate() {
    for (size_t to = 0; to != _columns.size(); ++to) {
      for (const auto& partner : _partners[to]) {
        if (partner.over == Over::Distance) {
          EstimateDistance(partner.source, to);
        }
      }
    }
    for (size_t source = 0; source != _columns.size(); ++source) {
      for (const auto over : {Over::Runs, Over::Values}) {
        ScratchVector<uint32_t> groups;
        for (size_t to = 0; to != _columns.size(); ++to) {
          const bool offered =
            absl::c_any_of(_partners[to], [&](const Partner& partner) {
              return partner.source == source && partner.over == over;
            });
          if (!offered) {
            continue;
          }
          if (groups.empty()) {
            groups = GroupsOver(source, over);
          }
          Estimate(source, to, over, groups);
        }
      }
    }
  }

  template<typename U, typename F>
  void WithDistances(const Column& column, U bias, const Column& source,
                     F&& each) {
    WithStored(source, [&]<typename S>(S source_bias) {
      StoredRows<S> from{source, source_bias};
      StoredRows<U> rows{column, bias};
      each([&](size_t block, std::span<U> distances, std::span<uint8_t> any) {
        S beside[kBlockRows];
        U values[kBlockRows];
        from.Read(block, beside);
        rows.Read(block, values);
        const auto* const valid = rows.Valid(block);
        size_t missing = 0;
        U last = 0;
        for (size_t i = 0; i != distances.size(); ++i) {
          const bool there = !valid || (valid[i / 64] >> i % 64 & 1) != 0;
          last = there ? static_cast<U>(values[i] - static_cast<U>(beside[i]))
                       : last;
          distances[i] = last;
          any[i] = there ? 0 : 1;
          missing += there ? 0 : 1;
        }
        return missing;
      });
    });
  }

  void EstimateDistance(size_t source, size_t to) {
    const auto& column = _columns[to];
    const auto& from = _columns[source];
    const size_t blocks = BlocksOf(_rows);
    const size_t taken = std::min(blocks, kEstimatedBlocks);
    WithStored(column, [&]<typename U>(U bias) {
      ScratchVector<U> distances(taken * kBlockRows);
      ScratchVector<uint8_t> any(distances.size());
      size_t n = 0;
      size_t missing = 0;
      WithDistances<U>(column, bias, from, [&](auto&& read) {
        for (size_t i = 0; i != taken; ++i) {
          const size_t block = i * blocks / taken;
          const size_t rows = RowsOf(block, _rows);
          missing += read(block, std::span{distances}.subspan(n, rows),
                          std::span{any}.subspan(n, rows));
          n += rows;
        }
      });
      distances.resize(n);
      _numbers.Configure(NumberConfigFor(column.part->compression));
      double bits = BitsBeside(column, from.end) +
                    Whole(1, n) * _numbers.Bits<U>(distances, false);
      if (column.nulls == NullsIn::Values) {
        bits += static_cast<double>(_rows) *
                encoding::PlacesBits(static_cast<double>(missing) /
                                     static_cast<double>(n));
      }
      const double saved = (column.Bits() - bits) / 8;
      if (saved > kLeastSaved && bits < kPromisingBeside * column.Bits()) {
        _pairs.push_back({source, to, Over::Distance, saved});
      }
    });
  }

  void Estimate(size_t source, size_t to, Over over,
                std::span<const uint32_t> groups) {
    const auto& column = _columns[to];
    const auto& index = _columns[source].IndexOver(over);
    const size_t blocks = BlocksOf(_rows);
    const size_t taken = std::min(blocks, kEstimatedBlocks);
    WithStored(column, [&]<typename U>(U bias) {
      StoredRows<U> rows{column, bias};
      ScratchVector<U> values(taken * kBlockRows);
      ScratchVector<uint32_t> places(taken * kBlockRows);
      std::vector<uint8_t> any;
      size_t n = 0;
      for (size_t i = 0; i != taken; ++i) {
        const size_t block = i * blocks / taken;
        const size_t count = RowsOf(block, _rows);
        rows.Read(block, values.data() + n);
        absl::c_copy(groups.subspan(block * kBlockRows, count),
                     places.begin() + static_cast<ptrdiff_t>(n));
        if (const auto* const valid = rows.Valid(block)) {
          any.resize(places.size());
          for (size_t row = 0; row != count; ++row) {
            any[n + row] = (valid[row / 64] >> row % 64 & 1) != 0 ? 0 : 1;
          }
        }
        n += count;
      }
      values.resize(n);
      encoding::GroupedValues<U> grouped;
      if (!encoding::GroupValues<U>(values, any, places, index.size,
                                    encoding::Unseen::Left, grouped) ||
          grouped.usual.empty()) {
        return;
      }
      _numbers.Configure(NumberConfigFor(column.part->compression));
      const auto per_value = [&](const std::vector<U>& some) {
        return some.empty() ? 0
                            : _numbers.Bits<U>(some, Floats(column)) /
                                static_cast<double>(some.size());
      };
      const auto all = static_cast<double>(_rows);
      const double share =
        static_cast<double>(grouped.others.size()) / static_cast<double>(n);
      const auto& own = column.IndexOver(Over::Runs);
      const double known =
        over == Over::Runs && own.size != 0
          ? BitsOfValues(column) / static_cast<double>(own.size)
          : kNever;
      double bits = BitsBeside(column, index.end) +
                    static_cast<double>(index.size) *
                      std::min(known, per_value(grouped.usual));
      if (share != 0) {
        bits += all * (share * per_value(grouped.others) +
                       encoding::PlacesBits(share));
      }
      if (column.nulls == NullsIn::Values) {
        const double nulls =
          static_cast<double>(absl::c_count(any, 1)) / static_cast<double>(n);
        bits += all * encoding::PlacesBits(nulls);
      }
      const double saved = (column.Bits() - bits) / 8;
      if (saved > kLeastSaved) {
        _pairs.push_back({source, to, over, saved});
      }
    });
  }

  template<typename U>
  Buffer Rewrite(const Column& column, U bias, const SharedIndex& index,
                 std::span<const uint32_t> groups) {
    const auto rows = Decode<U>(column, bias);
    encoding::GroupedValues<U> grouped;
    if (!encoding::GroupValues<U>(rows.values, rows.any, groups, index.size,
                                  encoding::Unseen::Repeated, grouped)) {
      return {};
    }
    const auto& part = *column.part;
    const bool texts = part.kind == Kind::Texts;
    const auto nulls_in =
      rows.nulls.empty() ? NullsIn::Nowhere : NullsIn::RowSet;
    Buffer out{PartHead{
      .nulls = nulls_in, .bounds = !column.bounds.empty(), .dictionary = texts}
                 .Byte()};
    if (texts) {
      WriteVarint(column.entries, [&](byte_type byte) { out.push_back(byte); });
    }
    _numbers.Configure(NumberConfigFor(part.compression));
    _numbers.WriteGrouped<U>(grouped, index, _rows, Floats(column), out);
    if (!rows.nulls.empty()) {
      encoding::WriteRowSet(rows.nulls, _rows, out);
    }
    out.insert(out.end(), column.bounds.begin(), column.bounds.end());
    if (texts) {
      encoding::Align(out);
      const auto rest = BytesOf(part).subspan(column.texts);
      out.insert(out.end(), rest.begin(), rest.end());
    }
    return out;
  }

  template<typename U>
  Buffer RewriteBeside(const Column& column, U bias, const Column& source) {
    ScratchVector<U> distances(_rows);
    ScratchVector<uint8_t> any(_rows);
    size_t missing = 0;
    WithDistances<U>(column, bias, source, [&](auto&& read) {
      for (size_t block = 0; block != BlocksOf(_rows); ++block) {
        const size_t first = block * kBlockRows;
        const size_t rows = RowsOf(block, _rows);
        missing += read(block, std::span{distances}.subspan(first, rows),
                        std::span{any}.subspan(first, rows));
      }
    });
    std::vector<uint32_t> nulls;
    nulls.reserve(missing);
    for (size_t row = 0; missing != 0 && row != _rows; ++row) {
      if (any[row] != 0) {
        nulls.push_back(static_cast<uint32_t>(row));
      }
    }
    Buffer out{
      PartHead{.nulls = nulls.empty() ? NullsIn::Nowhere : NullsIn::RowSet,
               .bounds = !column.bounds.empty()}
        .Byte()};
    _numbers.Configure(NumberConfigFor(column.part->compression));
    const size_t width =
      WithStored(source, []<typename S>(S) { return sizeof(S); });
    _numbers.WriteBeside<U>({.offset = source.begin, .width = width},
                            {.values = distances}, out);
    if (!nulls.empty()) {
      encoding::WriteRowSet(nulls, _rows, out);
    }
    out.insert(out.end(), column.bounds.begin(), column.bounds.end());
    return out;
  }

  void Assign() {
    absl::c_sort(_pairs, [](const Pair& a, const Pair& b) {
      return a.saved != b.saved ? a.saved > b.saved
                                : std::pair{a.dependent, a.source} <
                                    std::pair{b.dependent, b.source};
    });
    std::vector<std::array<ScratchVector<uint32_t>, 2>> groups(_columns.size());
    for (const auto& pair : _pairs) {
      auto& source = _columns[pair.source];
      auto& column = _columns[pair.dependent];
      if (source.role != Role::Dependent && column.role == Role::Free &&
          Relate(pair, groups[pair.source])) {
        source.role = Role::Source;
        column.role = Role::Dependent;
      }
    }
  }

  bool Relate(const Pair& pair,
              std::array<ScratchVector<uint32_t>, 2>& source_groups) {
    const auto over = pair.over;
    const auto& from = _columns[pair.source];
    const auto& column = _columns[pair.dependent];
    auto bytes = WithStored(column, [&]<typename U>(U bias) {
      if (over == Over::Distance) {
        return RewriteBeside<U>(column, bias, from);
      }
      auto& groups = source_groups[static_cast<size_t>(over)];
      if (groups.empty()) {
        groups = GroupsOver(pair.source, over);
      }
      return Rewrite<U>(column, bias, from.IndexOver(over), groups);
    });
    const size_t end = from.EndOf(over);
    auto& part = *column.part;
    if (bytes.empty() ||
        8 * static_cast<double>(bytes.size()) + BitsBeside(column, end) >=
          8 * static_cast<double>(part.size)) {
      return false;
    }
    part.kind = part.kind == Kind::Plain ? Kind::Numbers : part.kind;
    part.front_size = bytes.size() - (part.size - part.front_size);
    if (part.list.size != 0 && part.kind == Kind::Texts) {
      part.list.begin = bytes.size() - (part.size - part.list.begin);
      part.list.end = bytes.size();
    } else if (part.kind == Kind::Numbers) {
      part.list = WithStored(column, [&]<typename U>(U) {
        return FindList<U>(_rows, bytes, BytesOf(*from.part));
      });
    }
    part.bytes = std::move(bytes);
    part.size = part.bytes.size();
    part.source = static_cast<size_t>(from.part - _parts.data());
    part.source_size = end;
    return true;
  }

  void LevelSizes() {
    std::vector<size_t> sizes(_parts.size());
    for (const auto& part : _parts) {
      if (part.source != EncodedPart::kAlone) {
        sizes[part.source] = std::max(sizes[part.source], part.source_size);
      }
    }
    for (auto& part : _parts) {
      if (part.source != EncodedPart::kAlone) {
        part.source_size = sizes[part.source];
      }
    }
  }

  std::span<EncodedPart> _parts;
  encoding::NumberWriter& _numbers;
  uint64_t _rows = 0;
  std::vector<size_t> _sources;
  std::vector<Column> _columns;
  std::vector<std::vector<Partner>> _partners;
  std::vector<Pair> _pairs;
  std::vector<uint32_t> _slots;
  std::vector<uint32_t> _before;
};

}  // namespace

void SetBounds(EncodedPart& part, const duckdb::BaseStatistics& stats) {
  if (stats.GetStatsType() != duckdb::StatisticsType::NUMERIC_STATS ||
      !duckdb::NumericStats::HasMinMax(stats)) {
    return;
  }
  Resolve<NumericAxis>(part.physical, [&]<typename T> {
    if constexpr (kOneNumber<T> && std::is_integral_v<T>) {
      const auto stored = [](T value) {
        return static_cast<StoredOf<T>>(std::bit_cast<StoredOf<T>>(value) -
                                        kBias<T>);
      };
      part.least = stored(duckdb::NumericStats::GetMinUnsafe<T>(stats));
      part.most = stored(duckdb::NumericStats::GetMaxUnsafe<T>(stats));
    }
  });
}

void RelateParts(std::span<EncodedPart> parts,
                 encoding::NumberWriter& numbers) {
  Relations{parts, numbers}.Run();
}

}  // namespace irs::codecs
