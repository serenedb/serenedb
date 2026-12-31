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
#include <absl/hash/hash.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/number_config.hpp"
#include "iresearch/formats/column/codecs/number_types.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/formats/column/codecs/text_column.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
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
inline constexpr size_t kMostSampled = kSampledBlocks * kBlockRows;
inline constexpr size_t kSampleWords = kMostSampled / 64;
inline constexpr size_t kPartners = 2;
inline constexpr size_t kLeastBytes = 256;
inline constexpr double kLeastSaved = 32;
inline constexpr double kPromising = 0.8;
inline constexpr double kPlaceBits = 5;
inline constexpr uint32_t kMissing = ~uint32_t{0};
inline constexpr uint64_t kScatter = 0x9E3779B97F4A7C15;

enum class Role : uint8_t { Free, Source, Dependent };

struct Column {
  EncodedPart* part;
  size_t begin = 0;
  size_t end = 0;
  size_t entries = 0;
  NullsIn nulls = NullsIn::Nowhere;
  Role role = Role::Free;
  double changes = 0;
  double distinct = 0;
  std::array<uint64_t, kSampleWords> changed{};
  std::vector<uint32_t> ids;

  size_t Bytes() const noexcept { return end - begin; }

  double Bits() const noexcept { return 8 * static_cast<double>(Bytes()); }
};

enum class Over : uint8_t { Runs, Values };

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

const SharedIndex* IndexOver(std::span<const SharedIndex> indexes, Over over) {
  const SharedIndex* best = nullptr;
  for (const auto& index : indexes) {
    const bool values =
      index.levels.back().kind == encoding::NumberKind::Dictionary;
    if (values == (over == Over::Values) && (!best || index.end < best->end)) {
      best = &index;
    }
  }
  return best;
}

template<typename U>
struct DecodedRows {
  std::vector<U> values;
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
      if constexpr (kOneNumber<T>) {
        return f.template operator()<StoredOf<T>>(kBias<T>);
      } else {
        return f.template operator()<uint64_t>(uint64_t{0});
      }
    });
}

bool OneNumberPerRow(duckdb::PhysicalType physical) {
  return Resolve<NumericAxis>(physical,
                              []<typename T> { return kOneNumber<T>; });
}

template<typename U>
class StoredRows {
 public:
  StoredRows(const Column& column, U bias)
    : _rows{column.part->rows}, _bias{bias} {
    const auto* const bytes = column.part->bytes.data();
    if (column.part->kind == Kind::Plain) {
      _plain = bytes;
      return;
    }
    PartCursor in{bytes};
    in.at += column.begin;
    _numbers = encoding::OpenNumbers<U>(in, _rows);
    _nulls.Open(column.nulls, _numbers.get(), in, _rows);
  }

  void Read(size_t block, U* out) {
    if (!_plain) {
      _numbers->Read(block, out);
      return;
    }
    const size_t rows = RowsOf(block, _rows);
    std::memcpy(out, _plain + block * kBlockRows * sizeof(U),
                rows * sizeof(U));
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
    containers::FlatHashMap<size_t, size_t> known;
    for (size_t i = 0; i != _parts.size(); ++i) {
      auto& part = _parts[i];
      if (part.size < kLeastBytes) {
        continue;
      }
      const std::string_view bytes{
        reinterpret_cast<const char*>(part.bytes.data()), part.size};
      const auto width = duckdb::GetTypeIdSize(part.physical);
      const auto [at, fresh] = known.try_emplace(
        absl::HashOf(bytes, part.kind, part.rows, width, part.pieces), i);
      const auto& other = _parts[at->second];
      if (fresh || other.size != part.size || other.kind != part.kind ||
          other.rows != part.rows || other.pieces != part.pieces ||
          duckdb::GetTypeIdSize(other.physical) != width ||
          std::memcmp(other.bytes.data(), part.bytes.data(), part.size) != 0) {
        continue;
      }
      part.source = at->second;
      part.source_size = part.size;
      part.bytes.assign(1, WholeElsewhere(part.kind));
      part.size = 1;
      _sources.push_back(at->second);
    }
  }

  static byte_type WholeElsewhere(Kind kind) noexcept {
    return kind == Kind::Texts
             ? TextHead{.dictionary = false, .nulls = NullsIn::Elsewhere}.Byte()
             : static_cast<byte_type>(NullsIn::Elsewhere);
  }

  void Open(EncodedPart& part) {
    if (part.size < kLeastBytes) {
      return;
    }
    Column column{.part = &part, .end = part.size};
    if (part.kind == Kind::Texts) {
      PartCursor in{part.bytes.data()};
      const auto head = TextHead::From(*in.at++);
      if (!head.dictionary) {
        return;
      }
      column.nulls = head.nulls;
      column.entries = vread<uint64_t>(in.at);
      column.begin = static_cast<size_t>(in.at - in.begin);
      encoding::OpenNumbers<uint32_t>(in, part.rows);
      column.end = static_cast<size_t>(in.at - in.begin);
    } else if (part.kind == Kind::Numbers && OneNumberPerRow(part.physical)) {
      column.nulls = static_cast<NullsIn>(part.bytes.front());
      column.begin = 1;
    } else if (part.kind != Kind::Plain) {
      return;
    }
    const size_t place = static_cast<size_t>(&part - _parts.data());
    column.role =
      absl::c_linear_search(_sources, place) ? Role::Source : Role::Free;
    _columns.push_back(std::move(column));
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
    for (size_t i = 1; i != column.ids.size(); ++i) {
      const bool changed =
        i % kBlockRows != 0 && column.ids[i] != column.ids[i - 1];
      column.changed[i / 64] |= uint64_t{changed} << i % 64;
      changes += changed ? 1 : 0;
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

  double BitsGiven(const Column& column, double groups,
                   double others) const noexcept {
    const double each = std::min<double>(
      column.Bits() / column.changes,
      8 * static_cast<double>(duckdb::GetTypeIdSize(column.part->physical)));
    return groups * each + others * (each / 2 + kPlaceBits);
  }

  void Offer(size_t dependent, size_t source, Over over, double bits) {
    auto& partners = _partners[dependent];
    if (bits > kPromising * _columns[dependent].Bits()) {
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

  void FindPartners() {
    _partners.resize(_columns.size());
    const size_t sampled = _columns.front().ids.size();
    for (size_t source = 0; source != _columns.size(); ++source) {
      auto& from = _columns[source];
      if (from.part->kind == Kind::Plain || from.changes < 2) {
        continue;
      }
      const size_t repeats = FindBefore(from);
      const double distinct = static_cast<double>(sampled - repeats);
      for (size_t to = 0; to != _columns.size(); ++to) {
        const auto& column = _columns[to];
        if (to == source || column.role == Role::Source) {
          continue;
        }
        size_t apart = 0;
        for (size_t word = 0; word != kSampleWords; ++word) {
          apart += static_cast<size_t>(
            std::popcount(column.changed[word] & ~from.changed[word]));
        }
        Offer(to, source, Over::Runs,
              BitsGiven(column, from.changes, 2 * Whole(apart, sampled)));
        if (repeats * 8 < sampled) {
          continue;
        }
        size_t others = 0;
        const auto* const ids = column.ids.data();
        const auto* const before = _before.data();
        for (size_t i = 0; i != sampled; ++i) {
          others += ids[i] != ids[before[i]] ? 1 : 0;
        }
        Offer(to, source, Over::Values,
              BitsGiven(column, distinct, Whole(others, repeats)));
      }
    }
  }

  std::vector<SharedIndex> IndexesOf(const Column& column) const {
    return WithStored(column, [&]<typename U>(U) {
      PartCursor in{column.part->bytes.data()};
      in.at += column.begin;
      return encoding::IndexesOf<U>(in, _rows);
    });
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
          decoded.nulls.push_back(static_cast<uint32_t>(block * kBlockRows + i));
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

  static double ReadBeside(const Column& column,
                           const SharedIndex& index) noexcept {
    return column.part->compression == Compression::Compact
             ? 0
             : static_cast<double>(index.end);
  }

  void Estimate() {
    for (size_t source = 0; source != _columns.size(); ++source) {
      std::vector<SharedIndex> indexes;
      for (size_t to = 0; to != _columns.size(); ++to) {
        for (const auto& partner : _partners[to]) {
          if (partner.source != source) {
            continue;
          }
          if (indexes.empty()) {
            indexes = IndexesOf(_columns[source]);
          }
          const auto* const index = IndexOver(indexes, partner.over);
          if (index && index->size * 2 <= _rows) {
            Estimate(source, to, partner.over, *index);
          }
        }
      }
    }
  }

  void Estimate(size_t source, size_t to, Over over, const SharedIndex& index) {
    const auto& column = _columns[to];
    const double before = static_cast<double>(column.part->size);
    const double beside = ReadBeside(column, index);
    if (beside >= before) {
      return;
    }
    WithStored(column, [&]<typename U>(U bias) {
      const auto rows = Decode<U>(column, bias);
      encoding::GroupedValues<U> grouped;
      if (!encoding::GroupValues<U>(rows.values, rows.any, index, grouped)) {
        return;
      }
      _numbers.Configure(NumberConfigFor(column.part->compression));
      double bits = _numbers.Bits<U>(grouped.usual, Floats(column));
      if (!grouped.rows.empty()) {
        bits += _numbers.Bits<U>(grouped.others, Floats(column)) +
                8 * static_cast<double>(
                      encoding::RowSetBytes(grouped.rows, _rows));
      }
      if (column.nulls == NullsIn::Values) {
        bits +=
          8 * static_cast<double>(encoding::RowSetBytes(rows.nulls, _rows));
      }
      const double saved = column.Bits() / 8 - bits / 8 - beside;
      if (saved > kLeastSaved) {
        _pairs.push_back({source, to, over, saved});
      }
    });
  }

  template<typename U>
  Buffer Rewrite(const Column& column, U bias, const SharedIndex& index) {
    const auto rows = Decode<U>(column, bias);
    encoding::GroupedValues<U> grouped;
    encoding::GroupValues<U>(rows.values, rows.any, index, grouped);
    const auto& part = *column.part;
    const bool texts = part.kind == Kind::Texts;
    const auto nulls_in =
      rows.nulls.empty() ? NullsIn::Nowhere : NullsIn::RowSet;
    Buffer out;
    if (texts) {
      out.push_back(TextHead{.dictionary = true, .nulls = nulls_in}.Byte());
      WriteVarint(column.entries, [&](byte_type byte) { out.push_back(byte); });
    } else {
      out.push_back(static_cast<byte_type>(nulls_in));
    }
    _numbers.Configure(NumberConfigFor(part.compression));
    _numbers.WriteGrouped<U>(grouped, index, _rows, Floats(column), out);
    if (!rows.nulls.empty()) {
      encoding::WriteRowSet(rows.nulls, _rows, out);
    }
    if (texts) {
      encoding::Align(out);
      const size_t begin = TextsBegin(column);
      std::memcpy(encoding::Grow(out, part.size - begin),
                  part.bytes.data() + begin, part.size - begin);
    }
    return out;
  }

  size_t TextsBegin(const Column& column) const {
    PartCursor in{column.part->bytes.data()};
    in.at += column.end;
    if (column.nulls == NullsIn::RowSet) {
      encoding::RowSet nulls;
      in.at = nulls.Open(in.at, _rows);
    }
    in.Align();
    return static_cast<size_t>(in.at - in.begin);
  }

  void Assign() {
    absl::c_sort(_pairs, [](const Pair& a, const Pair& b) {
      return a.saved != b.saved
               ? a.saved > b.saved
               : std::pair{a.dependent, a.source} <
                   std::pair{b.dependent, b.source};
    });
    std::erase_if(_pairs, [&](const Pair& pair) {
      auto& source = _columns[pair.source];
      auto& column = _columns[pair.dependent];
      if (source.role == Role::Dependent || column.role != Role::Free) {
        return true;
      }
      source.role = Role::Source;
      column.role = Role::Dependent;
      return false;
    });
    absl::c_stable_sort(_pairs, [](const Pair& a, const Pair& b) {
      return a.source < b.source;
    });
    std::vector<SharedIndex> indexes;
    size_t source = EncodedPart::kAlone;
    for (const auto& pair : _pairs) {
      if (pair.source != source) {
        source = pair.source;
        indexes = IndexesOf(_columns[source]);
      }
      const auto& index = *IndexOver(indexes, pair.over);
      const auto& column = _columns[pair.dependent];
      auto bytes = WithStored(column, [&]<typename U>(U bias) {
        return Rewrite<U>(column, bias, index);
      });
      auto& part = *column.part;
      if (static_cast<double>(bytes.size()) + ReadBeside(column, index) >=
          static_cast<double>(part.size)) {
        continue;
      }
      part.kind = part.kind == Kind::Plain ? Kind::Numbers : part.kind;
      part.bytes = std::move(bytes);
      part.size = part.bytes.size();
      part.source =
        static_cast<size_t>(_columns[source].part - _parts.data());
      part.source_size = index.end;
    }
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

void RelateParts(std::span<EncodedPart> parts,
                 encoding::NumberWriter& numbers) {
  Relations{parts, numbers}.Run();
}

}  // namespace irs::codecs
