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

#pragma once

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstring>
#include <functional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/numeric/reader.hpp"
#include "iresearch/formats/column/codecs/numeric/writer.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs::codecs::numeric {

template<typename U>
inline constexpr uint32_t kSparseRunRows = sizeof(U) >= 4 ? 64 : 16;
inline constexpr uint32_t kRunSlack = 8;
inline constexpr double kMostRunsPerRow = 0.5;

template<typename T, typename U = Bits<sizeof(T)>>
bool EveryRowDiffers(std::span<const WriteChunk> chunks) {
  bool any = false;
  U last{};
  for (const auto& chunk : chunks) {
    const auto& input = chunk.data;
    const size_t count = input.size();
    SDB_ASSERT(input.GetVectorType() == duckdb::VectorType::FLAT_VECTOR &&
               count != 0);
    if (!duckdb::FlatVector::Validity(input).CheckAllValid(count)) {
      return false;
    }
    const T* values = duckdb::FlatVector::GetData<T>(input);
    bool repeats = any && std::bit_cast<U>(values[0]) == last;
    for (size_t i = 1; i < count; ++i) {
      repeats |= std::bit_cast<U>(values[i]) == std::bit_cast<U>(values[i - 1]);
    }
    if (repeats) {
      return false;
    }
    last = std::bit_cast<U>(values[count - 1]);
    any = true;
  }
  return any;
}

template<typename T>
struct Runs;

template<typename T>
void LocateRuns(const Values<T>& values, uint32_t count, Runs<T>& runs) {
  using U = Bits<sizeof(T)>;
  const auto n = static_cast<uint32_t>(values.Size());
  const auto rows = values.Raw();
  const auto bounds = values.RawBounds();
  const bool dense = uint64_t{count} * kSparseRunRows<U> >= n;
  runs.values.resize(size_t{count} + kRunSlack);
  runs.rows.resize(size_t{count} + kRunSlack);
  auto* run_values = runs.values.data();
  auto* run_rows = runs.rows.data();
  uint8_t changed[kBlockValues + sizeof(uint64_t)];
  auto previous = static_cast<U>(~rows[0]);
  uint32_t run = 0;
  for (size_t b = 0; b < rows.Blocks(); ++b) {
    if (bounds[b].lo == previous && bounds[b].hi == previous) {
      continue;
    }
    const U* block = rows.Block(b);
    const auto first = static_cast<uint32_t>(b * kBlockValues);
    const auto size = static_cast<uint32_t>(rows.BlockSize(b));
    if (dense) {
      run_values[run] = block[0];
      run_rows[run] = first;
      run += block[0] != previous;
      size_t i = 1;
      if constexpr (sizeof(U) == 4 || sizeof(U) == 8) {
        i = LocateChangesLanes(block, size, first, run_values, run_rows, run);
      }
      for (; i < size; ++i) {
        const U value = block[i];
        run_values[run] = value;
        run_rows[run] = first + static_cast<uint32_t>(i);
        run += value != block[i - 1];
      }
      previous = block[size - 1];
      continue;
    }
    changed[0] = block[0] != previous;
    for (uint32_t i = 1; i < size; ++i) {
      changed[i] = block[i] != block[i - 1];
    }
    std::memset(changed + size, 0, sizeof(uint64_t));
    for (uint32_t at = 0; at < size; at += sizeof(uint64_t)) {
      for (auto word = absl::little_endian::Load64(changed + at); word != 0;
           word &= word - 1) {
        const auto i = at + static_cast<uint32_t>(std::countr_zero(word) / 8);
        run_values[run] = block[i];
        run_rows[run] = first + i;
        ++run;
      }
    }
    previous = block[size - 1];
  }
  SDB_ASSERT(run == count);
  runs.values.resize(count);
  runs.rows.resize(count);
}

template<typename T>
bool WithoutRuns(const ColumnDataCheckpointData& data,
                 const Values<T>& values) noexcept {
  const auto n = static_cast<uint32_t>(values.Size());
  const auto count = values.RunCount();
  return !values.Usable() || count == n ||
         (data.contested && static_cast<double>(count) >
                              static_cast<double>(n) * kMostRunsPerRow);
}

template<typename T>
void MeasureRuns(Values<T>& values, Runs<T>& runs) {
  const auto n = static_cast<uint32_t>(values.Size());
  const auto count = static_cast<uint32_t>(runs.rows.size());
  auto* run_values = runs.values.data();
  const auto* run_rows = runs.rows.data();
  runs.lengths.resize(count);
  if (const auto scale = values.Scale({run_values, count}); scale > 1) {
    DivideExact<Values<T>::kSigned>(run_values, count, scale, run_values);
  }
  for (uint32_t r = 0; r + 1 < count; ++r) {
    runs.lengths[r] = run_rows[r + 1] - run_rows[r];
  }
  runs.lengths[count - 1] = n - run_rows[count - 1];
}

template<typename T>
struct Runs final : State {
  static constexpr StateId kId = StateId::Runs;

  using U = Bits<sizeof(T)>;

  explicit Runs(ColumnDataCheckpointData& data) {
    if constexpr (!std::is_integral_v<T>) {
      if (!data.Find<Values<T>>() && EveryRowDiffers<T>(data.rows.chunks)) {
        return;
      }
    }
    auto& input = data.Get<Values<T>>();
    if (WithoutRuns(data, input)) {
      return;
    }
    LocateRuns(input, input.RunCount(), *this);
    MeasureRuns(input, *this);
  }

  Runs(ColumnDataCheckpointData& data, ScratchVector<U>&& located,
       ScratchVector<uint32_t>&& located_rows)
    : values{std::move(located)}, rows{std::move(located_rows)} {
    MeasureRuns(data.Get<Values<T>>(), *this);
  }

  ScratchVector<U> values;
  ScratchVector<uint32_t> lengths;
  ScratchVector<uint32_t> rows;
};

template<typename T>
class Rle {
 public:
  static constexpr StateId kId = StateId::Rle;
  static constexpr Shape kShape = Shape::Runs;

  using Value = T;
  using U = Bits<sizeof(T)>;

  Rle(ColumnDataCheckpointData& data, double) : _runs{data.Get<Runs<T>>()} {
    if (_runs.lengths.empty()) {
      return;
    }
    const auto reference = data.Get<Values<T>>().GetReference();
    _lo = reference.lo;
    _stored = reference.stored;
    _run_width = BytesFor(std::ranges::max(_runs.lengths));
  }

  Items GetItems() const noexcept {
    if (_stored == 0) {
      return {};
    }
    return {
      .stored = _stored,
      .run_width = _run_width,
      .count = static_cast<uint32_t>(_runs.rows.size()),
    };
  }

  std::span<const uint8_t> Frame(uint32_t begin, uint32_t count,
                                 ScratchVector<uint8_t>& scratch) {
    scratch.resize(size_t{count} * (_stored + _run_width));
    Narrow<sizeof(T)>(count, _stored, scratch.data(),
                      [v = _runs.values.data() + begin, lo = _lo](size_t r) {
                        return static_cast<U>(v[r] - lo);
                      });
    Narrow<sizeof(uint32_t)>(
      count, _run_width, scratch.data() + size_t{count} * _stored,
      [l = _runs.lengths.data() + begin](size_t r) { return l[r]; });
    return scratch;
  }

  RunsHeader Header(const Geometry&) const noexcept {
    return {.base = _lo, .run_width = _run_width};
  }

  void Open(NumericFrameMeta& m, uint32_t begin) const noexcept {
    m.frame.first_entry = _runs.rows[begin];
  }

 private:
  const Runs<T>& _runs;
  U _lo = 0;
  uint8_t _stored = 0;
  uint8_t _run_width = 0;
};

inline constexpr uint32_t kLongRunRows = 4;

template<typename T>
class RleBitpacking {
 public:
  static constexpr StateId kId = StateId::RleBitpacking;
  static constexpr Shape kShape = Shape::Runs;

  using Value = T;
  using U = Bits<sizeof(T)>;

  RleBitpacking(ColumnDataCheckpointData& data, double)
    : _runs{data.Get<Runs<T>>()} {
    if (_runs.lengths.empty()) {
      return;
    }
    const auto& values = data.Get<Values<T>>();
    if ((data.option & kLongRuns) != 0 &&
        uint64_t{values.RunCount()} * kLongRunRows > values.Size()) {
      return;
    }
    _value_blocks.template PlanStream<Values<T>::kSigned>(RunValues());
    _length_blocks.template PlanStream<false>(RunLengths());
    _stored = sizeof(T);
  }

  Items GetItems() const noexcept {
    if (_stored == 0) {
      return {};
    }
    return {
      .stored = _stored,
      .count = static_cast<uint32_t>(_runs.rows.size()),
    };
  }

  uint64_t Bytes() const noexcept {
    return _value_blocks.StreamBytes(kRleBitpackingFrameRuns) +
           _length_blocks.StreamBytes(kRleBitpackingFrameRuns);
  }

  void Append(NumericFrameMeta& m, uint32_t begin, uint32_t count,
              std::string& out) {
    const size_t first = begin / kBlockValues;
    const size_t blocks = (size_t{count} + kBlockValues - 1) / kBlockValues;
    m.frame.first_entry = _runs.rows[begin];
    m.base = count;
    _value_blocks.AppendStream(RunValues(), first, blocks, out);
    _length_blocks.AppendStream(RunLengths(), first, blocks, out);
  }

  RunsHeader Header(const Geometry&) const noexcept { return {}; }

  BlockBounds<U> Bounds(uint32_t begin, uint32_t count, uint32_t,
                        uint32_t) const noexcept {
    return BoundsOf<Values<T>::kSigned>(_runs.values.data() + begin, count);
  }

 private:
  BlockRows<U> RunValues() const noexcept {
    return BlockRows<U>{std::span<const U>{_runs.values}};
  }

  BlockRows<uint32_t> RunLengths() const noexcept {
    return BlockRows<uint32_t>{std::span<const uint32_t>{_runs.lengths}};
  }

  const Runs<T>& _runs;
  BitpackingBlocks<U> _value_blocks;
  BitpackingBlocks<uint32_t> _length_blocks;
  uint8_t _stored = 0;
};

template<typename T>
class RunsReader final : public FrameReader<T> {
  using Base = FrameReader<T>;
  using typename Base::U;
  static constexpr uint32_t kBurst = 32 / sizeof(T);
  static constexpr uint32_t kLongBurst = 128 / sizeof(T);
  static constexpr uint32_t kExpandedRunRows =
    sizeof(T) < sizeof(uint32_t) ? 8 * sizeof(T) : 64;
  static constexpr size_t kNearRuns = 32;
  static constexpr uint32_t kLinearRuns = 16;

 public:
  RunsReader(duckdb::const_data_ptr_t base, const FrameHeader& frames,
             duckdb::CompressionType codec,
             const ReadContext::CacheSlot& slot = {})
    : Base{base, frames, codec, slot},
      _own{this->Packed()
             ? RunsHeader{}
             : duckdb::Load<RunsHeader>(base + OwnHeaderOffset(frames.flags))} {
    if (!(this->Packed() ||
          (NumericWidth(_own.run_width) && _own.run_width <= sizeof(uint32_t))))
      [[unlikely]] {
      ThrowCorrupted("numeric", "header is inconsistent");
    }
  }

  void Seek(uint64_t row) {
    if (this->Holds(row)) {
      return;
    }
    this->_scan = row == this->_next;
    const auto f = this->FrameOf(row);
    const auto m = this->Meta(f);
    const auto end = this->EndRow(f);
    const auto rows = static_cast<uint32_t>(end - m.frame.first_entry);
    if (this->Packed()) {
      LoadPacked(m, rows);
    } else {
      Load(m, rows, f);
    }
    this->_view_held.reset();
    this->Window(nullptr, m.frame.first_entry, end);
    this->_next = end;
  }

  T At(uint64_t row) noexcept {
    const auto r = RunOf(static_cast<uint32_t>(row - this->_begin));
    _hint = r;
    return this->Scaled(_values[r]);
  }

  void Select(uint64_t start, std::span<const duckdb::sel_t> rows, T* out) {
    constexpr size_t kRowsPerSelected = 32;
    while (!rows.empty()) {
      const auto row = start + rows.front();
      Seek(row);
      const auto inside = [&](size_t i) {
        return start + rows[i] < this->_end;
      };
      const auto some =
        inside(rows.size() - 1)
          ? rows
          : rows.first(PartitionIndex(1, rows.size() - 1, inside));
      const size_t span = some.back() - some.front() + 1;
      if (span > std::min<size_t>(kRowsPerSelected * some.size(),
                                  STANDARD_VECTOR_SIZE)) {
        for (const auto selected : some) {
          *out++ = At(start + selected);
        }
      } else {
        const auto pos = static_cast<uint32_t>(row - this->_begin);
        _hint = SelectRuns(std::span<const uint32_t>{_ends}, _values.data(),
                           RunOf(pos), pos, some, out);
        this->Rescale(out, some.size());
        out += some.size();
      }
      rows = rows.subspan(some.size());
    }
  }

  void Copy(uint64_t row, uint64_t count, T* out) noexcept {
    const auto pos = static_cast<uint32_t>(row - this->_begin);
    if (_short_runs) {
      ExpandRuns(pos, count, out);
      return;
    }
    if constexpr (kExpandedRunRows >= kBurst) {
      SDB_ASSERT(_long_runs);
      CopyRuns<kLongBurst>(pos, count, out);
    } else {
      Resolve<BoolAxis>(_long_runs, [&]<bool Long> IRS_FORCE_INLINE {
        CopyRuns<Long ? kLongBurst : kBurst>(pos, count, out);
      });
    }
  }

  uint64_t DecodeDirect(uint64_t, uint64_t, U*) const noexcept { return 0; }

  T FetchApart(uint64_t row, uint64_t) { return this->Get(row); }

  bool RunHolds(uint64_t row, uint64_t count, T& value) {
    Seek(row);
    if (_length_bound < count) {
      return false;
    }
    const auto pos = static_cast<uint32_t>(row - this->_begin);
    const auto r = RunOf(pos);
    _hint = r;
    if (_ends[r] - pos < count) {
      return false;
    }
    value = this->Scaled(_values[r]);
    return true;
  }

  static constexpr bool kHasRuns = true;
  static constexpr bool kFiltersRuns = true;

  using Base::EndRow;

  struct Runs {
    uint32_t first = 0;
    uint32_t count = 0;
  };

  struct Rows {
    uint32_t begin = 0;
    uint32_t end = 0;
  };

  uint64_t FrameBegin() const noexcept { return this->_begin; }

  uint64_t FrameEnd() const noexcept { return this->_end; }

  uint32_t RunCount() const noexcept {
    return static_cast<uint32_t>(_ends.size());
  }

  const uint32_t* RunEnds() const noexcept { return _ends.data(); }

  bool LongRuns() const noexcept { return _long_runs; }

  FrameRuns RunsAt(uint64_t row) {
    Seek(row);
    _hint = RunOf(static_cast<uint32_t>(row - this->_begin));
    return {
      .ends = std::span{_ends}.subspan(_hint),
      .first = _hint,
      .begin = this->_begin,
      .end = this->_end,
    };
  }

  void RunValues(const PickedRuns& runs, T* out) const noexcept {
    const auto* values = _values.data() + runs.first;
    if (runs.kept) {
      numeric::PickRuns(runs.ends, runs.kept, runs.ended, values, runs.count,
                        out);
    } else if (runs.ended) {
      numeric::ExpandRuns(runs.ended, values, runs.count, out);
    } else {
      std::memcpy(out, values, runs.count * sizeof(T));
    }
    this->Rescale(out, runs.count);
  }

  uint32_t EntryCount() const noexcept {
    uint32_t count = 0;
    for (uint32_t f = 0; f < this->_f.frame_count; ++f) {
      count += RunsIn(this->MetaAt(f));
    }
    return count;
  }

  void Entries(uint32_t first, uint32_t count, T* out) {
    if (first == 0) {
      _listed.begin = _listed.end = _listed.next_frame = 0;
    }
    auto* to = reinterpret_cast<U*>(out);
    auto* const end = to + count;
    while (to != end) {
      const auto room = static_cast<uint32_t>(end - to);
      if (first >= _listed.end) {
        first += ListFrame(first, room, to);
        continue;
      }
      const auto taken = std::min(room, _listed.end - first);
      WidenAdd(_listed.values + size_t{first - _listed.begin} * _listed.stored,
               taken, _listed.stored, static_cast<U>(_own.base), to);
      first += taken;
      to += taken;
    }
    this->Rescale(out, count);
  }

  bool ShortRuns() const noexcept { return _short_runs; }

  Runs RunsOf(uint64_t row, uint64_t count) noexcept {
    const auto pos = static_cast<uint32_t>(row - this->_begin);
    const auto first = pos == 0 ? 0 : RunOf(pos);
    const auto last = LastRunOf(first, pos + static_cast<uint32_t>(count));
    _hint = last;
    return {first, last - first + 1};
  }

  void RunValues(uint32_t first, uint32_t count, T* out) const noexcept {
    std::memcpy(out, _values.data() + first, size_t{count} * sizeof(T));
    this->Rescale(out, count);
  }

  void CopyFrom(uint32_t run, uint64_t row, uint64_t count, T* out) noexcept {
    _hint = run;
    Copy(row, count, out);
    this->Rescale(out, count);
  }

  Runs ReadRuns(uint64_t row, uint64_t count, std::span<T> values) noexcept {
    const auto pos = static_cast<uint32_t>(row - this->_begin);
    const auto end = pos + static_cast<uint32_t>(count);
    const auto first = RunOf(pos);
    _hint = first;
    const auto limit = std::min(values.size(), _ends.size() - first);
    if (limit == 0 || _ends[first + limit - 1] < end) {
      return {};
    }
    uint32_t read = 0;
    do {
      values[read] = this->Scaled(_values[first + read]);
    } while (_ends[first + read++] < end);
    _hint = first + read - 1;
    return {first, read};
  }

  Rows RunRows(uint32_t run, uint64_t row, uint64_t count) const noexcept {
    const auto pos = static_cast<uint32_t>(row - this->_begin);
    const auto begin = run == 0 ? 0 : _ends[run - 1];
    return {std::max(begin, pos) - pos,
            std::min(_ends[run], pos + static_cast<uint32_t>(count)) - pos};
  }

 private:
  struct Listed {
    const uint8_t* values = nullptr;
    uint32_t begin = 0;
    uint32_t end = 0;
    uint32_t next_frame = 0;
    uint8_t stored = 0;
    ScratchVector<uint8_t> bytes;
    std::shared_ptr<DecodedFrame> held;
  };

  uint32_t ListFrame(uint32_t first, uint32_t room, U*& out) {
    const auto f = _listed.next_frame++;
    const auto m = this->Meta(f);
    const auto runs = CountRuns(m, f);
    _listed.begin = std::exchange(_listed.end, _listed.end + runs);
    if (first >= _listed.end) {
      return 0;
    }
    if (!this->Packed()) {
      this->_scan = true;
      _listed.bytes.resize(m.frame.raw_len);
      _listed.values = this->Inflated(m, _listed.bytes.data(), f, _listed.held);
      _listed.stored = this->_f.stored;
      return 0;
    }
    const auto* src = this->Data(m);
    if (first == _listed.begin && room >= PackedRuns(runs)) {
      this->UnpackStream(src, m.frame.raw_len, 0, runs, out);
      _listed.begin = _listed.end;
      out += runs;
      return runs;
    }
    _listed.bytes.resize(PackedRuns(runs) * sizeof(U));
    this->UnpackStream(src, m.frame.raw_len, 0, runs,
                       reinterpret_cast<U*>(_listed.bytes.data()));
    _listed.values = _listed.bytes.data();
    _listed.stored = sizeof(T);
    return 0;
  }

  static constexpr size_t PackedRuns(size_t runs) noexcept {
    return (runs + kBlockValues - 1) / kBlockValues * kBlockValues;
  }

  uint32_t RunBytes() const noexcept {
    return this->_f.stored + _own.run_width;
  }

  uint32_t RunsIn(const NumericFrameMeta& m) const noexcept {
    return this->Packed() ? static_cast<uint32_t>(m.base)
                          : m.frame.raw_len / RunBytes();
  }

  uint32_t CountRuns(const NumericFrameMeta& m, uint32_t f) const {
    const auto runs = RunsIn(m);
    if (!(runs != 0 && runs <= this->EndRow(f) - m.frame.first_entry &&
          (this->Packed() ? runs <= kRleBitpackingFrameRuns
                          : runs * RunBytes() == m.frame.raw_len)))
      [[unlikely]] {
      ThrowCorrupted("numeric", "runs are inconsistent");
    }
    return runs;
  }

  template<uint32_t kSize>
  void CopyRuns(uint32_t pos, uint64_t count, T* out) noexcept {
    const auto* ends = _ends.data();
    const auto* values = _values.data();
    const auto end = pos + static_cast<uint32_t>(count);
    auto r = RunOf(pos);
    const auto* burst_end = out + (count >= kSize ? count - kSize + 1 : 0);
    while (out < burst_end && ends[r] < end) {
      const auto stop = ends[r];
      const auto v = std::bit_cast<T>(values[r]);
      const auto n = stop - pos;
      for (uint32_t i = 0; i < kSize; ++i) {
        out[i] = v;
      }
      if (n > kSize) [[unlikely]] {
        FillAfter<kSize>(out + kSize, n - kSize, v);
      }
      out += n;
      pos = stop;
      ++r;
    }
    while (pos < end) {
      const auto stop = std::min(ends[r], end);
      Fill(out, stop - pos, std::bit_cast<T>(values[r]));
      out += stop - pos;
      pos = stop;
      ++r;
    }
    _hint = r - 1;
  }

  IRS_NO_INLINE static void Fill(T* out, uint32_t n, T value) noexcept {
    std::fill_n(out, n, value);
  }

  template<uint32_t kSize>
  IRS_NO_INLINE static void FillAfter(T* out, uint32_t n, T value) noexcept {
    auto* const end = out + n;
    for (; out + kSize < end; out += kSize) {
      for (uint32_t i = 0; i < kSize; ++i) {
        out[i] = value;
      }
    }
    out = end - kSize;
    for (uint32_t i = 0; i < kSize; ++i) {
      out[i] = value;
    }
  }

  void ExpandRuns(uint32_t pos, uint64_t count, T* out) noexcept {
    const auto next =
      numeric::ExpandRuns(_ends, _values.data(), RunOf(pos), pos, count, out);
    _hint = std::min(next, static_cast<uint32_t>(_ends.size()) - 1);
  }

  void Load(const NumericFrameMeta& m, uint32_t rows, uint32_t frame) {
    const auto* src = this->Inflated(m, nullptr, frame, this->_held);
    const uint32_t item = this->_f.stored + _own.run_width;
    if (!(m.frame.raw_len % item == 0 && m.frame.raw_len != 0)) [[unlikely]] {
      ThrowCorrupted("numeric", "runs are inconsistent");
    }
    const uint32_t runs = m.frame.raw_len / item;
    _values.resize(size_t{runs} + kRunPad);
    _ends.resize(runs);
    WidenAdd(src, runs, this->_f.stored, static_cast<U>(_own.base),
             _values.data());
    std::fill_n(_values.data() + runs, kRunPad, U{});
    _length_bound = (uint64_t{1} << (8 * _own.run_width)) - 1;
    EndRuns(src + size_t{runs} * this->_f.stored, _own.run_width, rows);
  }

  void LoadPacked(const NumericFrameMeta& m, uint32_t rows) {
    if (!(m.base != 0 && m.base <= rows && m.base <= kRleBitpackingFrameRuns))
      [[unlikely]] {
      ThrowCorrupted("numeric", "runs are inconsistent");
    }
    const auto runs = static_cast<uint32_t>(m.base);
    const size_t blocks = (runs + kBlockValues - 1) / kBlockValues;
    _values.resize(blocks * kBlockValues + kRunPad);
    _ends.resize(blocks * kBlockValues);
    const auto* src = this->Data(m);
    const auto lengths =
      this->UnpackStream(src, m.frame.raw_len, 0, runs, _values.data());
    const auto off =
      this->UnpackStream(src, m.frame.raw_len, lengths, runs, _ends.data());
    if (off != m.frame.raw_len) [[unlikely]] {
      ThrowCorrupted("numeric", "runs are inconsistent");
    }
    _length_bound = LengthBound(src + lengths, blocks);
    _values.resize(size_t{runs} + kRunPad);
    std::fill_n(_values.data() + runs, kRunPad, U{});
    _ends.resize(runs);
    EndRuns(reinterpret_cast<const uint8_t*>(_ends.data()), sizeof(uint32_t),
            rows);
  }

  static uint64_t LengthBound(const uint8_t* lengths, size_t blocks) noexcept {
    const auto* widths = lengths + blocks * sizeof(uint32_t);
    uint64_t bound = 0;
    for (size_t b = 0; b < blocks; ++b) {
      if (widths[b] & kBlockDelta) {
        return std::numeric_limits<uint64_t>::max();
      }
      bound = std::max(
        bound,
        uint64_t{duckdb::Load<uint32_t>(lengths + b * sizeof(uint32_t))} +
          ((uint64_t{1} << widths[b]) - 1));
    }
    return bound;
  }

  void EndRuns(const uint8_t* lengths, uint8_t width, uint32_t rows) {
    const auto ends = PrefixRunEnds(lengths, _ends.size(), width, _ends.data());
    if (ends.shortest == 0 || ends.total != rows) [[unlikely]] {
      ThrowCorrupted("numeric", "runs are inconsistent");
    }
    _long_runs = ends.total >= uint64_t{kBurst} * _ends.size();
    _short_runs = ends.total < uint64_t{kExpandedRunRows} * _ends.size();
    _hint = 0;
  }

  uint32_t RunOf(uint32_t pos) const noexcept {
    SDB_ASSERT(_hint < _ends.size());
    if (pos < _ends[_hint] && (_hint == 0 || pos >= _ends[_hint - 1])) {
      return _hint;
    }
    if (_hint + 1 < _ends.size() && pos >= _ends[_hint] &&
        pos < _ends[_hint + 1]) {
      return _hint + 1;
    }
    return FindRun(pos);
  }

  uint32_t LastRunOf(uint32_t first, uint32_t end) const noexcept {
    const auto* ends = _ends.data();
    const auto last = static_cast<uint32_t>(_ends.size()) - 1;
    if (end == ends[last]) {
      return last;
    }
    auto run = first;
    for (const auto near = std::min(last, first + kLinearRuns);
         run < near && ends[run] < end;) {
      ++run;
    }
    if (ends[run] >= end) {
      return run;
    }
    return static_cast<uint32_t>(
      PartitionIndex(run + 1, last, [&](size_t r) { return ends[r] < end; }));
  }

  IRS_NO_INLINE uint32_t FindRun(uint32_t pos) const noexcept {
    const auto* ends = _ends.data();
    const auto before = [&](size_t r) { return ends[r] <= pos; };
    if (pos < ends[_hint]) {
      return static_cast<uint32_t>(PartitionIndex(0, _hint, before));
    }
    size_t from = _hint + 1;
    if (from + kNearRuns <= _ends.size()) {
      const auto skipped = CountLess<kNearRuns>(ends + from, pos + 1);
      if (skipped != kNearRuns) {
        return static_cast<uint32_t>(from + skipped);
      }
      from += kNearRuns;
    }
    return static_cast<uint32_t>(GallopIndex(from, _ends.size(), before));
  }

  RunsHeader _own;
  ScratchVector<U> _values;
  ScratchVector<uint32_t> _ends;
  Listed _listed;
  uint64_t _length_bound = 0;
  uint32_t _hint = 0;
  bool _long_runs = false;
  bool _short_runs = false;
};

}  // namespace irs::codecs::numeric
