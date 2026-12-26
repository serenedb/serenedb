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

#include "iresearch/index/merge/norms_unit.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/norm_column_reader.hpp"
#include "iresearch/formats/column/norm_writer.hpp"
#include "iresearch/formats/column/segment_norms.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/merge/merge_order.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {
namespace {

constexpr uint64_t kVectorGrowth = 3;

struct NormPiece {
  const MergeSource* source;
  const NormColumnReader* reader;
  size_t region;
  NormStats planned;
};

size_t KeepLive(GenericDocsMask& mask, uint32_t first,
                std::span<uint32_t> values) {
  size_t kept = 0;
  VisitLive(mask, first, first + values.size(),
            [&](uint32_t window, std::span<const uint32_t> live) {
              const auto* from = values.data() + (window - first);
              for (const auto offset : live) {
                values[kept++] = from[offset];
              }
            });
  return kept;
}

std::vector<NormPiece> NormPieces(field_id id,
                                  std::span<const MergeSource> sources) {
  std::vector<NormPiece> pieces;
  for (const auto& src : sources) {
    const auto* reader = SourceNormColumn(src, id);
    if (!reader) {
      if (src.alive_count != 0) {
        pieces.emplace_back(&src, nullptr, 0,
                            NormStats{.rows = src.alive_count, .min = 0});
      }
      continue;
    }
    SDB_ASSERT(reader->RowCount() == src.reader->Docs());
    irs::containers::ReserveMore(pieces, reader->RegionCount());
    for (size_t r = 0; r != reader->RegionCount(); ++r) {
      pieces.emplace_back(&src, reader, r, reader->Stats(r));
    }
  }
  return pieces;
}

uint32_t MergedRow(const MergeSource& source, uint32_t doc) noexcept {
  const auto& remap = *source.remap;
  return static_cast<uint32_t>(remap.id_map.empty() ? remap.base_id + doc
                                                    : remap.Remap(doc));
}

void CollectLive(const NormPiece& piece, doc_id_t first, uint32_t rows,
                 std::vector<NormEntry>& entries) {
  const auto kept = entries.size();
  piece.reader->Collect(first, rows, entries);
  auto live = kept;
  for (auto i = kept; i != entries.size(); ++i) {
    const auto row = MergedRow(*piece.source, entries[i].row);
    entries[live] = {row, entries[i].value};
    live += !doc_limits::eof(static_cast<doc_id_t>(row));
  }
  entries.resize(live);
}

NormStats PlannedNorms(std::span<const NormPiece> pieces) noexcept {
  NormStats planned;
  for (const auto& piece : pieces) {
    planned.Merge(piece.planned);
  }
  return planned;
}

struct LiveNorms {
  void WriteRepeated(uint64_t rows, uint32_t value) {
    values.insert(values.end(), rows, value);
  }

  void Write(std::span<const uint32_t> chunk) {
    values.insert(values.end(), chunk.begin(), chunk.end());
  }

  std::vector<uint32_t> values;
};

class PieceCursor {
 public:
  explicit PieceCursor(const NormPiece& piece)
    : _piece{&piece},
      _mask{MakeGenericDocsMask(*piece.source->reader)},
      _has_mask{piece.source->reader->HasDeletes()} {
    const auto& planned = piece.planned;
    if (!piece.reader) {
      _repeat = planned.rows;
      return;
    }
    const auto& region = piece.reader->Region(piece.region);
    if (planned.min == planned.max) {
      const uint32_t rows = region.end_doc - region.first_doc;
      _repeat = _has_mask
                  ? rows - _mask.CountIn(region.first_doc, region.end_doc)
                  : rows;
      _value = planned.min;
      return;
    }
    _decode = true;
    _doc = region.first_doc;
    _end = region.end_doc;
  }

  template<typename Out>
  bool Step(Out& out, std::vector<uint32_t>& values) {
    if (!_decode) {
      return Repeat(out);
    }
    const auto n = std::min<uint32_t>(_end - _doc, kMergeStepRows);
    if (values.size() < n) {
      values.resize(n);
    }
    std::span<uint32_t> chunk{values.data(), n};
    _piece->reader->Decode(_doc, n, chunk.data());
    if (_has_mask) {
      chunk = chunk.first(KeepLive(_mask, _doc, chunk));
    }
    out.Write(chunk);
    _doc += n;
    return _doc != _end;
  }

  bool Step(NormColumnWriter& writer, std::vector<NormEntry>& entries) {
    if (!_decode) {
      return Repeat(writer);
    }
    const auto n = std::min<uint32_t>(_end - _doc, kMergeStepRows);
    entries.clear();
    CollectLive(*_piece, _doc, n, entries);
    writer.Write(entries, _has_mask ? n - _mask.CountIn(_doc, _doc + n) : n);
    _doc += n;
    return _doc != _end;
  }

 private:
  template<typename Out>
  bool Repeat(Out& out) {
    const auto n = std::min<uint64_t>(_repeat, kMergeStepRows);
    out.WriteRepeated(n, _value);
    _repeat -= n;
    return _repeat != 0;
  }

  const NormPiece* _piece;
  GenericDocsMask _mask;
  bool _has_mask;
  bool _decode = false;
  uint32_t _value = 0;
  uint64_t _repeat = 0;
  doc_id_t _doc = 0;
  doc_id_t _end = 0;
};

constexpr size_t kOrderedNormChunk = 4096;

class OrderedNormInput {
 public:
  OrderedNormInput(const MergeSource& source, const NormColumnReader* reader)
    : _reader{reader},
      _mask{MakeGenericDocsMask(*source.reader)},
      _has_mask{source.reader->HasDeletes()} {}

  uint32_t Next() {
    if (!_reader) {
      return 0;
    }
    while (_at == _end) {
      Refill();
    }
    return _values[_at++];
  }

 private:
  void Refill() {
    SDB_ASSERT(_region < _reader->RegionCount());
    const auto& region = _reader->Region(_region);
    if (_doc == region.end_doc) {
      _doc = _reader->Region(++_region).first_doc;
      return;
    }
    const auto n = std::min<uint32_t>(region.end_doc - _doc, kOrderedNormChunk);
    if (_values.size() < n) {
      _values.resize(n);
    }
    _reader->Decode(_doc, n, _values.data());
    _end = _has_mask ? KeepLive(_mask, _doc, {_values.data(), n}) : n;
    _doc += n;
    _at = 0;
  }

  const NormColumnReader* _reader;
  GenericDocsMask _mask;
  bool _has_mask;
  std::vector<uint32_t> _values;
  size_t _at = 0;
  size_t _end = 0;
  size_t _region = 0;
  doc_id_t _doc = doc_limits::kMin;
};

class ConcatNormItem final : public MergeItem {
 public:
  ConcatNormItem(NormColumnWriter& writer, field_id id,
                 std::span<const MergeSource> sources)
    : _writer{&writer}, _pieces{NormPieces(id, sources)} {}

  bool Step() final {
    if (!_cursor) {
      if (_open && _next == _region_end) {
        _writer->CloseRegion();
        _open = false;
        return true;
      }
      if (_next == _pieces.size()) {
        _writer->Finalize();
        return false;
      }
      if (!_open) {
        OpenRegion();
      }
      _cursor.emplace(_pieces[_next]);
    }
    const bool more = _writer->Sparse() ? _cursor->Step(*_writer, _entries)
                                        : _cursor->Step(*_writer, _values);
    if (!more) {
      _cursor.reset();
      ++_next;
    }
    return true;
  }

 private:
  void OpenRegion() {
    auto planned = _pieces[_next].planned;
    for (_region_end = _next + 1;
         _region_end != _pieces.size() &&
         JoinNormRegions(planned, _pieces[_region_end].planned);
         ++_region_end) {
      planned.Merge(_pieces[_region_end].planned);
    }
    _writer->OpenRegion(planned);
    _open = true;
  }

  NormColumnWriter* _writer;
  std::vector<NormPiece> _pieces;
  std::optional<PieceCursor> _cursor;
  std::vector<uint32_t> _values;
  std::vector<NormEntry> _entries;
  size_t _next = 0;
  size_t _region_end = 0;
  bool _open = false;
};

class OrderedNormItem final : public MergeItem {
 public:
  OrderedNormItem(NormColumnWriter& writer, field_id id,
                  std::span<const MergeSource> sources,
                  const NormStats& planned, const MergeOrder& order)
    : _writer{&writer}, _rows{order.Inputs()}, _planned{planned} {
    if (_planned.min != _planned.max) {
      _inputs.reserve(sources.size());
      for (const auto& src : sources) {
        _inputs.emplace_back(src, SourceNormColumn(src, id));
      }
    }
  }

  bool Step() final {
    if (!_open) {
      _writer->OpenRegion(_planned);
      _open = true;
    }
    if (_row != _rows.size()) {
      const auto n = std::min(_rows.size() - _row, kMergeStepRows);
      if (_planned.min == _planned.max) {
        _writer->WriteRepeated(n, _planned.min);
      } else {
        _values.resize(n);
        for (size_t k = 0; k != n; ++k) {
          _values[k] = _inputs[_rows[_row + k]].Next();
        }
        _writer->Write(_values);
      }
      _row += n;
      return true;
    }
    if (!_closed) {
      _writer->CloseRegion();
      _closed = true;
      return true;
    }
    _writer->Finalize();
    return false;
  }

 private:
  NormColumnWriter* _writer;
  MergeOrder::InputIds _rows;
  NormStats _planned;
  std::vector<OrderedNormInput> _inputs;
  std::vector<uint32_t> _values;
  size_t _row = 0;
  bool _open = false;
  bool _closed = false;
};

class PermutedNormItem final : public MergeItem {
 public:
  PermutedNormItem(NormColumnWriter& writer, std::vector<NormPiece>&& pieces,
                   const NormStats& planned, const MergeOrder& order)
    : _writer{&writer},
      _pieces{std::move(pieces)},
      _permutation{order.Permutation()},
      _planned{planned} {
    if (_planned.min != _planned.max) {
      _live.values.reserve(_permutation.size());
    }
  }

  bool Step() final {
    if (!_open) {
      _writer->OpenRegion(_planned);
      _open = true;
    }
    const bool constant = _planned.min == _planned.max;
    if (!constant && _next != _pieces.size()) {
      if (!_cursor) {
        _cursor.emplace(_pieces[_next]);
      }
      if (!_cursor->Step(_live, _values)) {
        _cursor.reset();
        ++_next;
      }
      return true;
    }
    if (_row != _permutation.size()) {
      SDB_ASSERT(constant || _live.values.size() == _permutation.size());
      const auto n =
        std::min<uint64_t>(_permutation.size() - _row, kMergeStepRows);
      if (constant) {
        _writer->WriteRepeated(n, _planned.min);
      } else {
        _values.resize(n);
        for (size_t k = 0; k != n; ++k) {
          _values[k] = _live.values[_permutation[_row + k]];
        }
        _writer->Write(_values);
      }
      _row += n;
      return true;
    }
    if (!_closed) {
      _writer->CloseRegion();
      _closed = true;
      return true;
    }
    _writer->Finalize();
    return false;
  }

 private:
  NormColumnWriter* _writer;
  std::vector<NormPiece> _pieces;
  std::span<const uint32_t> _permutation;
  NormStats _planned;
  LiveNorms _live;
  std::optional<PieceCursor> _cursor;
  std::vector<uint32_t> _values;
  size_t _next = 0;
  size_t _row = 0;
  bool _open = false;
  bool _closed = false;
};

class SparseNormItem final : public MergeItem {
 public:
  SparseNormItem(NormColumnWriter& writer, std::vector<NormPiece>&& pieces,
                 const NormStats& planned, uint64_t rows)
    : _writer{&writer}, _pieces{std::move(pieces)}, _rows{rows} {
    std::erase_if(
      _pieces, [](const NormPiece& piece) { return piece.planned.max == 0; });
    _entries.reserve(planned.non_zero);
    _writer->OpenRegion(planned);
    SDB_ASSERT(_writer->Sparse());
  }

  bool Step() final {
    if (_next != _pieces.size()) {
      Gather();
      return true;
    }
    if (_ends.empty()) {
      SplitByWindow();
      return true;
    }
    if (_row != _rows) {
      WriteWindow();
      return true;
    }
    if (!_closed) {
      _writer->CloseRegion();
      _closed = true;
      return true;
    }
    _writer->Finalize();
    return false;
  }

 private:
  void Gather() {
    const auto& piece = _pieces[_next];
    const auto& region = piece.reader->Region(piece.region);
    const auto first = region.first_doc + _gathered;
    const auto n = std::min<uint32_t>(region.end_doc - first, kMergeStepRows);
    CollectLive(piece, first, n, _entries);
    _gathered += static_cast<doc_id_t>(n);
    if (region.first_doc + _gathered == region.end_doc) {
      _gathered = 0;
      ++_next;
    }
  }

  void SplitByWindow() {
    _ends.resize((_rows >> kNormWindowShift) + 1);
    for (const auto& entry : _entries) {
      ++_ends[entry.row >> kNormWindowShift];
    }
    size_t end = 0;
    for (auto& window : _ends) {
      end += std::exchange(window, end);
    }
    std::vector<NormEntry> split(_entries.size());
    for (const auto& entry : _entries) {
      split[_ends[entry.row >> kNormWindowShift]++] = entry;
    }
    _entries = std::move(split);
  }

  void WriteWindow() {
    const auto window = _row >> kNormWindowShift;
    const auto n = std::min<uint64_t>(_rows - _row, kNormWindowDocs);
    const auto entries =
      std::span{_entries}.subspan(_written, _ends[window] - _written);
    absl::c_sort(entries, [](const NormEntry& left, const NormEntry& right) {
      return left.row < right.row;
    });
    _writer->Write(entries, n);
    _written = _ends[window];
    _row += n;
  }

  NormColumnWriter* _writer;
  std::vector<NormPiece> _pieces;
  uint64_t _rows;
  std::vector<NormEntry> _entries;
  std::vector<size_t> _ends;
  size_t _next = 0;
  size_t _written = 0;
  uint64_t _row = 0;
  doc_id_t _gathered = 0;
  bool _closed = false;
};

}  // namespace

const TermReader* MemberTerms(const SegmentView& reader, field_id id,
                              DictMember member) {
  for (const auto* terms : reader.Fields(id)) {
    if (terms->meta().dict.member == member) {
      return terms;
    }
  }
  return nullptr;
}

const NormColumnReader* SourceNormColumn(const MergeSource& source,
                                         field_id id) {
  const auto* terms = MemberTerms(
    *source.reader, SourceFieldOf(source.fields, id), DictMember::Strings);
  if (!terms || !field_limits::valid(terms->meta().norm)) {
    return nullptr;
  }
  return source.reader->Base().Reader().Norms().Column(terms->meta().norm);
}

bool HasNormColumn(std::span<const MergeSource> sources, field_id id) {
  return absl::c_any_of(sources, [&](const MergeSource& source) {
    return SourceNormColumn(source, id);
  });
}

std::unique_ptr<MergeItem> MergeNormColumn(NormColumnWriter& writer,
                                           field_id id,
                                           std::span<const MergeSource> sources,
                                           const MergeOrder* order) {
  if (!order) {
    return std::make_unique<ConcatNormItem>(writer, id, sources);
  }
  auto pieces = NormPieces(id, sources);
  const auto planned = PlannedNorms(pieces);
  if (PickNormLayout(planned).sparse) {
    return std::make_unique<SparseNormItem>(writer, std::move(pieces), planned,
                                            order->Rows());
  }
  if (order->Permuted()) {
    return std::make_unique<PermutedNormItem>(writer, std::move(pieces),
                                              planned, *order);
  }
  return std::make_unique<OrderedNormItem>(writer, id, sources, planned,
                                           *order);
}

NormStats PlannedNorms(std::span<const MergeSource> sources, field_id id) {
  return PlannedNorms(NormPieces(id, sources));
}

uint64_t NormMergeBytes(MergedDocOrder order, const NormStats& planned,
                        uint64_t docs, size_t inputs) noexcept {
  constexpr uint64_t kStepBytes = kMergeStepRows * sizeof(uint32_t);
  const auto window = std::min(planned.non_zero, kMergeStepRows) *
                      sizeof(NormEntry) * kVectorGrowth;
  if (order != MergedDocOrder::Concatenated && PickNormLayout(planned).sparse) {
    return planned.non_zero * 2 * sizeof(NormEntry) + window;
  }
  switch (order) {
    case MergedDocOrder::Concatenated:
      return kStepBytes + (planned.min == 0 ? 2 * window : 0);
    case MergedDocOrder::Interleaved:
      return kStepBytes + inputs * kOrderedNormChunk * sizeof(uint32_t);
    case MergedDocOrder::Permuted:
      return 2 * kStepBytes + docs * sizeof(uint32_t);
  }
  SDB_UNREACHABLE();
}

}  // namespace irs
