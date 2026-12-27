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

#include "iresearch/index/filter_memory.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <array>
#include <bit>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <mutex>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/math_utils.hpp"

namespace irs {
namespace {

constexpr auto kPieceRows = FilterMemory::kPieceRows;

uint64_t BytesOf(const duckdb::Value& value) {
  uint64_t bytes = sizeof(value);
  if (value.IsNull()) {
    return bytes;
  }
  const auto type = value.type().InternalType();
  if (type == duckdb::PhysicalType::VARCHAR) {
    bytes += duckdb::StringValue::Get(value).size();
  } else if (value.type().IsNested()) {
    for (const auto& child : type == duckdb::PhysicalType::STRUCT
                               ? duckdb::StructValue::GetChildren(value)
                               : duckdb::ListOrArrayChildren(value)) {
      bytes += BytesOf(child);
    }
  }
  return bytes;
}

uint64_t BytesOf(const duckdb::Expression& expr) {
  uint64_t bytes = sizeof(duckdb::BoundFunctionExpression);
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONSTANT) {
    bytes += BytesOf(
      utils::downCast<duckdb::BoundConstantExpression>(expr).GetValue());
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) { bytes += BytesOf(child); });
  return bytes;
}

template<typename Visit>
void VisitWords(uint64_t first, uint64_t last, Visit visit) {
  while (first < last) {
    const auto next = std::min(last, (first / 64 + 1) * 64);
    visit(first / 64, (~uint64_t{0} >> (64 - (next - first))) << (first % 64));
    first = next;
  }
}

}  // namespace

bool FilterMemory::CameBefore(std::span<const RowFilter> filters) noexcept {
  static std::array<std::atomic<uint64_t>, 4096> last;
  uint64_t hash = 0;
  for (const auto& filter : filters) {
    hash += absl::HashOf(filter.field, filter.hash);
  }
  return last[hash % last.size()].exchange(hash, std::memory_order_relaxed) ==
         hash;
}

bool FilterMemory::Entry::FollowsFrom(std::span<const RowFilter> others) const {
  return absl::c_all_of(filters, [&](const Filter& filter) {
    return absl::c_any_of(others, [&](const RowFilter& other) {
      return filter.hash == other.hash && filter.field == other.field &&
             absl::c_equal(filter.path, other.path) &&
             filter.expr->Equals(*other.expr);
    });
  });
}

bool FilterMemory::Recall(std::span<const RowFilter> filters, uint64_t rows,
                          std::vector<uint64_t>& pieces) {
  if (_empty.load(std::memory_order_relaxed)) {
    return false;
  }
  const absl::MutexLock lock{&_mutex};
  const auto used = std::stable_partition(
    _entries.begin(), _entries.end(),
    [&](const Entry& entry) { return !entry.FollowsFrom(filters); });
  if (used == _entries.end()) {
    return false;
  }
  pieces.assign(math::DivCeil64(rows, 64 * kPieceRows), 0);
  for (auto entry = used; entry != _entries.end(); ++entry) {
    for (size_t word = 0; word != pieces.size(); ++word) {
      pieces[word] |= entry->pieces[word].load(std::memory_order_relaxed);
    }
  }
  return true;
}

bool FilterMemory::Remember(std::span<const RowFilter> filters, uint64_t rows,
                            Pieces& pieces) {
  const std::unique_lock lock{_mutex, std::try_to_lock};
  if (!lock) {
    return false;
  }
  const auto known = absl::c_find_if(_entries, [&](const Entry& entry) {
    return entry.filters.size() == filters.size() && entry.FollowsFrom(filters);
  });
  if (known != _entries.end()) {
    pieces = known->pieces;
    return true;
  }
  const auto words = math::DivCeil64(rows, 64 * kPieceRows);
  Entry entry{.bytes = sizeof(Entry) + words * sizeof(uint64_t)};
  for (const auto& filter : filters) {
    entry.bytes += BytesOf(*filter.expr);
  }
  const auto limit = rows / 8;
  if (entry.bytes > limit) {
    return true;
  }
  entry.filters.reserve(filters.size());
  for (const auto& [field, hash, expr, path] : filters) {
    entry.filters.push_back({
      .field = field,
      .hash = hash,
      .expr = expr->Copy(),
      .path = {path.begin(), path.end()},
    });
  }
  entry.pieces = std::make_shared<std::atomic<uint64_t>[]>(words);
  pieces = entry.pieces;
  _bytes += entry.bytes;
  auto kept = _entries.begin();
  for (; _bytes > limit; ++kept) {
    _bytes -= kept->bytes;
  }
  _entries.erase(_entries.begin(), kept);
  _entries.push_back(std::move(entry));
  _empty.store(false, std::memory_order_relaxed);
  return true;
}

void EmptyRows::Recall(FilterMemory& memory, std::span<const RowFilter> filters,
                       uint64_t rows, bool records) {
  _records = records ? &memory : nullptr;
  if (memory.Recall(filters, rows, _pieces)) {
    _rows = rows;
  }
}

uint64_t EmptyRows::Next(uint64_t row) const noexcept {
  if (row >= _rows) {
    return row;
  }
  const auto piece = row / kPieceRows;
  auto word = piece / 64;
  auto others = ~_pieces[word] & (~uint64_t{0} << (piece % 64));
  while (others == 0) {
    if (++word == _pieces.size()) {
      return _rows;
    }
    others = ~_pieces[word];
  }
  const auto next = word * 64 + std::countr_zero(others);
  return next == piece ? row : std::min(next * kPieceRows, _rows);
}

uint64_t EmptyRows::SkipVectors(uint64_t row) const noexcept {
  const auto next = Next(row);
  return next == _rows ? next : next - (next - row) % STANDARD_VECTOR_SIZE;
}

uint64_t EmptyRows::CountPieces(uint64_t first, uint64_t last) const noexcept {
  uint64_t pieces = 0;
  VisitWords(first, last, [&](uint64_t word, uint64_t bits) {
    pieces += std::popcount(_pieces[word] & bits);
  });
  return pieces;
}

uint64_t EmptyRows::CountOthers(uint64_t begin, uint64_t end) const noexcept {
  SDB_ASSERT(end <= _rows);
  return end - begin -
         kPieceRows *
           CountPieces(math::DivCeil64(begin, kPieceRows), end / kPieceRows);
}

EmptyRows::Others EmptyRows::KeepOthers(uint64_t anchor, duckdb::idx_t span,
                                        duckdb::SelectionVector& sel,
                                        duckdb::idx_t count) const {
  const auto end = anchor + span;
  SDB_ASSERT(end <= _rows);
  constexpr uint64_t kFewPieces = 8;
  if (CountPieces(anchor / kPieceRows, math::DivCeil64(end, kPieceRows)) <
      kFewPieces) {
    return {.offered = span, .kept = count};
  }
  const duckdb::SelectionVector every_row;
  const auto& listed = count == span ? every_row : sel;
  Others others;
  duckdb::idx_t i = 0;
  for (auto row = Next(anchor); row < end; row = Next(row)) {
    const auto first = static_cast<duckdb::idx_t>(row - anchor);
    row = std::min(end, (row / kPieceRows + 1) * kPieceRows);
    const auto last = static_cast<duckdb::idx_t>(row - anchor);
    others.offered += last - first;
    while (i < count && listed.get_index(i) < first) {
      ++i;
    }
    for (; i < count && listed.get_index(i) < last; ++i) {
      sel.set_index(others.kept++, listed.get_index(i));
    }
  }
  return others;
}

void EmptyRun::MarkGaps(uint64_t anchor, const duckdb::SelectionVector& sel,
                        duckdb::idx_t passed) {
  for (duckdb::idx_t i = 0; i < passed; ++i) {
    const auto row = anchor + sel.get_index(i);
    MarkUntil(row);
    _begin = row + 1;
  }
  MarkUntil(_end);
}

void EmptyRun::Mark(uint64_t end) {
  const auto first = math::DivCeil64(_begin, kPieceRows);
  const auto last =
    end == _rows ? math::DivCeil64(end, kPieceRows) : end / kPieceRows;
  if (first >= last || !_memory) {
    return;
  }
  if (!_pieces) {
    if (!_memory->Remember(_filters, _rows, _pieces)) {
      return;
    }
    if (!_pieces) {
      _memory = nullptr;
      return;
    }
  }
  VisitWords(first, last, [&](uint64_t word, uint64_t bits) {
    auto& pieces = _pieces[word];
    if ((pieces.load(std::memory_order_relaxed) & bits) != bits) {
      pieces.fetch_or(bits, std::memory_order_relaxed);
    }
  });
  _begin = last * kPieceRows;
}

}  // namespace irs
