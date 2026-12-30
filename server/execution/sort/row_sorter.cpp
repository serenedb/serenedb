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

#include "server/execution/sort/row_sorter.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <iterator>
#include <utility>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/math/lower_bound.hpp"

namespace irs {
namespace {

constexpr size_t kPagesPerThread = 256;
constexpr size_t kPagesPerRun = 3;
constexpr size_t kLeastRuns = kPagesPerThread / kPagesPerRun;

void AskFor(duckdb::ClientContext& context,
            duckdb::TemporaryMemoryState& memory, size_t bytes) {
  const size_t limit =
    duckdb::TemporaryMemoryManager::Get(context).GetMemoryLimit(context);
  memory.SetRemainingSizeAndUpdateReservation(context, std::min(bytes, limit));
}

size_t OutputBytes(const duckdb::LogicalType& type) {
  switch (type.InternalType()) {
    case duckdb::PhysicalType::STRUCT:
      return absl::c_accumulate(duckdb::StructType::GetChildTypes(type),
                                size_t{0}, [](size_t bytes, const auto& child) {
                                  return bytes + OutputBytes(child.second);
                                });
    case duckdb::PhysicalType::ARRAY:
      return duckdb::ArrayType::GetSize(type) *
             OutputBytes(duckdb::ArrayType::GetChildType(type));
    default:
      return duckdb::GetTypeIdSize(type.InternalType());
  }
}

size_t OutputBytes(const std::vector<duckdb::LogicalType>& types) {
  return absl::c_accumulate(types, size_t{0},
                            [](size_t bytes, const duckdb::LogicalType& type) {
                              return bytes + OutputBytes(type);
                            });
}

size_t BytesOf(std::span<const SortedPiece> pieces) {
  return absl::c_accumulate(pieces, size_t{0},
                            [](size_t bytes, const SortedPiece& piece) {
                              return bytes + piece.Bytes();
                            });
}

size_t CachedRows(size_t row_bytes, size_t threads) {
  constexpr size_t kShare = 3;
  constexpr size_t kStep = 64;
  constexpr size_t kLeast = STANDARD_VECTOR_SIZE / 4;
  const size_t rows =
    CachedBytes(threads) / kShare / std::max<size_t>(row_bytes, 1);
  return std::clamp<size_t>(rows / kStep * kStep, kLeast, STANDARD_VECTOR_SIZE);
}

}  // namespace

RowSorter::RowSorter(duckdb::ClientContext& context, const RowFormat& format,
                     KnownRows* known, size_t expected_rows, Reader reader)
  : _context{context},
    _format{format},
    _known{known},
    _expected_rows{std::min(expected_rows, size_t{1} << 40)},
    _reader{reader},
    _allocator{context.memory->sort_allocator},
    _threads{duckdb::TaskScheduler::QueryThreads(context)},
    _can_spill{
      duckdb::BufferManager::GetBufferManager(context).HasTemporaryDirectory()},
    _always_spills{_can_spill && SDB_FAILURE_ARMED("force_external")},
    _memory{duckdb::TemporaryMemoryManager::Get(context).Register(context)},
    _memory_limit{
      duckdb::TemporaryMemoryManager::Get(context).GetMemoryLimit(context)} {}

RowSorter::UnitSize RowSorter::NextUnit() const {
  constexpr size_t kLeast = size_t{1} << 16;
  constexpr size_t kMost = size_t{1} << 25;
  constexpr size_t kMostOwnCache = size_t{5} << 19;
  constexpr size_t kHeldPerRow = 8;
  const size_t beside = RowUnit::BytesBesideRow(_format);
  const size_t row = CollectedRowBytes() + beside;
  size_t wanted = CachedBytes(_threads);
  if (_format.RowsStay()) {
    wanted = std::min(wanted / beside * row, kMost);
  } else {
    const size_t large = kMostOwnCache + kSharedCache / _threads;
    const size_t rows = std::max(SortedRows(), _expected_rows);
    if (_threads * (large / row) * HeldRowBytes() <= kHeldPerRow * rows) {
      wanted = large;
    }
  }
  const size_t bytes = std::clamp(ThreadShare() / 16, kLeast, wanted);
  return {.bytes = bytes, .rows = bytes / row};
}

double RowSorter::SortedPart() const {
  const size_t collecting = _collecting.load(std::memory_order_relaxed);
  if (collecting == 0) {
    return 1;
  }
  const auto sorted = static_cast<double>(SortedRows());
  if (sorted == 0) {
    return 0;
  }
  const auto collected =
    static_cast<double>(collecting *
                        _unit_rows.load(std::memory_order_relaxed)) /
    2;
  return sorted / (sorted + collected);
}

size_t RowSorter::PageBytes() const {
  constexpr size_t kLeast = size_t{1} << 14;
  constexpr size_t kMost = size_t{1} << 18;
  return std::max(std::clamp(ThreadShare() / kPagesPerThread, kLeast, kMost),
                  RowBytes());
}

size_t RowSorter::KeptBytes() const {
  if (_reader == Reader::PassesRowsOn) {
    return 0;
  }
  const size_t row = RowBytes();
  const size_t kept = OutputBytes(_format.Columns().OutputTypes()) + row -
                      std::min(row, _format.Width());
  return (SortedRows() + _threads * STANDARD_VECTOR_SIZE) * kept;
}

size_t RowSorter::MergingBytes(size_t runs) const {
  const size_t more_runs = runs - std::min(runs, _runs.size());
  const size_t page_of_each_run = absl::c_accumulate(
    _runs, more_runs * PageBytes(), [](size_t bytes, const SpilledRun& run) {
      return bytes + math::DivCeil64(run.bytes, run.pages.size());
    });
  return 4 *
           RoundRowsOf(runs == 0 ? _format.Width() : RowBytes(),
                       _pieces.size() + runs, _threads) *
           sizeof(ordering::WordRow) +
         kPagesPerRun * page_of_each_run;
}

size_t RowSorter::WritingBytes() const {
  const size_t pieces = _piece_count.load(std::memory_order_relaxed);
  return _collecting.load(std::memory_order_relaxed) *
         (4 * RoundRowsOf(_format.Width(), pieces, _threads) *
            sizeof(ordering::WordRow) +
          kPagesPerRun * PageBytes());
}

size_t RowSorter::RowBytes() const {
  return std::max<size_t>(_sorted_bytes.load(std::memory_order_relaxed) /
                            std::max<size_t>(SortedRows(), 1),
                          1);
}

size_t RowSorter::PartRows(size_t pieces, size_t runs) const {
  constexpr size_t kLeast = size_t{1} << 20;
  constexpr size_t kOfPiece = size_t{1} << 12;
  constexpr size_t kRowOverhead = 64;
  constexpr size_t kPagesOfRun = 8;
  if (_context.config.verify_parallelism) {
    return STANDARD_VECTOR_SIZE;
  }
  const size_t row = RowBytes();
  const size_t in_memory =
    std::max(kLeast, pieces * kOfPiece) / (row + kRowOverhead);
  const size_t in_pages = runs * kPagesOfRun * PageBytes() / row;
  return std::max<size_t>({in_memory, in_pages, 1});
}

size_t RowSorter::CountParts(size_t rows, size_t part_rows,
                             size_t per_thread) const {
  constexpr size_t kLeastFreed = 32;
  size_t most = _threads == 1 ? 1 : per_thread * _threads;
  if (TakesBlocks()) {
    most = std::max(most, kLeastFreed);
  }
  return std::clamp<size_t>(rows / part_rows, 1, most);
}

size_t RowSorter::RunsPerThread() const {
  return std::max(ThreadShare() / (kPagesPerRun * PageBytes()), kLeastRuns);
}

size_t RowSorter::MostRuns() const {
  constexpr size_t kFewerThreads = 4;
  const bool has_helpers =
    2 * _collecting.load(std::memory_order_relaxed) >= _threads;
  return RunsPerThread() *
         (has_helpers ? std::min(_threads, kFewerThreads) : _threads);
}

size_t RowSorter::RoomForPieces() const {
  if (_always_spills) {
    return 0;
  }
  const size_t memory = _memory->GetReservation();
  const size_t collecting = CollectingBytes();
  return memory > 2 * collecting ? memory - collecting : memory / 2;
}

bool RowSorter::HasRoomFor(size_t used) const {
  return !_has_spilled.load(std::memory_order_relaxed) &&
         used <= RoomForPieces() &&
         used + CollectingBytes() <=
           std::min<size_t>({_asked_until, _memory->GetReservation(),
                             _memory->GetRemainingSize()});
}

size_t RowSorter::SpillStep() const {
  const size_t room = RoomForPieces();
  return std::clamp(_spilled / 8, room / 8, room / 2);
}

void RowSorter::AskForMemory() {
  constexpr size_t kStepShare = 8;
  const size_t wanted = _used + _spilling + CollectingBytes();
  if (wanted > _memory->GetRemainingSize()) {
    AskFor(_context, *_memory, 2 * wanted);
  } else if (wanted >
             std::min<size_t>(_asked_until, _memory->GetReservation())) {
    _memory->UpdateReservation(_context);
  } else {
    return;
  }
  _asked_until = wanted + wanted / kStepShare;
}

std::optional<std::string> RowSorter::Bound() const {
  return _known ? _known->Boundary().Key().Newest() : std::nullopt;
}

std::optional<std::string> RowSorter::BoundToCut() const {
  return _known && SortedRows() / 2 >= _known->Limit() ? Bound() : std::nullopt;
}

bool RowSorter::IsInside(uint64_t row, const std::string& bound) const {
  return _format.SortKeyOf(row) <= bound;
}

template<typename RowOf>
size_t RowSorter::RowsInside(const std::optional<std::string>& bound,
                             size_t rows, const RowOf& row_of) const {
  return bound
           ? PartitionIndex(
               0, rows, [&](size_t at) { return IsInside(row_of(at), *bound); })
           : rows;
}

void RowSorter::Append(Local& local, duckdb::DataChunk& rows) {
  SDB_ASSERT(rows.size() != 0);
  if (local.unit->Size() == 0) {
    const bool is_first = local.unit_size.bytes == 0;
    if (is_first && _used.load(std::memory_order_relaxed) != 0) {
      AddPieces(local);
    }
    local.unit_size = NextUnit();
    _unit_rows.store(local.unit_size.rows, std::memory_order_relaxed);
  }
  const size_t before = local.unit->Bytes();
  local.unit->Append(rows, local.unit_size.rows, LeavesCache());
  const size_t chunk_bytes = local.unit->Bytes() - before;
  if (IsFull(local, chunk_bytes)) {
    _context.InterruptCheck();
    SortUnit(local, RowUnit::Rows::Copied);
    AddPieces(local);
  }
}

bool RowSorter::IsFull(const Local& local, size_t chunk_bytes) const {
  constexpr size_t kLeastUnitsPerLimit = 32;
  constexpr size_t kLeastRows = STANDARD_VECTOR_SIZE / 4;
  const RowUnit& unit = *local.unit;
  if (unit.Bytes() + HeldCopies() * chunk_bytes > local.unit_size.bytes) {
    return true;
  }
  if (!_known) {
    return false;
  }
  const size_t limit = _known->Limit();
  const size_t sorted = SortedRows();
  if (sorted < limit) {
    return sorted + unit.Size() * _threads >= limit;
  }
  const size_t rows = limit / std::max(2 * _threads, kLeastUnitsPerLimit);
  return unit.Size() >= std::max(rows, kLeastRows);
}

void RowSorter::SortUnit(Local& local, RowUnit::Rows placed) {
  RowUnit& unit = *local.unit;
  unit.Sort();
  const size_t rows = _known ? CountUnit(local) : unit.Size();
  if (rows == 0) {
    unit.Clear();
  } else {
    const auto& piece = local.pieces.emplace_back(unit.TakeFirst(
      rows, LeavesCache(), TakesBlocks() ? RowUnit::Rows::InBlocks : placed));
    _sorted_rows.fetch_add(rows, std::memory_order_relaxed);
    _sorted_bytes.fetch_add(piece.Bytes(), std::memory_order_relaxed);
  }
  CutPieces(local);
}

size_t RowSorter::CountUnit(Local& local) const {
  constexpr size_t kPoints = 16;
  const auto row_of = [&](size_t at) { return local.unit->SortedRow(at); };
  const size_t rows = std::min(local.unit->Size(), _known->Limit());
  const size_t step = math::DivCeil64(rows, kPoints);
  for (size_t begin = 0; begin < rows; begin += step) {
    const size_t count = std::min(step, rows - begin);
    local.points.push_back(
      {_format.SortKeyOf(row_of(begin + count - 1)), count});
  }
  _known->Add(local.points);
  return RowsInside(Bound(), rows, row_of);
}

void RowSorter::CutPieces(Local& local) {
  const auto bound = BoundToCut();
  if (!bound) {
    return;
  }
  for (SortedPiece& piece : local.pieces) {
    const auto row_of = [&](size_t at) { return piece.Row(at); };
    const size_t half = piece.size / 2;
    if (IsInside(row_of(half), *bound)) {
      continue;
    }
    const size_t rows = piece.size;
    const size_t bytes = piece.Bytes();
    if (const size_t inside = RowsInside(bound, half, row_of); inside != 0) {
      local.unit->Shorten(piece, inside);
    } else {
      piece = {};
    }
    _sorted_bytes.fetch_sub(bytes - piece.Bytes(), std::memory_order_relaxed);
    _sorted_rows.fetch_sub(rows - piece.size, std::memory_order_relaxed);
  }
  std::erase_if(local.pieces,
                [](const SortedPiece& piece) { return piece.size == 0; });
}

void RowSorter::Finish(Local& local) {
  if (local.unit->Size() != 0) {
    const bool is_alone =
      SortedRows() == 0 && _collecting.load(std::memory_order_relaxed) == 1;
    SortUnit(local,
             is_alone ? RowUnit::Rows::Collected : RowUnit::Rows::Copied);
  }
  local.unit.reset();
  _collecting.fetch_sub(1, std::memory_order_relaxed);
  if (!local.pieces.empty() || local.pieces_bytes != 0) {
    AddPieces(local);
  }
  if (_has_spilled.load(std::memory_order_relaxed)) {
    MakeRoomToMerge();
    Help(local);
  }
}

void RowSorter::MakeRoomToMerge() {
  constexpr size_t kIdleShare = 8;
  size_t merging = 0;
  {
    const absl::MutexLock lock{&_mutex};
    const size_t runs = _runs.size() + _jobs.size();
    if (runs == 0 || _pieces.empty()) {
      return;
    }
    merging = MergingBytes(runs + 1);
  }
  const size_t wanted = CollectingBytes() + _threads * merging;
  const size_t not_free =
    duckdb::BufferPool::Get().MissingFor(_context, wanted + KeptBytes());
  SpillPlan plan;
  {
    const absl::MutexLock lock{&_mutex};
    const size_t needed = _used + wanted;
    const size_t missing =
      std::max(needed - std::min<size_t>(needed, _memory->GetReservation()),
               NotFreed(not_free));
    if (missing > _threads / kIdleShare * merging) {
      plan = PlanSpill(std::min(missing, BytesOf(_pieces)));
    }
  }
  StartJob(std::move(plan));
}

size_t RowSorter::MissingMemory(const Local& local) const {
  if (!_can_spill) {
    return 0;
  }
  const size_t rows = absl::c_accumulate(
    local.pieces, size_t{0},
    [](size_t rows, const SortedPiece& piece) { return rows + piece.size; });
  const size_t unit_rows = std::min(rows, local.unit_size.rows);
  return duckdb::BufferPool::Get().MissingFor(
    _context, CollectingBytes(unit_rows) + KeptBytes() + WritingBytes());
}

void RowSorter::AddPieces(Local& local) {
  const bool may_cut = _known && local.unit;
  const size_t bytes = BytesOf(local.pieces);
  _context.counters.total_memory_allocated +=
    bytes - std::min(bytes, local.pieces_bytes);
  const size_t missing = MissingMemory(local);
  const size_t used = _used += bytes - std::exchange(local.pieces_bytes, bytes);
  if (may_cut && missing == 0 && HasRoomFor(used)) {
    return;
  }
  SortedPieces small;
  SpillPlan plan;
  bool may_wait = false;
  {
    const absl::MutexLock lock{&_mutex};
    AskForMemory();
    const size_t held = _used;
    const size_t over = held - std::min(held, RoomForPieces());
    const size_t not_freed = NotFreed(missing);
    const bool spills = _can_spill && (over != 0 || not_freed != 0);
    if (spills || !may_cut) {
      absl::c_move(local.pieces, std::back_inserter(_pieces));
      _piece_count = _pieces.size();
      local.pieces.clear();
      local.pieces_bytes = 0;
    }
    if (not_freed != 0) {
      const size_t wanted = std::max({over, not_freed, SpillStep()});
      plan = PlanSpill(std::min(wanted, BytesOf(_pieces)));
    } else if (spills) {
      plan = PlanSpill(std::max(over, SpillStep()));
    } else {
      small = TakeSmallPieces();
    }
    may_wait = _spilling != 0 || !_jobs.empty() || plan.disk_is_full;
  }
  StartJob(std::move(plan));
  while (!small.empty()) {
    JoinPieces(local, std::move(small));
    const absl::MutexLock lock{&_mutex};
    small = TakeSmallPieces();
  }
  const auto has_room = [&] {
    _mutex.AssertHeld();
    return _failed || _spilling == 0 ||
           (missing == 0 && _used + _spilling <= RoomForPieces());
  };
  const auto may_go_on = [&] {
    _mutex.AssertHeld();
    return has_room() || HasFreePart();
  };
  while (may_wait) {
    Help(local);
    const absl::MutexLock lock{&_mutex};
    _mutex.Await(absl::Condition(&may_go_on));
    may_wait = !has_room();
  }
}

SortedPieces RowSorter::TakeSmallPieces() {
  constexpr size_t kTogether = 16;
  const size_t most =
    _context.config.verify_parallelism ? 2 * kTogether : size_t{1} << 11;
  if (_pieces.size() <= most || !_runs.empty() || !_jobs.empty() ||
      _spilling != 0) {
    return {};
  }
  const bool has_new = _pieces.size() - _joined >= kTogether;
  const size_t first = has_new ? _pieces.size() - kTogether : 0;
  const std::span taken = std::span{_pieces}.subspan(first, kTogether);
  const size_t bytes = BytesOf(taken);
  if (_used + bytes > RoomForPieces()) {
    return {};
  }
  _used += bytes;
  SortedPieces pieces{std::make_move_iterator(taken.begin()),
                      std::make_move_iterator(taken.end())};
  const auto begin = _pieces.begin() + static_cast<ptrdiff_t>(first);
  _pieces.erase(begin, begin + static_cast<ptrdiff_t>(kTogether));
  _piece_count = _pieces.size();
  _joined -= has_new ? 0 : kTogether;
  return pieces;
}

void RowSorter::JoinPieces(Local& local, SortedPieces pieces) {
  const size_t bytes = BytesOf(pieces);
  SortedPiece joined;
  {
    RowMerge merge{_context, _format, std::move(pieces), {}, {}};
    joined = RowMerge::Scan{merge, 0, local.buffers}.WritePiece();
    if (joined.addresses) {
      for (SortedPiece& piece : merge.TakePieces()) {
        absl::c_move(piece.rows, std::back_inserter(joined.rows));
        joined.texts.Add(std::move(piece.texts));
      }
    }
  }
  _sorted_bytes.fetch_add(joined.Bytes() - bytes, std::memory_order_relaxed);
  const absl::MutexLock lock{&_mutex};
  _used += joined.Bytes();
  _used -= 2 * bytes;
  _pieces.push_back(std::move(joined));
  std::swap(_pieces[_joined++], _pieces.back());
  _piece_count = _pieces.size();
}

size_t RowSorter::NotFreed(size_t bytes) const {
  return bytes - std::min(bytes, _spilling);
}

size_t RowSorter::RoomOnDisk() const {
  const size_t room =
    duckdb::BufferManager::GetBufferManager(_context).RoomOnDisk();
  return room - std::min(room, _spilling);
}

RowSorter::SpillPlan RowSorter::PlanSpill(size_t wanted) {
  size_t bytes = 0;
  size_t count = 0;
  while (count != _pieces.size() && bytes < wanted) {
    bytes += _pieces[count++].Bytes();
  }
  if (count == 0 || bytes < wanted) {
    return {};
  }
  const size_t room = RoomOnDisk();
  while (count != 0 && bytes > room) {
    bytes -= _pieces[--count].Bytes();
  }
  if (count == 0) {
    return {.pieces = {}, .runs = {}, .bytes = 0, .disk_is_full = true};
  }
  return TakePieces(count);
}

RowSorter::SpillPlan RowSorter::TakePieces(size_t count) {
  const size_t bytes = BytesOf(std::span{_pieces}.first(count));
  const auto end = _pieces.begin() + static_cast<ptrdiff_t>(count);
  SortedPieces pieces{std::make_move_iterator(_pieces.begin()),
                      std::make_move_iterator(end)};
  _pieces.erase(_pieces.begin(), end);
  _piece_count = _pieces.size();
  _joined -= std::min(_joined, count);
  _used -= bytes;
  _spilling += bytes;
  _spilled += bytes;
  return {.pieces = std::move(pieces), .runs = {}, .bytes = bytes};
}

RowSorter::SpillPlan RowSorter::PlanJoin() {
  const size_t count = std::min(RunsPerThread(), _runs.size() / 2);
  size_t bytes = 0;
  for (const SpilledRun& run : std::span{_runs}.first(count)) {
    bytes += run.bytes;
  }
  if (bytes > RoomOnDisk()) {
    return {};
  }
  const auto end = _runs.begin() + static_cast<ptrdiff_t>(count);
  SpilledRuns runs{std::make_move_iterator(_runs.begin()),
                   std::make_move_iterator(end)};
  _runs.erase(_runs.begin(), end);
  return {.pieces = {}, .runs = std::move(runs), .bytes = 0};
}

void RowSorter::StartJob(SpillPlan plan) {
  if (plan.disk_is_full && duckdb::BufferPool::Get().MissingFor(
                             _context, 2 * CollectingBytes()) != 0) {
    const absl::MutexLock lock{&_mutex};
    plan = TakePieces(std::min<size_t>(_pieces.size(), 1));
  }
  auto& [pieces, runs, bytes, disk_is_full] = plan;
  if (pieces.empty() && runs.empty()) {
    return;
  }
  absl::Cleanup fail = [this] {
    const absl::MutexLock lock{&_mutex};
    _failed = true;
  };
  const auto bound = Bound();
  size_t held_rows = 0;
  size_t held_bytes = 0;
  size_t rows = 0;
  for (const SortedPiece& piece : pieces) {
    held_rows += piece.size;
    held_bytes += piece.Bytes();
    rows +=
      RowsInside(bound, piece.size, [&](size_t at) { return piece.Row(at); });
  }
  for (const SpilledRun& run : runs) {
    held_rows += run.size;
    held_bytes += run.bytes;
    rows += run.size;
  }
  if (_known) {
    rows = std::min(rows, _known->Limit());
  }
  _sorted_rows.fetch_sub(held_rows - rows, std::memory_order_relaxed);
  if (rows == 0) {
    _sorted_bytes.fetch_sub(held_bytes, std::memory_order_relaxed);
    const absl::MutexLock lock{&_mutex};
    _spilling -= bytes;
    std::move(fail).Cancel();
    return;
  }
  constexpr size_t kPartsPerThread = 2;
  _has_spilled.store(true, std::memory_order_relaxed);
  const size_t part_rows = PartRows(pieces.size(), runs.size() + 1);
  auto merge = std::make_unique<RowMerge>(
    _context, _format, std::move(pieces), std::move(runs),
    MergeParts{.count = CountParts(rows, part_rows, kPartsPerThread),
               .range = {0, rows}});
  const size_t left = merge->Parts();
  auto job = std::make_shared<SpillJob>(SpillJob{
    .merge = std::move(merge),
    .files = nullptr,
    .page_bytes = PageBytes(),
    .bytes = bytes,
    .held_bytes = held_bytes,
    .pages = TrackedVector<TrackedVector<SpilledPage>>(left),
    .next = 0,
    .left = left,
  });
  const absl::MutexLock lock{&_mutex};
  job->files = FilesFor(held_bytes);
  _jobs.push_back(std::move(job));
  std::move(fail).Cancel();
}

std::shared_ptr<RunFiles> RowSorter::FilesFor(size_t bytes) {
  constexpr size_t kLeast = 16;
  constexpr size_t kMost = 64;
  constexpr size_t kLeastBytes = size_t{1} << 20;
  constexpr size_t kShareOfSorted = 2;
  const size_t count = std::clamp(_threads, kLeast, kMost);
  const size_t sorted = _sorted_bytes.load(std::memory_order_relaxed);
  if (!_files ||
      _in_files >= std::max(count * kLeastBytes, sorted / kShareOfSorted)) {
    _files = std::make_shared<RunFiles>(_context, count);
    _in_files = 0;
  }
  _in_files += bytes;
  return _files;
}

bool RowSorter::HasFreePart() const {
  return absl::c_any_of(
    _jobs, [](const auto& job) { return job->next != job->pages.size(); });
}

std::optional<RowSorter::SpillPart> RowSorter::TakePart() {
  for (const auto& job : _jobs) {
    if (job->next != job->pages.size()) {
      return SpillPart{job, job->next++};
    }
  }
  return std::nullopt;
}

void RowSorter::Help(Local& local) {
  while (true) {
    std::optional<SpillPart> part;
    {
      const absl::MutexLock lock{&_mutex};
      part = TakePart();
    }
    if (!part) {
      return;
    }
    WritePart(local, *part);
  }
}

void RowSorter::WritePart(Local& local, const SpillPart& part) {
  absl::Cleanup fail = [this] {
    const absl::MutexLock lock{&_mutex};
    _failed = true;
  };
  RunWriter writer{_context, _format,
                   part.job->files->FileOf(part.part, part.job->merge->Parts()),
                   part.job->page_bytes};
  RowMerge::Scan scan{*part.job->merge, part.part, local.buffers};
  scan.WritePages(writer);
  scan.Finish();
  auto pages = writer.TakePages();
  size_t stored = 0;
  for (const auto& page : pages) {
    stored += page.range.stored_size;
  }
  _context.counters.bytes_spilled += stored;
  const bool is_last = [&] {
    const absl::MutexLock lock{&_mutex};
    SpillJob& job = *part.job;
    job.pages[part.part] = std::move(pages);
    const size_t freed = job.merge->FreedBytes();
    _spilling -= freed - std::exchange(job.freed_bytes, freed);
    return --job.left == 0;
  }();
  if (is_last) {
    FinishJob(part.job);
  }
  std::move(fail).Cancel();
}

void RowSorter::FinishJob(const std::shared_ptr<SpillJob>& job) {
  SpilledRun run;
  run.ranges = job->merge->Ranges();
  for (auto& pages : job->pages) {
    run.Add(std::move(pages));
  }
  job->merge.reset();
  _sorted_bytes.fetch_add(run.bytes - job->held_bytes,
                          std::memory_order_relaxed);
  TrackedVector<SpilledPage> unneeded;
  SpillPlan plan;
  {
    const absl::MutexLock lock{&_mutex};
    _spilling -= job->bytes - job->freed_bytes;
    _jobs.remove(job);
    _runs.push_back(std::move(run));
    CutRuns(unneeded);
    if (_runs.size() > MostRuns()) {
      plan = PlanJoin();
    }
  }
  StartJob(std::move(plan));
}

void RowSorter::CutRuns(TrackedVector<SpilledPage>& cut) {
  const auto bound = BoundToCut();
  if (!bound) {
    return;
  }
  size_t rows = 0;
  size_t bytes = 0;
  for (SpilledRun& run : _runs) {
    rows += run.size;
    bytes += run.bytes;
    run.CutPages(PartitionIndex(0, run.pages.size(),
                                [&](size_t page) {
                                  return IsInside(
                                    run.pages[page].first_row.Least(), *bound);
                                }),
                 cut);
    rows -= run.size;
    bytes -= run.bytes;
  }
  _sorted_rows.fetch_sub(rows, std::memory_order_relaxed);
  _sorted_bytes.fetch_sub(bytes, std::memory_order_relaxed);
  std::erase_if(_runs, [](const SpilledRun& run) { return run.pages.empty(); });
}

RowSorter::Merging RowSorter::StartMerge(size_t batch_rows, RowRange range) {
  const absl::MutexLock lock{&_mutex};
  SDB_ASSERT(_jobs.empty());
  constexpr size_t kPartsPerThread = 8;
  constexpr size_t kExactPartsPerThread = 4;
  constexpr size_t kMostExactRows = size_t{1} << 16;
  constexpr size_t kPeakOfReadingRuns = 2;
  const size_t part_rows = PartRows(_pieces.size(), _runs.size());
  const size_t rows = std::min(range.end, SortedRows()) - range.begin;
  MergeParts parts{.range = range};
  if (batch_rows == 0) {
    parts.count = CountParts(rows, part_rows, kPartsPerThread);
  } else {
    const size_t of_thread = rows / (kExactPartsPerThread * _threads);
    const size_t exact_rows =
      _context.config.verify_parallelism
        ? part_rows
        : std::max(part_rows, std::min(of_thread, kMostExactRows));
    parts.exact_rows = math::DivCeil64(exact_rows, batch_rows) * batch_rows;
    parts.batch_rows = batch_rows;
  }
  const size_t page_bytes = PageBytes();
  const size_t runs = _runs.size();
  const size_t merging_bytes =
    (runs == 0 ? 1 : kPeakOfReadingRuns) * MergingBytes(runs);
  AskFor(_context, *_memory, _used + _threads * merging_bytes);
  const size_t memory = _memory->GetReservation();
  const size_t free = memory - std::min<size_t>(memory, _used);
  const size_t threads =
    runs == 0 ? _threads
              : std::clamp<size_t>(free / merging_bytes, 1, _threads);
  auto merge =
    std::make_unique<RowMerge>(_context, _format, std::exchange(_pieces, {}),
                               std::exchange(_runs, {}), parts);
  const auto& types = _format.Columns().OutputTypes();
  const size_t output_bytes = OutputBytes(types);
  const bool holds_rows =
    runs != 0 || absl::c_any_of(types, [](const duckdb::LogicalType& type) {
      return type.IsNested();
    });
  return {
    .merge = std::move(merge),
    .memory = std::move(_memory),
    .needed_bytes = _used + threads * merging_bytes,
    .chunk_rows = CachedRows(output_bytes, _threads),
    .row_bytes = RowBytes(),
    .output_row_bytes =
      std::max<size_t>(output_bytes + (holds_rows ? RowBytes() : 0), 1),
    .output_page_bytes = runs * page_bytes,
    .page_bytes = page_bytes,
    .threads = threads,
  };
}

size_t RowSorter::Merging::SplitForOneReader(duckdb::ClientContext& context) {
  constexpr size_t kLeastAhead = size_t{1} << 23;
  constexpr size_t kShareAhead = 64;
  constexpr size_t kLeastOfPiece = size_t{1} << 10;
  constexpr size_t kRowOverhead = 16;
  const size_t helpers = std::min(threads, merge->Parts());
  if (helpers < 2) {
    return helpers;
  }
  const auto bytes_of = [&](size_t parts) {
    return merge->Rows() / parts * output_row_bytes + output_page_bytes;
  };
  size_t parts = merge->Parts();
  size_t ahead = helpers * bytes_of(parts);
  if (merge->CanSplit()) {
    const size_t of_piece =
      std::clamp(merge->Pieces(), kLeastOfPiece, 2 * kLeastOfPiece);
    const size_t least_rows =
      merge->Pieces() * of_piece / (output_row_bytes + kRowOverhead);
    const size_t least_ahead = helpers * least_rows * output_row_bytes;
    const size_t share = needed_bytes / kShareAhead * of_piece / kLeastOfPiece *
                         of_piece / kLeastOfPiece;
    ahead =
      std::min(ahead, std::max(kLeastAhead, std::min(share, least_ahead)));
    const size_t part_rows =
      std::max<size_t>({ahead / (helpers * output_row_bytes), least_rows, 1});
    parts = std::max(parts, merge->Rows() / part_rows);
  }
  const size_t held = RoomFor(context, ahead) / bytes_of(parts);
  if (held > 1 && parts != merge->Parts()) {
    merge->SplitInto(parts);
  }
  return held;
}

size_t RowSorter::Merging::RoomFor(duckdb::ClientContext& context,
                                   size_t bytes) const {
  AskFor(context, *memory, needed_bytes + bytes);
  const size_t reserved = memory->GetReservation();
  return std::min(bytes, reserved - std::min(reserved, needed_bytes));
}

std::vector<KeyRange> RowSorter::Ranges() const {
  const absl::MutexLock lock{&_mutex};
  return RangesOf(_format.Columns().Keys().size(), _pieces, _runs);
}

}  // namespace irs
