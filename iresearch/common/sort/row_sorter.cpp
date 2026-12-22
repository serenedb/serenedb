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

#include "iresearch/common/sorting/row_sorter.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <array>
#include <limits>
#include <optional>
#include <utility>

#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs {

namespace tuning = ordering::tuning;

RowSorter::RowSorter(duckdb::ClientContext& context, const RowFormat& format)
  : _context{context},
    _format{format},
    _allocator{duckdb::BufferAllocator::Get(context)},
    _threads{duckdb::TaskScheduler::QueryThreads(context)},
    _can_spill{
      duckdb::BufferManager::GetBufferManager(context).HasTemporaryDirectory()},
    _always_spills{
      _can_spill &&
      duckdb::Settings::Get<duckdb::DebugForceExternalSetting>(context)},
    _memory{duckdb::TemporaryMemoryManager::Get(context).Register(context)} {}

size_t RowSorter::UnitBytes() const {
  return std::clamp<size_t>(_memory->GetReservation() / (16 * _threads),
                            tuning::kLeastUnit, tuning::kUnit);
}

size_t RowSorter::WideUnitBytes() const {
  return std::clamp<size_t>(_memory->GetReservation() / (4 * _threads),
                            tuning::kLeastUnit, tuning::kWideUnit);
}

size_t RowSorter::PageBytes() const {
  return std::clamp<size_t>(_memory->GetReservation() / (256 * _threads),
                            tuning::kLeastPage, tuning::kPage);
}

size_t RowSorter::CollectingBytes() const {
  return _collecting.load(std::memory_order_relaxed) *
         (RowUnit::MostBytes(_format, UnitBytes(), WideUnitBytes()) +
          2 * PageBytes());
}

size_t RowSorter::PartRowsOf(size_t runs) const {
  return std::max(tuning::kPartRows, 8 * runs * PageBytes() / _format.Width());
}

MergeParts RowSorter::PartsOf(size_t exact_rows) const {
  if (exact_rows != 0) {
    return {.exact_rows = exact_rows};
  }
  const size_t rows = SortedRows();
  const size_t part_rows = std::max(
    {std::clamp(rows / _threads / 8, tuning::kLeastPartRows, tuning::kPartRows),
     _pieces.size() * tuning::kPieceRowsPerPart,
     _runs.empty() ? 0 : PartRowsOf(_runs.size())});
  return {.count = std::max<size_t>(rows / part_rows, 1)};
}

size_t RowSorter::MergingBytes(size_t runs) const {
  return 4 *
           ordering::RoundRows(_pieces.size() + runs, RoundLeast(_pieces)) *
           sizeof(ordering::WordRow) +
         runs * tuning::kPagesPerRun * PageBytes();
}

size_t RowSorter::RoomForPieces() const {
  if (_always_spills) {
    return 0;
  }
  const size_t memory = _memory->GetReservation();
  const size_t collecting = CollectingBytes();
  return memory > 2 * collecting ? memory - collecting : memory / 2;
}

size_t RowSorter::SpillStep(size_t runs) const {
  return RoomForPieces() *
         std::min(tuning::kFirstSpill + runs, tuning::kMostSpill) /
         tuning::kSpillShares;
}

void RowSorter::AskFor(size_t bytes) {
  const size_t limit =
    duckdb::TemporaryMemoryManager::Get(_context).GetMemoryLimit(_context);
  _memory->SetRemainingSizeAndUpdateReservation(_context,
                                                std::min(bytes, limit));
}

void RowSorter::AskForMemory() {
  const size_t wanted = _used + _spilling + CollectingBytes();
  if (wanted > _memory->GetRemainingSize()) {
    AskFor(2 * wanted);
  } else {
    _memory->UpdateReservation(_context);
  }
}

void RowSorter::Append(Local& local, duckdb::DataChunk& rows) {
  local.unit->Append(rows);
  _rows.fetch_add(rows.size(), std::memory_order_relaxed);
  if (local.unit->Full(UnitBytes(), WideUnitBytes())) {
    AddPiece(local, local.unit->Sort());
  }
}

void RowSorter::Finish(Local& local) {
  std::optional<SortedPiece> last;
  if (local.unit->Size() != 0) {
    last.emplace(local.unit->Sort());
  }
  local.unit.reset();
  _collecting.fetch_sub(1, std::memory_order_relaxed);
  if (last) {
    AddPiece(local, *std::move(last));
  }
  {
    const absl::MutexLock lock{&_mutex};
    if (const size_t runs = _runs.size() + _jobs.size();
        runs != 0 && !_pieces.empty()) {
      const size_t memory = _memory->GetReservation();
      const size_t wanted =
        std::min(_threads * MergingBytes(runs), memory / 2);
      const size_t free = memory - std::min(memory, _used);
      if (wanted > free) {
        StartSpill(wanted - free + SpillStep(0));
      }
    }
  }
  Help(local);
}

void RowSorter::AddPiece(Local& local, SortedPiece piece) {
  auto added = std::make_shared<SortedPiece>(std::move(piece));
  _sorted_rows.fetch_add(added->size, std::memory_order_relaxed);
  if (!added->IsKept()) {
    if (local.levels.empty()) {
      local.levels.emplace_back();
    }
    local.levels.front().push_back(added);
  }
  {
    const absl::MutexLock lock{&_mutex};
    _used += added->Bytes();
    _pieces.push_back(std::move(added));
    AskForMemory();
    if (const size_t room = RoomForPieces(); _can_spill && _used > room) {
      StartSpill(std::max(_used - room, SpillStep(_started_runs)));
    }
  }
  JoinLevels(local);
  Help(local);
  const absl::MutexLock lock{&_mutex};
  const auto has_room = [this] {
    _mutex.AssertHeld();
    return _failed || _spilling == 0 ||
           _used + _spilling <= _memory->GetReservation();
  };
  _mutex.Await(absl::Condition(&has_room));
}

void RowSorter::JoinLevels(Local& local) {
  for (size_t level = 0; level < local.levels.size(); ++level) {
    while (local.levels[level].size() >= tuning::kJoinedPieces) {
      size_t bytes = 0;
      SortedPieces pieces = TakeJoined(local.levels[level], bytes);
      if (pieces.empty()) {
        return;
      }
      RowMerge merge{_context, _format, std::move(pieces), {}, {}};
      auto joined = std::make_shared<SortedPiece>(merge.Join(local.copier));
      if (local.levels.size() == level + 1) {
        local.levels.emplace_back();
      }
      local.levels[level + 1].push_back(joined);
      const absl::MutexLock lock{&_mutex};
      _used += joined->Bytes();
      _used -= 2 * bytes;
      _pieces.push_back(std::move(joined));
    }
  }
}

SortedPieces RowSorter::TakeJoined(
  std::vector<std::weak_ptr<SortedPiece>>& level, size_t& bytes) {
  SortedPieces pieces;
  const auto taken = level.begin() + tuning::kJoinedPieces;
  for (auto it = level.begin(); it != taken; ++it) {
    if (auto piece = it->lock()) {
      bytes += piece->Bytes();
      pieces.push_back(std::move(piece));
    }
  }
  level.erase(level.begin(), taken);
  const absl::MutexLock lock{&_mutex};
  if (pieces.size() < 2 || !_runs.empty() || !_jobs.empty() ||
      _used + bytes > RoomForPieces()) {
    return {};
  }
  std::erase_if(_pieces, [&](const auto& piece) {
    return absl::c_linear_search(pieces, piece);
  });
  _used += bytes;
  return pieces;
}

void RowSorter::StartSpill(size_t wanted) {
  size_t bytes = 0;
  size_t count = 0;
  while (count != _pieces.size() && (count == 0 || bytes < wanted)) {
    bytes += _pieces[count++]->Bytes();
  }
  const auto end = _pieces.begin() + static_cast<ptrdiff_t>(count);
  SortedPieces pieces{std::make_move_iterator(_pieces.begin()),
                      std::make_move_iterator(end)};
  _pieces.erase(_pieces.begin(), end);
  _used -= bytes;
  StartJob(std::move(pieces), {}, bytes);
}

void RowSorter::JoinRuns() {
  absl::c_sort(_runs, [](const auto& lhs, const auto& rhs) {
    return lhs->bytes < rhs->bytes;
  });
  const size_t count =
    std::min(_runs.size() - tuning::kMostRuns + 1, tuning::kMostRuns);
  const auto end = _runs.begin() + static_cast<ptrdiff_t>(count);
  SpilledRuns runs{std::make_move_iterator(_runs.begin()),
                   std::make_move_iterator(end)};
  _runs.erase(_runs.begin(), end);
  StartJob({}, std::move(runs), 0);
}

void RowSorter::StartJob(SortedPieces pieces, SpilledRuns runs, size_t bytes) {
  size_t rows = 0;
  for (const auto& piece : pieces) {
    rows += piece->size;
  }
  for (const auto& run : runs) {
    rows += run->size;
  }
  const MergeParts parts{.count = std::clamp<size_t>(
                           rows / PartRowsOf(runs.size()), 1, 8 * _threads)};
  auto merge = std::make_unique<RowMerge>(_context, _format, std::move(pieces),
                                          std::move(runs), parts);
  const size_t left = merge->Parts();
  _jobs.push_back(std::make_shared<SpillJob>(SpillJob{
    .merge = std::move(merge),
    .page_bytes = PageBytes(),
    .bytes = bytes,
    .pages = std::vector<std::vector<SpilledPage>>(left),
    .next = 0,
    .left = left,
  }));
  _spilling += bytes;
  ++_started_runs;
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
  if (!local.file) {
    local.file =
      duckdb::BufferManager::GetBufferManager(_context).CreateTemporaryRunFile(
        duckdb::MemoryTag::ORDER_BY);
  }
  PageWriter writer{_context, _format, local.file, part.job->page_bytes};
  RowMerge::Scan scan{*part.job->merge, part.part};
  std::array<ordering::WordRow, STANDARD_VECTOR_SIZE> rows;
  while (const size_t count = scan.Next(rows)) {
    _context.InterruptCheck();
    writer.Add(std::span{rows}.first(count));
  }
  auto pages = writer.Finish();
  size_t stored = 0;
  for (const auto& page : pages) {
    stored += page.range.stored_size;
  }
  duckdb::QueryProfiler::Get(_context).TrackBytesSpilled(stored);
  std::move(fail).Cancel();
  const absl::MutexLock lock{&_mutex};
  part.job->pages[part.part] = std::move(pages);
  if (--part.job->left == 0) {
    FinishJob(part.job);
  }
}

void RowSorter::FinishJob(const std::shared_ptr<SpillJob>& job) {
  auto run = std::make_shared<SpilledRun>();
  run->ranges = job->merge->Ranges();
  for (auto& pages : job->pages) {
    run->Add(std::move(pages));
  }
  _spilling -= job->bytes;
  _jobs.remove(job);
  _runs.push_back(std::move(run));
  if (_runs.size() > tuning::kMostRuns) {
    JoinRuns();
  }
}

RowSorter::Merging RowSorter::StartMerge(size_t exact_rows,
                                         size_t held_bytes) {
  const absl::MutexLock lock{&_mutex};
  SDB_ASSERT(_jobs.empty());
  const MergeParts parts = PartsOf(exact_rows);
  const size_t page_bytes = PageBytes();
  const size_t merging_bytes = MergingBytes(_runs.size());
  AskFor(_used + held_bytes + _threads * merging_bytes);
  const size_t memory = _memory->GetReservation();
  const size_t free = memory - std::min(memory, _used);
  const size_t threads = std::clamp<size_t>(free / merging_bytes, 1, _threads);
  return {
    .merge =
      std::make_unique<RowMerge>(_context, _format, std::exchange(_pieces, {}),
                                 std::exchange(_runs, {}), parts),
    .memory = std::move(_memory),
    .threads = threads,
    .page_bytes = page_bytes,
    .room = _can_spill ? free : std::numeric_limits<size_t>::max(),
  };
}

std::vector<KeyRange> RowSorter::Ranges() const {
  const absl::MutexLock lock{&_mutex};
  return RangesOf(_format.Columns().Keys().size(), _pieces, _runs);
}

}  // namespace irs
