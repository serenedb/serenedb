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

#include "server/storage/backup/pins.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <algorithm>
#include <utility>

#include "iresearch/index/files.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/catalog/log/log.hpp"

namespace sdb::catalog {
namespace {

constexpr uint8_t kAllKinds = (1U << irs::kFileKinds) - 1;

}  // namespace

Pins& Pins::Get() {
  static Pins gPins;
  return gPins;
}

void Pins::Load(duckdb::FileSystem& fs, const std::string& backups) {
  if (!duckdb::Path::IsRemote(backups) && !fs.DirectoryExists(backups)) {
    return;
  }
  std::vector<std::string> names;
  fs.ListFiles(backups,
               [&](duckdb::OpenFileInfo& info) {
                 if (!duckdb::FileSystem::IsDirectory(info) &&
                     !info.path.empty() && !info.path.ends_with('/')) {
                   names.push_back(std::move(info.path));
                 }
               },
               nullptr, {.strict = true});
  bool removed = false;
  for (auto& name : names) {
    const auto path = fs.JoinPath(backups, name);
    if (absl::EndsWith(name, irs::kReplacingSuffix) ||
        name.starts_with(kSessionPinPrefix)) {
      removed = fs.TryRemoveFile(path) || removed;
      continue;
    }
    Add(std::move(name), Log::ReadSegments(fs, path));
  }
  if (removed) {
    fs.SyncDirectory(backups);
  }
}

bool Pins::Reserve(std::string name) {
  absl::MutexLock lock{&_mutex};
  return _pins.try_emplace(std::move(name)).second;
}

void Pins::Add(std::string name, std::span<const uint64_t> segments) {
  absl::MutexLock lock{&_mutex};
  auto& pinned = _pins[std::move(name)];
  for (const auto segment : pinned) {
    if (--_held[segment] == 0) {
      _held.erase(segment);
    }
  }
  pinned.assign(segments.begin(), segments.end());
  for (const auto segment : pinned) {
    ++_held[segment];
  }
}

std::vector<ParkedFiles> Pins::Remove(std::string_view name) {
  std::vector<ParkedFiles> freed;
  absl::MutexLock lock{&_mutex};
  const auto it = _pins.find(name);
  if (it == _pins.end()) {
    return freed;
  }
  for (const auto segment : it->second) {
    if (--_held[segment] != 0) {
      continue;
    }
    _held.erase(segment);
    if (const auto parked = _parked.find(segment);
        parked != _parked.end() &&
        Free(parked->second, Named(segment), freed)) {
      _parked.erase(parked);
    }
  }
  _pins.erase(it);
  return freed;
}

void Pins::AddSnapshot(const irs::FilesById& files) {
  absl::MutexLock lock{&_mutex};
  _unstored = true;
  for (const auto& [id, named] : files) {
    SDB_ASSERT(!_parked.contains(id) ||
               (_parked.at(id).kinds & named.kinds) == 0);
    _snapshot[id].Add(named);
  }
}

std::vector<ParkedFiles> Pins::ReplaceSnapshot(irs::FilesById files,
                                               Tick commit) {
  std::vector<ParkedFiles> freed;
  uint64_t kept = 0;
  uint64_t pending = 0;
  absl::MutexLock lock{&_mutex};
  _unstored = false;
  _snapshot.swap(files);
  absl::erase_if(_parked, [&](auto& entry) {
    _mutex.AssertHeld();
    auto& parked = entry.second;
    const auto* named = Named(parked.id);
    if (Free(parked, named, freed)) {
      return true;
    }
    kept += named ? named->Bytes(parked.kinds) : 0;
    return false;
  });
  absl::erase_if(_pending, [&](const auto& entry) {
    const auto& file = entry.second;
    if (file.commit <= commit) {
      return true;
    }
    pending += file.files.Bytes(kAllKinds);
    return false;
  });
  _kept_bytes.store(kept, std::memory_order_relaxed);
  _pending_bytes.store(pending, std::memory_order_relaxed);
  return freed;
}

void Pins::AddPending(const irs::FilesById& files, Tick commit) {
  uint64_t bytes = 0;
  absl::MutexLock lock{&_mutex};
  for (const auto& [id, written] : files) {
    PendingFile file{.files = written, .commit = commit};
    if (const auto* named = Named(id)) {
      file.files.kinds &= static_cast<uint8_t>(~named->kinds);
    }
    if (file.files.kinds != 0) {
      bytes += file.files.Bytes(kAllKinds);
      [[maybe_unused]] const bool added = _pending.try_emplace(id, file).second;
      SDB_ASSERT(added);
    }
  }
  _pending_bytes.fetch_add(bytes, std::memory_order_relaxed);
}

void Pins::MovePending(std::span<const irs::SegmentFiles* const> replaced,
                       std::span<const irs::SegmentFiles* const> added,
                       Tick commit) {
  irs::containers::FlatHashSet<uint64_t> used;
  for (const auto* segment : added) {
    irs::ForEachSetBit(segment->kinds,
                       [&](uint32_t bit) { used.insert(segment->ids[bit]); });
  }
  uint64_t bytes = 0;
  absl::MutexLock lock{&_mutex};
  for (const auto* segment : replaced) {
    irs::ForEachSetBit(segment->kinds, [&](uint32_t bit) {
      _mutex.AssertHeld();
      const auto id = segment->ids[bit];
      const auto it = _pending.find(id);
      if (it != _pending.end() && !used.contains(id) && !Named(id)) {
        bytes += it->second.files.Bytes(kAllKinds);
        _pending.erase(it);
      }
    });
  }
  for (const auto* segment : added) {
    irs::ForEachSetBit(segment->kinds, [&](uint32_t bit) {
      _mutex.AssertHeld();
      const auto id = segment->ids[bit];
      const auto moved = std::min(bytes, segment->sizes[bit]);
      if (moved == 0 || Named(id)) {
        return;
      }
      auto& [files, written] = _pending[id];
      const auto kind = static_cast<uint8_t>(1U << bit);
      if ((files.kinds & kind) != 0) {
        return;
      }
      files.kinds |= kind;
      files.sizes[bit] = moved;
      written = commit;
      bytes -= moved;
    });
  }
  _pending_bytes.fetch_sub(bytes, std::memory_order_relaxed);
}

bool Pins::ParkedForUnstored() const {
  absl::ReaderMutexLock lock{&_mutex};
  return _unstored && !_parked.empty();
}

uint8_t Pins::ParkHeld(std::string_view root, uint64_t id, uint8_t kinds) {
  absl::MutexLock lock{&_mutex};
  return Park(root, id, kinds);
}

bool Pins::ParkHeld(std::string_view root,
                    std::vector<irs::ReleasedSegment>& segments) {
  bool kept_more = false;
  {
    absl::MutexLock lock{&_mutex};
    const auto kept = KeptBytes();
    for (auto& [id, kinds] : segments) {
      kinds = static_cast<uint8_t>(kinds & ~Park(root, id, kinds));
    }
    kept_more = KeptBytes() != kept;
  }
  std::erase_if(segments, [](const irs::ReleasedSegment& segment) {
    return segment.kinds == 0;
  });
  return kept_more;
}

uint8_t Pins::Park(std::string_view root, uint64_t id, uint8_t kinds) {
  if (const auto it = _pending.find(id); it != _pending.end()) {
    auto& files = it->second.files;
    _pending_bytes.fetch_sub(files.Bytes(kinds), std::memory_order_relaxed);
    files.kinds &= static_cast<uint8_t>(~kinds);
    if (files.kinds == 0) {
      _pending.erase(it);
    }
  }
  const auto* named = Named(id);
  const auto held = static_cast<uint8_t>(kinds & HeldKinds(id, named));
  if (held != 0) {
    auto& parked = _parked[id];
    if (named) {
      _kept_bytes.store(
        KeptBytes() + named->Bytes(static_cast<uint8_t>(held & ~parked.kinds)),
        std::memory_order_relaxed);
    }
    parked.root = root;
    parked.id = id;
    parked.kinds |= held;
  }
  return held;
}

bool Pins::Holds(uint64_t segment) const {
  absl::ReaderMutexLock lock{&_mutex};
  return HeldKinds(segment, Named(segment)) != 0;
}

const irs::FileSizes* Pins::Named(uint64_t id) const {
  const auto it = _snapshot.find(id);
  return it == _snapshot.end() ? nullptr : &it->second;
}

uint8_t Pins::HeldKinds(uint64_t id, const irs::FileSizes* named) const {
  if (_held.contains(id)) {
    return kAllKinds;
  }
  return named ? named->kinds : uint8_t{0};
}

bool Pins::Free(ParkedFiles& parked, const irs::FileSizes* named,
                std::vector<ParkedFiles>& freed) const {
  const auto held =
    static_cast<uint8_t>(parked.kinds & HeldKinds(parked.id, named));
  if (held != parked.kinds) {
    freed.emplace_back(parked.root, parked.id,
                       static_cast<uint8_t>(parked.kinds & ~held));
    parked.kinds = held;
  }
  return held == 0;
}

bool Pins::Contains(std::string_view name) const {
  absl::ReaderMutexLock lock{&_mutex};
  return _pins.contains(name);
}

bool Pins::Empty() const {
  absl::ReaderMutexLock lock{&_mutex};
  return _pins.empty();
}

std::vector<std::string> Pins::Names() const {
  std::vector<std::string> names;
  {
    absl::ReaderMutexLock lock{&_mutex};
    names.reserve(_pins.size());
    for (const auto& [name, segments] : _pins) {
      names.push_back(name);
    }
  }
  absl::c_sort(names);
  return names;
}

void RemoveParked(std::span<const ParkedFiles> parked, Removals* later) {
  irs::containers::FlatHashMap<std::string, std::vector<irs::ReleasedSegment>>
    stores;
  for (const auto& [root, id, kinds] : parked) {
    stores[root].emplace_back(id, kinds);
  }
  for (auto& [root, segments] : stores) {
    RemoveFiles(root, std::move(segments), later);
  }
}

}  // namespace sdb::catalog
