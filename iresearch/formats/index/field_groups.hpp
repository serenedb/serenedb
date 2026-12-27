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

#include <absl/functional/function_ref.h>

#include <cstddef>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/serializer/serialization_traits.hpp>
#include <iresearch/storage/buffer/buffer_pool_reservation.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <iterator>
#include <memory>
#include <vector>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/lazy.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {

inline constexpr uint32_t kFieldsPerGroupShift = 4;
inline constexpr size_t kFieldsPerGroup = size_t{1} << kFieldsPerGroupShift;

constexpr size_t FieldGroupsOf(size_t fields) noexcept {
  return (fields >> kFieldsPerGroupShift) + (fields % kFieldsPerGroup != 0);
}

class FieldIds final {
 public:
  struct Run {
    field_id first;
    size_t begin;
  };

  class Iterator {
   public:
    using iterator_category = std::forward_iterator_tag;
    using value_type = field_id;
    using difference_type = std::ptrdiff_t;
    using pointer = const field_id*;
    using reference = field_id;

    Iterator() = default;
    Iterator(const std::vector<Run>& runs, size_t run, size_t at) noexcept
      : _runs{&runs}, _run{run}, _at{at} {}

    field_id operator*() const noexcept {
      const auto& run = (*_runs)[_run];
      return run.first + (_at - run.begin);
    }
    Iterator& operator++() noexcept {
      ++_at;
      _run += _run + 1 != _runs->size() && (*_runs)[_run + 1].begin == _at;
      return *this;
    }
    Iterator operator++(int) noexcept {
      auto before = *this;
      ++*this;
      return before;
    }
    bool operator==(const Iterator& other) const noexcept {
      return _at == other._at;
    }

   private:
    const std::vector<Run>* _runs = nullptr;
    size_t _run = 0;
    size_t _at = 0;
  };

  using value_type = field_id;
  using const_iterator = Iterator;

  bool Add(field_id first, size_t count = 1);

  size_t size() const noexcept { return _size; }
  bool empty() const noexcept { return _size == 0; }
  field_id back() const noexcept {
    SDB_ASSERT(!empty());
    return _runs.back().first + (_size - 1 - _runs.back().begin);
  }
  Iterator begin() const noexcept { return {_runs, 0, 0}; }
  Iterator end() const noexcept { return {_runs, 0, _size}; }
  Iterator From(size_t at) const noexcept;
  size_t Find(field_id id) const noexcept;

  void Write(duckdb::BinarySerializer& out) const;
  static FieldIds Read(duckdb::BinaryDeserializer& in);

 private:
  std::vector<Run> _runs;
  size_t _size = 0;
};

struct FieldGroupsMeta {
  uint64_t End() const noexcept {
    return offset + (ends.empty() ? 0 : ends.back());
  }

  FieldIds ids;
  uint64_t offset = 0;
  std::vector<uint64_t> ends;
};

using GroupWriter =
  absl::FunctionRef<void(duckdb::BinarySerializer& group, size_t fields)>;

FieldGroupsMeta WriteFieldGroups(duckdb::MemoryStream& out, FieldIds&& ids,
                                 GroupWriter write);

void WriteFieldGroupsMeta(duckdb::BinarySerializer& out,
                          const FieldGroupsMeta& meta);

FieldGroupsMeta ReadFieldGroupsMeta(duckdb::BinaryDeserializer& in);

class StoredGroups final {
 public:
  StoredGroups() = default;
  StoredGroups(std::shared_ptr<const duckdb::InputFile> file, uint64_t offset,
               std::vector<uint64_t>&& ends) noexcept
    : _file{std::move(file)}, _ends{std::move(ends)}, _offset{offset} {}

  size_t Size() const noexcept { return _ends.size(); }
  bool Prefetch(size_t group) const noexcept;
  void Read(size_t group, format_utils::MetaReader read) const;

 private:
  duckdb::FileRange RangeOf(size_t group) const noexcept;

  std::shared_ptr<const duckdb::InputFile> _file;
  std::vector<uint64_t> _ends;
  uint64_t _offset = 0;
};

template<typename Group>
class FieldGroups final {
 public:
  struct Place {
    const Group* group = nullptr;
    size_t at = 0;
  };

  FieldGroups() = default;
  FieldGroups(FieldIds&& ids, StoredGroups&& stored)
    : _ids{std::move(ids)},
      _stored{std::move(stored)},
      _groups{std::make_unique<Loaded[]>(_stored.Size())} {
    SDB_ASSERT(_stored.Size() == FieldGroupsOf(_ids.size()));
  }

  const FieldIds& Ids() const noexcept { return _ids; }

  Group& Append(field_id id) {
    if (!_groups) {
      _groups = std::make_unique<Loaded[]>(1);
      _groups[0].Get([] { return std::make_unique<Held>(); });
      _shift = kOneGroup;
    }
    SDB_ASSERT(_shift == kOneGroup);
    if (_ids.empty() || _ids.back() != id) {
      const bool added = _ids.Add(id);
      SDB_ENSURE(added, "field ", id, " comes after field ", _ids.back());
    }
    return _groups[0].TryGet()->group;
  }

  bool Prefetch(field_id id) const noexcept {
    const auto at = _ids.Find(id);
    if (at == _ids.size()) {
      return false;
    }
    const auto group = at >> _shift;
    return !_groups[group].Done() && _stored.Prefetch(group);
  }

  template<typename Load>
  Place Find(field_id id, Load&& load) const {
    const auto at = _ids.Find(id);
    if (at == _ids.size()) {
      return {};
    }
    const auto index = at >> _shift;
    const auto first = index << _shift;
    const auto& held = _groups[index].Get([&] {
      std::unique_ptr<Held> loaded;
      _stored.Read(index, [&](duckdb::BinaryDeserializer& in,
                              duckdb::InputFileReader& stream) {
        loaded = std::make_unique<Held>(load(in, stream, first));
      });
      loaded->reservation = {duckdb::BufferAllocator::Get().Budget(),
                             duckdb::MemoryTag::EXTENSION};
      loaded->reservation.Resize(loaded->group.MemoryBytes());
      return loaded;
    });
    return {.group = &held->group, .at = at - first};
  }

 private:
  struct Held {
    Group group;
    duckdb::BufferPoolReservation reservation;
  };
  using Loaded = Lazy<std::unique_ptr<Held>>;

  static constexpr uint32_t kOneGroup = 63;

  FieldIds _ids;
  StoredGroups _stored;
  std::unique_ptr<Loaded[]> _groups;
  uint32_t _shift = kFieldsPerGroupShift;
};

}  // namespace irs
