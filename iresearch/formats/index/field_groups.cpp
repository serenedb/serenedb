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

#include "iresearch/formats/index/field_groups.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/string_util.hpp>
#include <limits>
#include <string>
#include <utility>

namespace irs {
namespace {

constexpr size_t kChecksumBytes = sizeof(uint32_t);

constexpr duckdb::field_id_t kRunFirst = 0;
constexpr duckdb::field_id_t kRunCount = 1;

constexpr duckdb::field_id_t kGroupsIds = 0;
constexpr duckdb::field_id_t kGroupsOffset = 1;
constexpr duckdb::field_id_t kGroupsSizes = 2;

[[noreturn]] void Corrupted(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG("segment fields: ", what));
}

}  // namespace

bool FieldIds::Add(field_id first, size_t count) {
  if (count == 0 || count - 1 > std::numeric_limits<field_id>::max() - first ||
      (!empty() && first <= back())) {
    return false;
  }
  if (empty() || first != back() + 1) {
    _runs.push_back({.first = first, .begin = _size});
  }
  _size += count;
  return true;
}

FieldIds::Iterator FieldIds::From(size_t at) const noexcept {
  SDB_ASSERT(at < _size);
  const auto run = absl::c_upper_bound(
    _runs, at, [](size_t at, const Run& run) { return at < run.begin; });
  return {_runs, static_cast<size_t>(run - _runs.begin()) - 1, at};
}

size_t FieldIds::Find(field_id id) const noexcept {
  const auto next = absl::c_upper_bound(
    _runs, id, [](field_id id, const Run& run) { return id < run.first; });
  if (next == _runs.begin()) {
    return _size;
  }
  const auto& run = *std::prev(next);
  const auto end = next == _runs.end() ? _size : next->begin;
  const auto at = id - run.first;
  return at < end - run.begin ? run.begin + at : _size;
}

void FieldIds::Write(duckdb::BinarySerializer& out) const {
  out.WriteList(
    kGroupsIds, "ids", _runs.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject([&](duckdb::BinarySerializer& run) {
        const auto end = i + 1 == _runs.size() ? _size : _runs[i + 1].begin;
        run.WriteProperty<uint64_t>(kRunFirst, "first", _runs[i].first);
        run.WritePropertyWithDefault<uint64_t>(kRunCount, "count",
                                               end - _runs[i].begin, 1);
      });
    });
}

FieldIds FieldIds::Read(duckdb::BinaryDeserializer& in) {
  FieldIds ids;
  in.ReadList(
    kGroupsIds, "ids",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& run) {
        const auto first = run.ReadProperty<uint64_t>(kRunFirst, "first");
        const auto count =
          run.ReadPropertyWithExplicitDefault<uint64_t>(kRunCount, "count", 1);
        if (!ids.Add(first, count)) {
          Corrupted("their ids are out of order");
        }
      });
    });
  return ids;
}

FieldGroupsMeta WriteFieldGroups(duckdb::MemoryStream& out, FieldIds&& ids,
                                 GroupWriter write) {
  FieldGroupsMeta meta{.ids = std::move(ids), .offset = out.GetPosition()};
  meta.ends.reserve(FieldGroupsOf(meta.ids.size()));
  for (size_t left = meta.ids.size(); left != 0;) {
    const auto fields = std::min(left, kFieldsPerGroup);
    const auto begin = out.GetPosition();
    format_utils::PackMeta(
      out, format_utils::Serialized(
             [&](duckdb::BinarySerializer& group) { write(group, fields); }));
    out.Write(absl::little_endian::FromHost32(static_cast<uint32_t>(
      absl::ComputeCrc32c(format_utils::View(out).substr(begin)))));
    meta.ends.push_back(out.GetPosition() - meta.offset);
    left -= fields;
  }
  return meta;
}

void WriteFieldGroupsMeta(duckdb::BinarySerializer& out,
                          const FieldGroupsMeta& meta) {
  meta.ids.Write(out);
  out.WritePropertyWithDefault<uint64_t>(kGroupsOffset, "offset", meta.offset,
                                         0);
  out.WriteList(kGroupsSizes, "sizes", meta.ends.size(),
                [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
                  list.WriteElement<uint64_t>(meta.ends[i] -
                                              (i == 0 ? 0 : meta.ends[i - 1]));
                });
}

FieldGroupsMeta ReadFieldGroupsMeta(duckdb::BinaryDeserializer& in) {
  FieldGroupsMeta meta{.ids = FieldIds::Read(in)};
  meta.offset =
    in.ReadPropertyWithExplicitDefault<uint64_t>(kGroupsOffset, "offset", 0);
  auto end = meta.offset;
  in.ReadList(kGroupsSizes, "sizes",
              [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
                const auto size = list.ReadElement<uint64_t>();
                if (size <= kChecksumBytes ||
                    size > std::numeric_limits<uint64_t>::max() - end) {
                  Corrupted("a group of the wrong size");
                }
                end += size;
                meta.ends.push_back(end - meta.offset);
              });
  if (meta.ends.size() != FieldGroupsOf(meta.ids.size())) {
    Corrupted("their number does not match their groups");
  }
  return meta;
}

duckdb::FileRange StoredGroups::RangeOf(size_t group) const noexcept {
  SDB_ASSERT(group < _ends.size());
  const auto begin = group == 0 ? 0 : _ends[group - 1];
  return {.offset = _offset + begin, .size = _ends[group] - begin};
}

bool StoredGroups::Prefetch(size_t group) const noexcept {
  const auto [offset, size] = RangeOf(group);
  return _file->Hint(offset, size);
}

void StoredGroups::Read(size_t group, format_utils::MetaReader read) const {
  const auto [offset, size] = RangeOf(group);
  _file->Hint(offset, size);
  const auto pin = _file->Pin(offset, size);
  const std::string_view bytes{reinterpret_cast<const char*>(pin.Ptr()), size};
  const auto body = bytes.substr(0, size - kChecksumBytes);
  const auto name = [&] {
    return absl::StrCat("segment file '",
                        duckdb::StringUtil::GetFileName(_file->GetPath()), "'");
  };
  if (static_cast<uint32_t>(absl::ComputeCrc32c(body)) !=
      absl::little_endian::Load32(bytes.data() + body.size())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                    ERR_MSG(name(), " does not match its checksum"));
  }
  format_utils::UnpackMeta(name, body, read);
}

}  // namespace irs
