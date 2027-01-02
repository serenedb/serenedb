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

#include "server/formats/osm/read_osm.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/string.hpp"
#include "server/formats/osm/block.hpp"
#include "server/formats/osm/file.hpp"
#include "server/formats/row_reader.hpp"
#include "server/formats/rows/input.hpp"

namespace duckdb {
namespace {

using irs::osm::Blobs;
using irs::osm::Block;
using irs::osm::DenseNodes;
using irs::osm::Element;
using irs::osm::File;
using irs::osm::InfoField;
using irs::osm::Kind;
using irs::osm::PackedBlob;

constexpr int kRowBits = 24;
constexpr uint32_t kMostRows = 1U << kRowBits;

enum class Column : uint8_t {
  Kind,
  Id,
  Tags,
  Refs,
  Latitude,
  Longitude,
  Roles,
  Types,
  Version,
  Changeset,
  Timestamp,
  Uid,
  User,
};

struct OsmData final : TableFunctionData {
  std::shared_ptr<const File> file;
};

std::unique_ptr<FunctionData> BindOsm(ClientContext& context,
                                      TableFunctionBindInput& input,
                                      std::vector<LogicalType>& types,
                                      std::vector<Identifier>& names) {
  constexpr std::string_view kKinds[] = {"node", "way", "relation"};
  const auto kind = LogicalType::ENUM(kKinds);
  const std::pair<const char*, LogicalType> columns[] = {
    {"kind", kind},
    {"id", LogicalType::BIGINT},
    {"tags", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
    {"refs", LogicalType::LIST(LogicalType::BIGINT)},
    {"lat", LogicalType::DOUBLE},
    {"lon", LogicalType::DOUBLE},
    {"ref_roles", LogicalType::LIST(LogicalType::VARCHAR)},
    {"ref_types", LogicalType::LIST(kind)},
    {"version", LogicalType::INTEGER},
    {"changeset", LogicalType::BIGINT},
    {"timestamp", LogicalType::TIMESTAMP_TZ},
    {"uid", LogicalType::INTEGER},
    {"user", LogicalType::VARCHAR},
  };
  for (const auto& [name, type] : columns) {
    names.emplace_back(name);
    types.push_back(type);
  }
  auto data = std::make_unique<OsmData>();
  data->file = std::make_shared<File>(
    context, TableFunctionFileBindInput::GetFile(context, input));
  return data;
}

struct OsmScan final : RowScan {
  OsmScan(std::shared_ptr<const File> file, const TableFunctionInitInput& input,
          idx_t threads)
    : RowScan{file->Path(), input}, blobs{std::move(file)}, threads{threads} {}

  idx_t MaxThreads() const final { return threads; }
  double Progress() const final { return blobs.Progress(); }
  std::unique_ptr<LocalTableFunctionState> NewReader(
    ClientContext& context) final;

  Blobs blobs;
  idx_t threads;
};

class OsmReader final : public RowReader {
 public:
  OsmReader(ClientContext& context, OsmScan& scan)
    : RowReader{context, scan}, _scan{scan} {}

  bool Claim() final {
    const auto blob = _scan.blobs.Claim();
    if (!blob) {
      return false;
    }
    Load(*blob);
    return true;
  }

 private:
  struct OpenGroup {
    Kind kind;
    uint32_t first_row;
    uint32_t count;
    std::optional<DenseNodes> dense;
    std::span<const std::string_view> elements;
  };

  void Load(const PackedBlob& blob) {
    const auto& file = _scan.blobs.Source();
    _groups.clear();
    _block.emplace(file.Unpack(blob, _decompressor), file.Path());
    _offset = blob.offset;
    uint32_t rows = 0;
    for (const auto& group : _block->Groups()) {
      const auto elements = _block->ElementsOf(group);
      OpenGroup open{.kind = group.kind,
                     .first_row = rows,
                     .count = group.count,
                     .dense = std::nullopt,
                     .elements = elements};
      if (group.is_dense) {
        open.dense.emplace(elements.front(), file.Path());
        open.count = open.dense->Count();
      }
      rows += open.count;
      if (rows > kMostRows) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
          ERR_MSG("OSM file \"", file.Path(), "\" has a block of more than ",
                  kMostRows, " elements"));
      }
      _groups.push_back(std::move(open));
    }
    _open = 0;
    _next = 0;
  }

  idx_t LoadNext() final {
    while (_open != _groups.size() && _next == _groups[_open].count) {
      ++_open;
      _next = 0;
    }
    if (_open == _groups.size()) {
      return 0;
    }
    const auto count =
      std::min<uint32_t>(_groups[_open].count - _next, STANDARD_VECTOR_SIZE);
    Take(_next, count);
    _next += count;
    return count;
  }

  size_t LoadRows(std::span<const int64_t> ascending,
                  std::vector<uint32_t>& existing) final {
    const auto row = static_cast<uint64_t>(ascending[0]);
    const auto offset = row >> kRowBits;
    if (!_block || offset != _offset) {
      const auto blob = _scan.blobs.Source().ReadAt(offset);
      if (!blob) {
        return 1;
      }
      Load(*blob);
    }
    const auto start = row - (row & (kMostRows - 1));
    const auto index_of = [&](size_t at) {
      return static_cast<uint64_t>(ascending[at]) - start;
    };
    const auto found = absl::c_find_if(_groups, [&](const OpenGroup& group) {
      return index_of(0) < group.first_row + group.count;
    });
    if (found == _groups.end()) {
      return 1;
    }
    _open = static_cast<size_t>(found - _groups.begin());
    const auto first = index_of(0);
    const auto end = std::min<uint64_t>(found->first_row + found->count,
                                        first + STANDARD_VECTOR_SIZE);
    size_t size = 1;
    while (size != ascending.size() && index_of(size) < end &&
           index_of(size) == first + size) {
      ++size;
    }
    Take(static_cast<uint32_t>(first - found->first_row),
         static_cast<uint32_t>(size));
    for (uint32_t at = 0; at != size; ++at) {
      existing.push_back(at);
    }
    return size;
  }

  void Take(uint32_t first, uint32_t count) {
    _first = first;
    _parsed.assign(_groups[_open].dense ? 0 : count, std::nullopt);
  }

  const Element& Parsed(uint32_t row) {
    auto& element = _parsed[row];
    if (!element) {
      const auto& group = _groups[_open];
      element = _block->Parse(group.kind, group.elements[_first + row]);
    }
    return *element;
  }

  void Decode(Vector& out, column_t column, std::span<const uint32_t> rows,
              idx_t offset) final {
    auto& group = _groups[_open];
    const auto fill = [&]<typename T>(auto&& value_of) {
      auto* values = FlatVector::GetDataMutable<T>(out);
      for (size_t at = 0; at != rows.size(); ++at) {
        if (const std::optional<T> value = value_of(rows[at])) {
          values[offset + at] = *value;
        } else {
          FlatVector::SetNull(out, offset + at, true);
        }
      }
    };
    const auto numbers = [&]<typename T>(std::span<const int64_t> dense,
                                         auto&& of_parsed, auto&& convert) {
      fill.template operator()<T>([&](uint32_t row) -> std::optional<T> {
        const auto number = [&]() -> std::optional<int64_t> {
          if (!group.dense) {
            return of_parsed(Parsed(row));
          }
          return _first + row < dense.size()
                   ? std::optional{dense[_first + row]}
                   : std::nullopt;
        }();
        return number ? std::optional<T>{convert(*number)} : std::nullopt;
      });
    };
    const auto info = [&]<typename T>(InfoField field, auto&& convert) {
      numbers.template operator()<T>(
        group.dense ? group.dense->Infos(field) : std::span<const int64_t>{},
        [&](const Element& element) {
          return element.info[std::to_underlying(field)];
        },
        convert);
    };
    const auto each = [&](auto&& write) {
      for (size_t at = 0; at != rows.size(); ++at) {
        write(offset + at, rows[at]);
      }
    };
    if (column == RowScan::kRowNumber) {
      fill.template operator()<int64_t>([&](uint32_t row) {
        return static_cast<int64_t>(_offset << kRowBits |
                                    (group.first_row + _first + row));
      });
      return;
    }
    switch (static_cast<Column>(column)) {
      case Column::Kind:
        fill.template operator()<uint8_t>(
          [&](uint32_t) { return std::to_underlying(group.kind); });
        break;
      case Column::Id:
        numbers.template operator()<int64_t>(
          group.dense ? group.dense->Ids() : std::span<const int64_t>{},
          [](const Element& element) { return std::optional{element.id}; },
          std::identity{});
        break;
      case Column::Latitude:
        numbers.template operator()<double>(
          group.dense ? group.dense->Latitudes() : std::span<const int64_t>{},
          [](const Element& element) { return element.latitude; },
          [&](int64_t value) { return _block->Latitude(value); });
        break;
      case Column::Longitude:
        numbers.template operator()<double>(
          group.dense ? group.dense->Longitudes() : std::span<const int64_t>{},
          [](const Element& element) { return element.longitude; },
          [&](int64_t value) { return _block->Longitude(value); });
        break;
      case Column::Tags:
        each([&](idx_t at, uint32_t row) { WriteTags(out, at, row); });
        HoldBlock(MapVector::GetKeys(out));
        HoldBlock(MapVector::GetValues(out));
        break;
      case Column::Refs:
        each([&](idx_t at, uint32_t row) { WriteRefs(out, at, row); });
        break;
      case Column::Roles:
        each([&](idx_t at, uint32_t row) { WriteRoles(out, at, row); });
        HoldBlock(ListVector::GetChildMutable(out));
        break;
      case Column::Types:
        each([&](idx_t at, uint32_t row) { WriteTypes(out, at, row); });
        break;
      case Column::Version:
        info.template operator()<int32_t>(
          InfoField::Version,
          [](int64_t value) { return static_cast<int32_t>(value); });
        break;
      case Column::Changeset:
        info.template operator()<int64_t>(InfoField::Changeset,
                                          std::identity{});
        break;
      case Column::Timestamp:
        info.template operator()<timestamp_tz_t>(
          InfoField::Timestamp, [&](int64_t value) {
            return timestamp_tz_t{_block->Microseconds(value)};
          });
        break;
      case Column::Uid:
        info.template operator()<int32_t>(InfoField::Uid, [](int64_t value) {
          return static_cast<int32_t>(value);
        });
        break;
      case Column::User:
        info.template operator()<string_t>(InfoField::User, [&](int64_t value) {
          return string_t{_block->Text(static_cast<uint32_t>(value))};
        });
        NullEmpty(out, offset, rows.size());
        HoldBlock(out);
        break;
    }
  }

  static void NullEmpty(Vector& texts, idx_t offset, idx_t count) {
    const auto* values = FlatVector::GetData<string_t>(texts);
    for (auto at = offset; at != offset + count; ++at) {
      if (FlatVector::Validity(texts).RowIsValid(at) && values[at].Empty()) {
        FlatVector::SetNull(texts, at, true);
      }
    }
  }

  void HoldBlock(Vector& strings) const {
    StringVector::AddAuxiliaryData(
      strings,
      std::make_unique<SharedDataHolder<AllocatedData>>(_block->Bytes()));
  }

  static idx_t AppendList(Vector& list, idx_t row, idx_t count) {
    const auto first = ListVector::GetListSize(list);
    ListVector::Reserve(list, first + count);
    ListVector::SetListSize(list, first + count);
    FlatVector::GetDataMutable<list_entry_t>(list)[row] = {first, count};
    return first;
  }

  void WriteTags(Vector& out, idx_t at, uint32_t row) {
    auto& group = _groups[_open];
    std::span<const uint32_t> dense;
    idx_t count = 0;
    if (group.dense) {
      const auto ranges = group.dense->TagRanges();
      if (!ranges.empty()) {
        const auto [first, tags] = ranges[_first + row];
        dense = group.dense->Tags().subspan(first, 2 * tags);
        count = tags;
      }
    } else {
      count = Parsed(row).keys.size();
    }
    if (count == 0) {
      FlatVector::SetNull(out, at, true);
      return;
    }
    auto place = AppendList(out, at, count);
    auto* keys = FlatVector::GetDataMutable<string_t>(MapVector::GetKeys(out));
    auto* values =
      FlatVector::GetDataMutable<string_t>(MapVector::GetValues(out));
    if (group.dense) {
      for (size_t tag = 0; tag != dense.size(); tag += 2, ++place) {
        keys[place] = string_t{_block->Text(dense[tag])};
        values[place] = string_t{_block->Text(dense[tag + 1])};
      }
      return;
    }
    const auto& element = Parsed(row);
    auto value = element.values.begin();
    for (const auto key : element.keys) {
      keys[place] = string_t{_block->Text(key)};
      values[place++] = string_t{_block->Text(*value)};
      ++value;
    }
  }

  void WriteRefs(Vector& out, idx_t at, uint32_t row) {
    const auto refs = _groups[_open].kind == Kind::Node
                        ? ProtobufReader::PackedSint64{}
                        : Parsed(row).refs;
    if (refs.empty()) {
      FlatVector::SetNull(out, at, true);
      return;
    }
    auto place = AppendList(out, at, refs.size());
    auto* ids =
      FlatVector::GetDataMutable<int64_t>(ListVector::GetChildMutable(out));
    uint64_t id = 0;
    for (const auto delta : refs) {
      id += static_cast<uint64_t>(delta);
      ids[place++] = static_cast<int64_t>(id);
    }
  }

  void WriteRoles(Vector& out, idx_t at, uint32_t row) {
    const auto roles = _groups[_open].kind == Kind::Relation
                         ? Parsed(row).roles
                         : ProtobufReader::PackedInt32{};
    if (roles.empty()) {
      FlatVector::SetNull(out, at, true);
      return;
    }
    auto place = AppendList(out, at, roles.size());
    auto& names = ListVector::GetChildMutable(out);
    for (const auto role : roles) {
      const auto name = _block->Text(static_cast<uint32_t>(role));
      if (name.empty()) {
        FlatVector::SetNull(names, place, true);
      } else {
        FlatVector::GetDataMutable<string_t>(names)[place] = string_t{name};
      }
      ++place;
    }
  }

  void WriteTypes(Vector& out, idx_t at, uint32_t row) {
    const auto types = _groups[_open].kind == Kind::Relation
                         ? Parsed(row).types
                         : ProtobufReader::PackedInt32{};
    if (types.empty()) {
      FlatVector::SetNull(out, at, true);
      return;
    }
    auto place = AppendList(out, at, types.size());
    auto* kinds =
      FlatVector::GetDataMutable<uint8_t>(ListVector::GetChildMutable(out));
    for (const auto type : types) {
      if (type < 0 || type > std::to_underlying(Kind::Relation)) {
        irs::osm::ThrowCorrupt(_scan.blobs.Source().Path(),
                               "a relation has a member of the unknown type ",
                               type);
      }
      kinds[place++] = static_cast<uint8_t>(type);
    }
  }

  OsmScan& _scan;
  BlockDecompressor _decompressor;
  std::optional<Block> _block;
  uint64_t _offset = 0;
  std::vector<OpenGroup> _groups;
  size_t _open = 0;
  uint32_t _next = 0;
  uint32_t _first = 0;
  std::vector<std::optional<Element>> _parsed;
};

std::unique_ptr<LocalTableFunctionState> OsmScan::NewReader(
  ClientContext& context) {
  return std::make_unique<OsmReader>(context, *this);
}

std::unique_ptr<GlobalTableFunctionState> StartOsm(
  ClientContext& context, TableFunctionInitInput& input) {
  constexpr uint64_t kBlobBytes = 32 << 10;
  const auto& file = downCast<OsmData>(*input.bind_data).file;
  const auto threads = std::min<idx_t>(TaskScheduler::QueryThreads(context),
                                       file->Size() / kBlobBytes + 1);
  return std::make_unique<OsmScan>(file, input, threads);
}

std::unique_ptr<NodeStatistics> EstimateElements(ClientContext&,
                                                 const FunctionData* data) {
  constexpr idx_t kBytesPerElement = 9;
  return EstimateRows(downCast<OsmData>(*data).file->Size(), kBytesPerElement);
}

}  // namespace

TableFunction ReadOsm::GetSingleFileFunction() {
  auto function = RowReaderFunction("read_single_osm_file", BindOsm, StartOsm);
  function.cardinality = EstimateElements;
  return function;
}

TableFunctionMultiFileSettings ReadOsm::GetMultiFileSettings() {
  return RowReaderSettings("OSM");
}

TableFunctionSet ReadOsm::GetFunctionSet() {
  return TableFunctionMultiFileWrapper::CreateFunctionSet(
    GetSingleFileFunction(), Identifier{"read_osm"}, GetMultiFileSettings());
}

}  // namespace duckdb
