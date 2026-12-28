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

#include <algorithm>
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
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/osm/block.hpp"
#include "server/formats/osm/file.hpp"
#include "server/formats/pushed_filters.hpp"
#include "server/formats/rows/input.hpp"

namespace duckdb {
namespace {

using irs::osm::Blob;
using irs::osm::Blobs;
using irs::osm::Block;
using irs::osm::DenseNodes;
using irs::osm::Element;
using irs::osm::File;
using irs::osm::Group;
using irs::osm::Info;
using irs::osm::Kind;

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
  RowNumber,
};

LogicalType EnumOf(std::span<const std::string_view> names) {
  Vector values{LogicalType::VARCHAR, names.size()};
  auto* texts = FlatVector::GetDataMutable<string_t>(values);
  for (idx_t at = 0; at != names.size(); ++at) {
    texts[at] = StringVector::AddString(values, names[at]);
  }
  return LogicalType::ENUM(values, names.size());
}

struct OsmData final : TableFunctionData {
  std::shared_ptr<const File> file;
};

std::unique_ptr<FunctionData> BindOsm(ClientContext& context,
                                      TableFunctionBindInput& input,
                                      std::vector<LogicalType>& types,
                                      std::vector<Identifier>& names) {
  constexpr std::string_view kKinds[] = {"node", "way", "relation",
                                         "changeset"};
  const std::pair<const char*, LogicalType> columns[] = {
    {"kind", EnumOf(kKinds)},
    {"id", LogicalType::BIGINT},
    {"tags", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
    {"refs", LogicalType::LIST(LogicalType::BIGINT)},
    {"lat", LogicalType::DOUBLE},
    {"lon", LogicalType::DOUBLE},
    {"ref_roles", LogicalType::LIST(LogicalType::VARCHAR)},
    {"ref_types", LogicalType::LIST(EnumOf(std::span{kKinds}.first(3)))},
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

struct OsmScan final : GlobalTableFunctionState {
  OsmScan(std::shared_ptr<const File> file, idx_t threads)
    : blobs{std::move(file)}, threads{threads} {}

  idx_t MaxThreads() const final { return threads; }

  Blobs blobs;
  idx_t threads;
  std::vector<Column> columns;
  optional_ptr<const TableFilterSet> filters;
};

class OsmReader final : public LocalTableFunctionState {
 public:
  OsmReader(ClientContext& context, OsmScan& scan) : _scan{scan} {
    _filters.Initialize(context, scan.filters);
  }

  bool Claim() {
    const auto blob = _scan.blobs.Claim();
    if (!blob) {
      return false;
    }
    Load(*blob);
    return true;
  }

  idx_t Scan(TableFunctionInput& input, DataChunk& output) {
    _filters.UseOrder(input.filter_order);
    for (; _open != _groups.size(); ++_open) {
      auto& group = _groups[_open];
      while (_next != group.count) {
        output.Reset();
        _first = _next;
        _count = std::min<uint32_t>(group.count - _next, STANDARD_VECTOR_SIZE);
        _next += _count;
        _parsed.assign(group.dense ? 0 : _count, std::nullopt);
        if (const auto kept = Write(output)) {
          output.SetChildCardinality(kept);
          return kept;
        }
      }
      _next = 0;
    }
    output.SetChildCardinality(0);
    return 0;
  }

  idx_t Lookup(TableFunctionInput& input, DataChunk& output) {
    _filters.UseOrder(input.filter_order);
    idx_t found = 0;
    for (idx_t at = 0; at != input.pk_lookups.size(); ++at) {
      const auto row = input.pk_lookups[at];
      if (row < 0 || !Find(static_cast<uint64_t>(row))) {
        continue;
      }
      for (idx_t column = 0; column != output.ColumnCount(); ++column) {
        Decode(output.data[column], column, nullptr, found, 1);
      }
      input.pk_survivors[found++] = at;
    }
    output.SetChildCardinality(found);
    if (_filters.Empty() || found == 0) {
      return found;
    }
    const auto kept = _filters.Scan(output, found);
    if (kept != found) {
      _filters.SliceRest(output, kept);
      _filters.Remap(input.pk_survivors, kept);
      output.SetChildCardinality(kept);
    }
    return kept;
  }

 private:
  struct OpenGroup {
    Kind kind;
    uint32_t first_row;
    uint32_t count;
    std::optional<DenseNodes> dense;
    std::span<const std::string_view> elements;
  };

  void Load(const Blob& blob) {
    const auto& file = _scan.blobs.Source();
    _groups.clear();
    _block.emplace(file.Read(blob, _decompressor), file.Path());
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

  bool Find(uint64_t row) {
    const auto offset = row >> kRowBits;
    if (!_block || offset != _offset) {
      const auto blob = _scan.blobs.Source().At(offset);
      if (!blob || !blob->is_data) {
        return false;
      }
      Load(*blob);
    }
    const auto index = static_cast<uint32_t>(row & (kMostRows - 1));
    for (_open = 0; _open != _groups.size(); ++_open) {
      const auto& group = _groups[_open];
      if (index < group.first_row + group.count) {
        _first = index - group.first_row;
        _count = 1;
        _parsed.assign(1, std::nullopt);
        return true;
      }
    }
    return false;
  }

  idx_t Write(DataChunk& output) {
    const auto columns = output.ColumnCount();
    if (_filters.Empty()) {
      for (idx_t column = 0; column != columns; ++column) {
        Decode(output.data[column], column, nullptr, 0, _count);
      }
      return _count;
    }
    const auto kept = _filters.Scan(
      output, _count,
      [&](idx_t column, const SelectionVector* rows, idx_t count) {
        Decode(output.data[column], column, rows, 0, count);
      });
    const auto* rows = kept == _count ? nullptr : &_filters.Rows();
    for (idx_t column = 0; kept != 0 && column != columns; ++column) {
      if (!_filters.Filters(column)) {
        Decode(output.data[column], column, rows, 0, kept);
      }
    }
    return kept;
  }

  const Element& Parsed(uint32_t row) {
    auto& element = _parsed[row];
    if (!element) {
      const auto& group = _groups[_open];
      element = _block->Parse(group.kind, group.elements[_first + row]);
    }
    return *element;
  }

  const Info& InfoOf(uint32_t row) {
    auto& dense = _groups[_open].dense;
    return dense ? dense->Infos()[_first + row] : Parsed(row).info;
  }

  void Decode(Vector& out, idx_t column, const SelectionVector* selected,
              idx_t offset, idx_t count) {
    auto& group = _groups[_open];
    const auto fill = [&]<typename T>(auto&& value_of) {
      auto* values = FlatVector::GetDataMutable<T>(out);
      for (idx_t at = 0; at != count; ++at) {
        const auto row =
          static_cast<uint32_t>(selected ? selected->get_index(at) : at);
        if (const std::optional<T> value = value_of(row)) {
          values[offset + at] = *value;
        } else {
          FlatVector::SetNull(out, offset + at, true);
        }
      }
    };
    switch (_scan.columns[column]) {
      case Column::Kind:
        fill.template operator()<uint8_t>(
          [&](uint32_t) { return std::to_underlying(group.kind); });
        break;
      case Column::Id:
        fill.template operator()<int64_t>([&](uint32_t row) {
          return group.dense ? group.dense->Ids()[_first + row]
                             : Parsed(row).id;
        });
        break;
      case Column::Latitude:
        fill.template operator()<double>(
          [&](uint32_t row) -> std::optional<double> {
            if (group.kind != Kind::Node) {
              return std::nullopt;
            }
            return _block->Latitude(group.dense
                                      ? group.dense->Latitudes()[_first + row]
                                      : *Parsed(row).latitude);
          });
        break;
      case Column::Longitude:
        fill.template operator()<double>(
          [&](uint32_t row) -> std::optional<double> {
            if (group.kind != Kind::Node) {
              return std::nullopt;
            }
            return _block->Longitude(group.dense
                                       ? group.dense->Longitudes()[_first + row]
                                       : *Parsed(row).longitude);
          });
        break;
      case Column::Tags:
        for (idx_t at = 0; at != count; ++at) {
          WriteTags(
            out, offset + at,
            static_cast<uint32_t>(selected ? selected->get_index(at) : at));
        }
        HoldBlock(MapVector::GetKeys(out));
        HoldBlock(MapVector::GetValues(out));
        break;
      case Column::Refs:
        for (idx_t at = 0; at != count; ++at) {
          WriteRefs(
            out, offset + at,
            static_cast<uint32_t>(selected ? selected->get_index(at) : at));
        }
        break;
      case Column::Roles:
        for (idx_t at = 0; at != count; ++at) {
          WriteRoles(
            out, offset + at,
            static_cast<uint32_t>(selected ? selected->get_index(at) : at));
        }
        HoldBlock(ListVector::GetChildMutable(out));
        break;
      case Column::Types:
        for (idx_t at = 0; at != count; ++at) {
          WriteTypes(
            out, offset + at,
            static_cast<uint32_t>(selected ? selected->get_index(at) : at));
        }
        break;
      case Column::Version:
        fill.template operator()<int32_t>(
          [&](uint32_t row) { return InfoOf(row).version; });
        break;
      case Column::Changeset:
        fill.template operator()<int64_t>(
          [&](uint32_t row) { return InfoOf(row).changeset; });
        break;
      case Column::Timestamp:
        fill.template operator()<timestamp_tz_t>(
          [&](uint32_t row) -> std::optional<timestamp_tz_t> {
            const auto timestamp = InfoOf(row).timestamp;
            if (!timestamp) {
              return std::nullopt;
            }
            return timestamp_tz_t{_block->Microseconds(*timestamp)};
          });
        break;
      case Column::Uid:
        fill.template operator()<int32_t>(
          [&](uint32_t row) { return InfoOf(row).uid; });
        break;
      case Column::User:
        fill.template operator()<string_t>(
          [&](uint32_t row) -> std::optional<string_t> {
            const auto user = InfoOf(row).user;
            const auto name = user ? _block->Text(*user) : std::string_view{};
            return name.empty() ? std::nullopt : std::optional{string_t{name}};
          });
        HoldBlock(out);
        break;
      case Column::RowNumber:
        fill.template operator()<int64_t>([&](uint32_t row) {
          return static_cast<int64_t>(_offset << kRowBits |
                                      (group.first_row + _first + row));
        });
        break;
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
  PushedFilters _filters;
  BlockDecompressor _decompressor;
  std::optional<Block> _block;
  uint64_t _offset = 0;
  std::vector<OpenGroup> _groups;
  size_t _open = 0;
  uint32_t _next = 0;
  uint32_t _first = 0;
  uint32_t _count = 0;
  std::vector<std::optional<Element>> _parsed;
};

std::unique_ptr<GlobalTableFunctionState> StartOsm(
  ClientContext& context, TableFunctionInitInput& input) {
  constexpr uint64_t kBlobBytes = 32 << 10;
  const auto& data = downCast<OsmData>(*input.bind_data);
  const auto& file_input = TableFunctionFileInitInput::Get(input);
  const auto threads = std::min<idx_t>(TaskScheduler::QueryThreads(context),
                                       data.file->Size() / kBlobBytes + 1);
  auto scan = std::make_unique<OsmScan>(data.file, threads);
  scan->filters = input.filters.get();
  for (const auto id : input.column_ids) {
    const bool is_number = file_input.VirtualColumn(id) ==
                           MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER;
    scan->columns.push_back(is_number ? Column::RowNumber
                                      : static_cast<Column>(id));
  }
  return scan;
}

std::unique_ptr<LocalTableFunctionState> StartReader(
  ExecutionContext& context, TableFunctionInitInput&,
  GlobalTableFunctionState* global) {
  return std::make_unique<OsmReader>(context.client,
                                     downCast<OsmScan>(*global));
}

bool ClaimBlob(ClientContext&, TableFunctionInput& input) {
  return downCast<OsmReader>(*input.local_state).Claim();
}

void ScanOsm(ClientContext&, TableFunctionInput& input, DataChunk& output) {
  downCast<OsmReader>(*input.local_state).Scan(input, output);
}

void LookUpElements(ClientContext&, TableFunctionInput& input,
                    DataChunk& output) {
  downCast<OsmReader>(*input.local_state).Lookup(input, output);
}

bool TakesFilter(ClientContext&, const LogicalGet&, Expression&) {
  return true;
}

double ProgressOf(ClientContext&, const FunctionData*,
                  const GlobalTableFunctionState* state) {
  return state ? 100 * downCast<OsmScan>(*state).blobs.Progress() : 0;
}

std::unique_ptr<NodeStatistics> EstimateElements(ClientContext&,
                                                 const FunctionData* data) {
  constexpr idx_t kBytesPerElement = 9;
  return EstimateRows(downCast<OsmData>(*data).file->Size(), kBytesPerElement);
}

}  // namespace

TableFunction ReadOsm::GetSingleFileFunction() {
  TableFunction function{
    "read_single_osm_file",
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    ScanOsm,
    BindOsm,
    StartOsm,
    StartReader};
  function.table_scan_progress = ProgressOf;
  function.cardinality = EstimateElements;
  function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
  function.projection_pushdown = true;
  function.filter_pushdown = true;
  function.filter_prune = true;
  function.pushdown_expression = TakesFilter;
  return function;
}

TableFunctionMultiFileSettings ReadOsm::GetMultiFileSettings() {
  TableFunctionMultiFileSettings settings;
  settings.reader_type = "OSM";
  settings.claim_batch = ClaimBlob;
  settings.lookup = LookUpElements;
  settings.row_storage = true;
  settings.row_id_names = {"file_index", "file_row_number"};
  return settings;
}

TableFunctionSet ReadOsm::GetFunctionSet() {
  return TableFunctionMultiFileWrapper::CreateFunctionSet(
    GetSingleFileFunction(), Identifier{"read_osm"}, GetMultiFileSettings());
}

}  // namespace duckdb
