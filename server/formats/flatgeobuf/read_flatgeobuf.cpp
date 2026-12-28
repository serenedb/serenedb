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

#include "server/formats/flatgeobuf/read_flatgeobuf.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/geo/shape_text.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/formats/copy/option_mode.hpp"
#include "server/formats/flatgeobuf/feature.hpp"
#include "server/formats/flatgeobuf/file.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/pushed_filters.hpp"
#include "server/function/types/geometric.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {
namespace {

namespace fgb = irs::flatgeobuf;

struct FlatGeobufData final : TableFunctionData {
  std::shared_ptr<fgb::File> file;
};

std::unique_ptr<FunctionData> BindFlatGeobuf(ClientContext& context,
                                             TableFunctionBindInput& input,
                                             std::vector<LogicalType>& types,
                                             std::vector<Identifier>& names) {
  auto data = std::make_unique<FlatGeobufData>();
  data->file = std::make_shared<fgb::File>(
    FileSystem::GetFileSystem(context),
    TableFunctionFileBindInput::GetFile(context, input).path);
  const auto& header = data->file->GetHeader();
  irs::containers::FlatHashSet<std::string> taken;
  const auto add = [&](std::string_view wanted, LogicalType type) {
    std::string name{wanted};
    for (idx_t count = 1; !taken.insert(name).second; ++count) {
      name = absl::StrCat(wanted, "_", count);
    }
    names.emplace_back(name);
    types.push_back(std::move(type));
  };
  for (const auto& column : header.columns) {
    add(column.name, fgb::TypeOf(column));
  }
  add("geom", fgb::GeometryOf(header));
  return data;
}

enum class ColumnKind : uint8_t {
  Property,
  Shape,
  RowNumber,
};

struct OutputColumn {
  ColumnKind kind;
  uint32_t field;
};

struct RowRange {
  uint64_t first;
  uint64_t count;
};

struct FlatGeobufScan final : GlobalTableFunctionState {
  static constexpr uint64_t kClaimRows = 10 * STANDARD_VECTOR_SIZE;

  idx_t MaxThreads() const final {
    return file->HasTree() ? count / kClaimRows + 1
                           : GlobalTableFunctionState::MAX_THREADS;
  }

  std::shared_ptr<fgb::File> file;
  std::vector<OutputColumn> columns;
  std::vector<uint32_t> properties;
  optional_ptr<const TableFilterSet> filters;
  std::vector<RowRange> ranges;
  std::vector<uint64_t> starts;
  uint64_t count = 0;
  std::atomic<uint64_t> next{0};
};

class TreeSearch {
 public:
  TreeSearch(ClientContext& context, const FlatGeobufScan& scan,
             const LogicalType& type)
    : _file{*scan.file}, _stats{GeometryStats::CreateUnknown(type)} {
    if (!scan.filters) {
      return;
    }
    for (auto& entry : *scan.filters) {
      if (scan.columns[entry.GetIndex().GetIndex()].kind == ColumnKind::Shape) {
        _filters.push_back({.filter = &entry.Filter(),
                            .state = ExpressionFilterState::Initialize(
                              context, entry.Filter())});
      }
    }
  }

  std::vector<RowRange> FindRows() {
    const auto levels = _file.Tree().LevelsFromLeaves();
    if (_filters.empty()) {
      return {{.first = 0, .count = levels[0].count}};
    }
    std::vector<RowRange> found{{.first = levels.back().first, .count = 1}};
    for (auto level = levels.size(); level-- > 0;) {
      std::vector<RowRange> next;
      const auto node_size = _file.Tree().NodeSize();
      const auto add = [&](uint64_t first, uint64_t count) {
        if (!next.empty() && next.back().first + next.back().count == first) {
          next.back().count += count;
        } else {
          next.push_back({.first = first, .count = count});
        }
      };
      for (const auto& [first, count] : found) {
        constexpr uint64_t kAtOnce = 1 << 15;
        for (uint64_t done = 0; done < count; done += kAtOnce) {
          const auto taken = std::min(count - done, kAtOnce);
          _file.ReadNodes(first + done, taken, _nodes);
          for (uint64_t at = 0; at != taken; ++at) {
            if (!MayPass(fgb::ReadNode(_nodes.data() +
                                       at * fgb::TreeLayout::kNodeBytes))) {
              continue;
            }
            const auto place = first + done + at - levels[level].first;
            if (level == 0) {
              add(place, 1);
              continue;
            }
            const auto& below = levels[level - 1];
            const auto child = place * node_size;
            add(below.first + child,
                std::min<uint64_t>(node_size, below.count - child));
          }
        }
      }
      found = std::move(next);
    }
    return found;
  }

 private:
  struct Filter {
    const TableFilter* filter;
    std::unique_ptr<TableFilterState> state;
  };

  bool MayPass(const fgb::Node& node) {
    auto& extent = GeometryStats::GetExtent(_stats);
    extent.x_min = node.low[0];
    extent.y_min = node.low[1];
    extent.x_max = node.high[0];
    extent.y_max = node.high[1];
    return absl::c_none_of(_filters, [&](const Filter& each) {
      const auto result =
        ExpressionFilter::GetExpressionFilter(*each.filter, "FlatGeobuf")
          .CheckStatistics(_stats, *each.state);
      return result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
             result == FilterPropagateResult::FILTER_FALSE_OR_NULL;
    });
  }

  const fgb::File& _file;
  BaseStatistics _stats;
  std::vector<Filter> _filters;
  irs::ScratchVector<std::byte> _nodes;
};

class FlatGeobufReader final : public LocalTableFunctionState {
 public:
  FlatGeobufReader(ClientContext& context, FlatGeobufScan& scan)
    : _scan{scan}, _properties{scan.file->GetHeader(), scan.properties} {
    _filters.Initialize(context, scan.filters);
  }

  bool Claim() {
    if (!_scan.file->HasTree()) {
      _at = 0;
      return _scan.file->ReadNext(_block);
    }
    _row = _scan.next.fetch_add(FlatGeobufScan::kClaimRows,
                                std::memory_order_relaxed);
    _end = std::min(_row + FlatGeobufScan::kClaimRows, _scan.count);
    return _row < _end;
  }

  idx_t Scan(TableFunctionInput& input, DataChunk& output) {
    _filters.UseOrder(input.filter_order);
    while (_at < _block.features.size() || LoadClaimed()) {
      output.Reset();
      _first = _at;
      _count =
        std::min<size_t>(_block.features.size() - _at, STANDARD_VECTOR_SIZE);
      _at += _count;
      _properties.Load(_block, _first, _count);
      if (const auto kept = Write(output)) {
        output.SetChildCardinality(kept);
        return kept;
      }
    }
    output.SetChildCardinality(0);
    return 0;
  }

  idx_t Lookup(TableFunctionInput& input, DataChunk& output) {
    _filters.UseOrder(input.filter_order);
    _block.Clear();
    _first = 0;
    _at = 0;
    idx_t found = 0;
    for (idx_t at = 0; at != input.pk_lookups.size(); ++at) {
      const auto row = input.pk_lookups[at];
      if (row >= 0 && _scan.file->ReadRow(static_cast<uint64_t>(row), _block)) {
        input.pk_survivors[found++] = at;
      }
    }
    _count = found;
    _properties.Load(_block, 0, found);
    for (idx_t column = 0; found != 0 && column != output.ColumnCount();
         ++column) {
      Decode(output.data[column], column, nullptr, found);
    }
    _block.Clear();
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
  bool LoadClaimed() {
    if (_row >= _end) {
      return false;
    }
    const auto range = static_cast<size_t>(
      std::upper_bound(_scan.starts.begin(), _scan.starts.end(), _row) -
      _scan.starts.begin() - 1);
    const auto skipped = _row - _scan.starts[range];
    const auto& [first, count] = _scan.ranges[range];
    _row += _scan.file->ReadRows(
      first + skipped, std::min(count - skipped, _end - _row), _block);
    _at = 0;
    return true;
  }

  idx_t Write(DataChunk& output) {
    const auto columns = output.ColumnCount();
    if (_filters.Empty()) {
      for (idx_t column = 0; column != columns; ++column) {
        Decode(output.data[column], column, nullptr, _count);
      }
      return _count;
    }
    const auto kept = _filters.Scan(
      output, _count,
      [&](idx_t column, const SelectionVector* rows, idx_t count) {
        Decode(output.data[column], column, rows, count);
      });
    const auto* rows = kept == _count ? nullptr : &_filters.Rows();
    for (idx_t column = 0; kept != 0 && column != columns; ++column) {
      if (!_filters.Filters(column)) {
        Decode(output.data[column], column, rows, kept);
      }
    }
    return kept;
  }

  void Decode(Vector& out, idx_t column, const SelectionVector* rows,
              idx_t count) {
    _wanted.clear();
    for (idx_t at = 0; at != count; ++at) {
      _wanted.push_back(static_cast<uint32_t>(rows ? rows->get_index(at) : at));
    }
    const auto [kind, field] = _scan.columns[column];
    switch (kind) {
      case ColumnKind::Property:
        _properties.Decode(out, field, _wanted, 0);
        break;
      case ColumnKind::Shape: {
        fgb::ShapeDecoder decoder{_scan.file->GetHeader(),
                                  StringVector::GetStringHeap(out)};
        auto* shapes = FlatVector::GetDataMutable<string_t>(out);
        for (idx_t at = 0; at != count; ++at) {
          if (!decoder.Decode(_block[_first + _wanted[at]], shapes[at])) {
            FlatVector::SetNull(out, at, true);
          }
        }
        break;
      }
      case ColumnKind::RowNumber: {
        auto* numbers = FlatVector::GetDataMutable<int64_t>(out);
        for (idx_t at = 0; at != count; ++at) {
          numbers[at] =
            static_cast<int64_t>(_block.features[_first + _wanted[at]].row);
        }
        break;
      }
    }
  }

  FlatGeobufScan& _scan;
  PushedFilters _filters;
  fgb::PropertyReader _properties;
  fgb::FeatureBlock _block;
  std::vector<uint32_t> _wanted;
  uint64_t _row = 0;
  uint64_t _end = 0;
  size_t _at = 0;
  size_t _first = 0;
  size_t _count = 0;
};

std::unique_ptr<GlobalTableFunctionState> StartFlatGeobuf(
  ClientContext& context, TableFunctionInitInput& input) {
  const auto& data = downCast<FlatGeobufData>(*input.bind_data);
  const auto& file_input = TableFunctionFileInitInput::Get(input);
  auto scan = std::make_unique<FlatGeobufScan>();
  scan->file = data.file;
  scan->filters = input.filters.get();
  const auto& header = data.file->GetHeader();
  for (const auto id : input.column_ids) {
    if (file_input.VirtualColumn(id) ==
        MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
      scan->columns.push_back({ColumnKind::RowNumber, 0});
    } else if (id == header.columns.size()) {
      scan->columns.push_back({ColumnKind::Shape, 0});
    } else {
      const auto field = static_cast<uint32_t>(id);
      scan->columns.push_back({ColumnKind::Property, field});
      scan->properties.push_back(field);
    }
  }
  if (data.file->HasTree()) {
    scan->ranges =
      TreeSearch{context, *scan, fgb::GeometryOf(header)}.FindRows();
    for (const auto& range : scan->ranges) {
      scan->starts.push_back(scan->count);
      scan->count += range.count;
    }
  }
  return scan;
}

std::unique_ptr<LocalTableFunctionState> StartReader(
  ExecutionContext& context, TableFunctionInitInput&,
  GlobalTableFunctionState* global) {
  return std::make_unique<FlatGeobufReader>(context.client,
                                            downCast<FlatGeobufScan>(*global));
}

bool ClaimRows(ClientContext&, TableFunctionInput& input) {
  return downCast<FlatGeobufReader>(*input.local_state).Claim();
}

void ScanFlatGeobuf(ClientContext&, TableFunctionInput& input,
                    DataChunk& output) {
  downCast<FlatGeobufReader>(*input.local_state).Scan(input, output);
}

void LookUpFeatures(ClientContext&, TableFunctionInput& input,
                    DataChunk& output) {
  downCast<FlatGeobufReader>(*input.local_state).Lookup(input, output);
}

bool TakesFilter(ClientContext&, const LogicalGet&, Expression&) {
  return true;
}

double ProgressOf(ClientContext&, const FunctionData*,
                  const GlobalTableFunctionState* state) {
  if (!state) {
    return 0;
  }
  const auto& scan = downCast<FlatGeobufScan>(*state);
  if (!scan.file->HasTree()) {
    return scan.file->Progress();
  }
  return scan.count == 0
           ? 100
           : std::min(100.0, 100.0 * static_cast<double>(scan.next.load()) /
                               static_cast<double>(scan.count));
}

std::unique_ptr<NodeStatistics> CountFeatures(ClientContext&,
                                              const FunctionData* data) {
  const auto count = downCast<FlatGeobufData>(*data).file->GetHeader().count;
  return count == 0 ? nullptr : std::make_unique<NodeStatistics>(count, count);
}

std::unique_ptr<FunctionData> BindCopy(
  ClientContext& context, CopyFromFunctionBindInput& input,
  std::vector<Identifier>& expected_names,
  std::vector<LogicalType>& expected_types) {
  return TableFunctionMultiFileWrapper::MultiFileBindCopyWith(
    context, input, expected_names, expected_types,
    ReadFlatGeobuf::GetSingleFileFunction(),
    ReadFlatGeobuf::GetMultiFileSettings());
}

struct MetadataData final : TableFunctionData {
  std::vector<OpenFileInfo> files;
};

struct MetadataState final : GlobalTableFunctionState {
  idx_t next = 0;
};

std::unique_ptr<FunctionData> BindMetadata(ClientContext& context,
                                           TableFunctionBindInput& input,
                                           std::vector<LogicalType>& types,
                                           std::vector<Identifier>& names) {
  auto data = std::make_unique<MetadataData>();
  const auto files = MultiFileReader::Create(input.table_function)
                       ->CreateFileList(context, input.inputs[0]);
  for (const auto& file : files->Files()) {
    data->files.push_back(file);
  }
  const std::pair<const char*, LogicalType> columns[] = {
    {"file_name", LogicalType::VARCHAR},
    {"name", LogicalType::VARCHAR},
    {"geometry_type", LogicalType::VARCHAR},
    {"feature_count", LogicalType::BIGINT},
    {"bounds", irs::pg::BOX2D()},
    {"srid", LogicalType::INTEGER},
    {"has_index", LogicalType::BOOLEAN},
  };
  for (const auto& [name, type] : columns) {
    names.emplace_back(name);
    types.push_back(type);
  }
  return data;
}

std::unique_ptr<GlobalTableFunctionState> StartMetadata(
  ClientContext&, TableFunctionInitInput&) {
  return std::make_unique<MetadataState>();
}

std::string ShapeName(const fgb::Header& header) {
  const std::string_view type =
    header.type <= fgb::ShapeType::GeometryCollection
      ? irs::geo::NameOf(
          static_cast<GeometryType>(std::to_underlying(header.type)))
      : "UNKNOWN";
  const std::string_view axes =
    header.has_z ? (header.has_m ? " ZM" : " Z") : (header.has_m ? " M" : "");
  return absl::StrCat(type, axes);
}

void ReadMetadata(ClientContext& context, TableFunctionInput& input,
                  DataChunk& output) {
  const auto& data = downCast<MetadataData>(*input.bind_data);
  auto& state = downCast<MetadataState>(*input.global_state);
  auto& fs = FileSystem::GetFileSystem(context);
  const auto count =
    std::min<idx_t>(STANDARD_VECTOR_SIZE, data.files.size() - state.next);
  auto& bounds = StructVector::GetEntries(output.data[4]);
  const auto text = [&](idx_t column, idx_t row, std::string_view value) {
    FlatVector::GetDataMutable<string_t>(output.data[column])[row] =
      StringVector::AddString(output.data[column], value);
  };
  for (idx_t row = 0; row != count; ++row) {
    const auto& path = data.files[state.next + row].path;
    const fgb::File file{fs, path};
    const auto& header = file.GetHeader();
    text(0, row, path);
    text(1, row, header.name);
    text(2, row, ShapeName(header));
    if (header.count == 0) {
      FlatVector::SetNull(output.data[3], row, true);
    } else {
      FlatVector::GetDataMutable<int64_t>(output.data[3])[row] =
        static_cast<int64_t>(header.count);
    }
    if (header.bounds) {
      for (size_t at = 0; at != header.bounds->size(); ++at) {
        FlatVector::GetDataMutable<double>(bounds[at])[row] =
          (*header.bounds)[at];
      }
    } else {
      FlatVector::SetNull(output.data[4], row, true);
    }
    if (header.srid == 0) {
      FlatVector::SetNull(output.data[5], row, true);
    } else {
      FlatVector::GetDataMutable<int32_t>(output.data[5])[row] =
        static_cast<int32_t>(header.srid);
    }
    FlatVector::GetDataMutable<bool>(output.data[6])[row] = file.HasTree();
  }
  state.next += count;
  output.SetChildCardinality(count);
}

}  // namespace

TableFunction ReadFlatGeobuf::GetSingleFileFunction() {
  TableFunction function{
    "read_single_flatgeobuf",
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    ScanFlatGeobuf,
    BindFlatGeobuf,
    StartFlatGeobuf,
    StartReader};
  function.table_scan_progress = ProgressOf;
  function.cardinality = CountFeatures;
  function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
  function.projection_pushdown = true;
  function.filter_pushdown = true;
  function.filter_prune = true;
  function.pushdown_expression = TakesFilter;
  return function;
}

TableFunctionMultiFileSettings ReadFlatGeobuf::GetMultiFileSettings() {
  TableFunctionMultiFileSettings settings;
  settings.reader_type = "FlatGeobuf";
  settings.claim_batch = ClaimRows;
  settings.lookup = LookUpFeatures;
  settings.row_storage = true;
  settings.row_id_names = {"file_index", "file_row_number"};
  return settings;
}

TableFunctionSet ReadFlatGeobuf::GetFunctionSet() {
  return TableFunctionMultiFileWrapper::CreateFunctionSet(
    GetSingleFileFunction(), Identifier{"read_flatgeobuf"},
    GetMultiFileSettings());
}

CopyFunction ReadFlatGeobuf::GetCopyFunction() {
  CopyFunction function{"flatgeobuf"};
  function.extension = "fgb";
  function.copy_from_bind = BindCopy;
  function.copy_from_function = *GetFunctionSet().functions[0];
  SetFlatGeobufWriter(function);
  return function;
}

TableFunctionSet FlatGeobufMetadata::GetFunctionSet() {
  TableFunction function{
    "flatgeobuf_metadata",
    FunctionSignature().AddPositionalOnly("files", LogicalType::VARCHAR),
    ReadMetadata, BindMetadata, StartMetadata};
  return MultiFileReader::CreateFunctionSet(std::move(function));
}

}  // namespace duckdb
