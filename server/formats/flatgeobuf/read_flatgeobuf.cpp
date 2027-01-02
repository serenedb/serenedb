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
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/progress_data.hpp"
#include "server/formats/file_metadata.hpp"
#include "server/formats/flatgeobuf/feature.hpp"
#include "server/formats/flatgeobuf/file.hpp"
#include "server/formats/row_reader.hpp"
#include "server/function/types/geometric.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/session/result/query_result.hpp"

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
    TableFunctionFileBindInput::GetFile(context, input));
  const auto& header = data->file->GetHeader();
  for (const auto& column : header.columns) {
    names.emplace_back(column.name);
    types.push_back(fgb::TypeOf(column));
  }
  names.emplace_back("geom");
  types.push_back(fgb::GeometryOf(header));
  QueryResult::DeduplicateColumns(names, nullptr, "_");
  return data;
}

struct RowRange {
  uint64_t first;
  uint64_t count;
};

struct FlatGeobufScan final : RowScan {
  static constexpr uint64_t kClaimRows = 10 * STANDARD_VECTOR_SIZE;

  using RowScan::RowScan;

  idx_t MaxThreads() const final {
    return file->HasTree() ? count / kClaimRows + 1
                           : GlobalTableFunctionState::MAX_THREADS;
  }
  double Progress() const final {
    return file->HasTree() ? Percent(next.load(), count) : file->Progress();
  }
  std::unique_ptr<LocalTableFunctionState> NewReader(
    ClientContext& context) final;

  column_t ShapeColumn() const { return file->GetHeader().columns.size(); }

  std::shared_ptr<fgb::File> file;
  std::vector<uint32_t> properties;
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
    if (!scan.Filters()) {
      return;
    }
    for (auto& entry : *scan.Filters()) {
      if (scan.Columns()[entry.GetIndex().GetIndex()] == scan.ShapeColumn()) {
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
    extent = GeometryExtent::Unknown();
    if (node.low[0] <= node.high[0]) {
      extent.x_min = node.low[0];
      extent.x_max = node.high[0];
    }
    if (node.low[1] <= node.high[1]) {
      extent.y_min = node.low[1];
      extent.y_max = node.high[1];
    }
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

class FlatGeobufReader final : public RowReader {
 public:
  FlatGeobufReader(ClientContext& context, FlatGeobufScan& scan)
    : RowReader{context, scan},
      _scan{scan},
      _properties{scan.file->GetHeader(), scan.properties} {}

  bool Claim() final {
    if (!_scan.file->HasTree()) {
      _at = 0;
      return _scan.file->ReadNext(_block);
    }
    _row = _scan.next.fetch_add(FlatGeobufScan::kClaimRows,
                                std::memory_order_relaxed);
    _end = std::min(_row + FlatGeobufScan::kClaimRows, _scan.count);
    return _row < _end;
  }

 private:
  idx_t LoadNext() final {
    if (_at == _block.features.size()) {
      if (_row >= _end) {
        return 0;
      }
      LoadClaimed();
    }
    const auto count =
      std::min<size_t>(_block.features.size() - _at, STANDARD_VECTOR_SIZE);
    Load(_at, count);
    _at += count;
    return count;
  }

  size_t LoadRows(std::span<const int64_t> ascending,
                  std::vector<uint32_t>& existing) final {
    const auto taken = _scan.file->ReadRows(ascending, _block, existing);
    _at = _block.features.size();
    Load(0, _at);
    return taken;
  }

  void Decode(Vector& out, column_t column, std::span<const uint32_t> rows,
              idx_t offset) final {
    if (column == RowScan::kRowNumber) {
      auto* numbers = FlatVector::GetDataMutable<int64_t>(out);
      for (size_t at = 0; at != rows.size(); ++at) {
        numbers[offset + at] =
          static_cast<int64_t>(_block.features[_first + rows[at]].row);
      }
    } else if (column != _scan.ShapeColumn()) {
      _properties.Decode(out, static_cast<uint32_t>(column), rows, offset);
    } else {
      fgb::ShapeDecoder decoder{_scan.file->GetHeader(),
                                StringVector::GetStringHeap(out)};
      auto* shapes = FlatVector::GetDataMutable<string_t>(out);
      for (size_t at = 0; at != rows.size(); ++at) {
        if (!decoder.Decode(_block[_first + rows[at]], shapes[offset + at])) {
          FlatVector::SetNull(out, offset + at, true);
        }
      }
    }
  }

  void Load(size_t first, size_t count) {
    _first = first;
    _properties.Load(_block, first, count);
  }

  void LoadClaimed() {
    const auto range = static_cast<size_t>(
      std::upper_bound(_scan.starts.begin(), _scan.starts.end(), _row) -
      _scan.starts.begin() - 1);
    const auto skipped = _row - _scan.starts[range];
    const auto& [first, count] = _scan.ranges[range];
    _row += _scan.file->ReadRows(
      first + skipped, std::min(count - skipped, _end - _row), _block);
    _at = 0;
  }

  FlatGeobufScan& _scan;
  fgb::PropertyReader _properties;
  fgb::FeatureBlock _block;
  uint64_t _row = 0;
  uint64_t _end = 0;
  size_t _at = 0;
  size_t _first = 0;
};

std::unique_ptr<LocalTableFunctionState> FlatGeobufScan::NewReader(
  ClientContext& context) {
  return std::make_unique<FlatGeobufReader>(context, *this);
}

std::unique_ptr<GlobalTableFunctionState> StartFlatGeobuf(
  ClientContext& context, TableFunctionInitInput& input) {
  const auto& file = downCast<FlatGeobufData>(*input.bind_data).file;
  auto scan = std::make_unique<FlatGeobufScan>(file->Path(), input);
  scan->file = file;
  for (const auto column : scan->Columns()) {
    if (column < scan->ShapeColumn()) {
      scan->properties.push_back(static_cast<uint32_t>(column));
    }
  }
  if (file->HasTree()) {
    scan->ranges =
      TreeSearch{context, *scan, fgb::GeometryOf(file->GetHeader())}.FindRows();
    for (const auto& range : scan->ranges) {
      scan->starts.push_back(scan->count);
      scan->count += range.count;
    }
  }
  return scan;
}

std::unique_ptr<NodeStatistics> CountFeatures(ClientContext&,
                                              const FunctionData* data) {
  const auto count = downCast<FlatGeobufData>(*data).file->GetHeader().count;
  return count == 0 ? nullptr : std::make_unique<NodeStatistics>(count, count);
}

std::string ShapeName(const fgb::Header& header) {
  const std::string_view type =
    header.type <= fgb::ShapeType::GeometryCollection
      ? NameOf(static_cast<GeometryType>(std::to_underlying(header.type)))
      : "UNKNOWN";
  const std::string_view axes =
    header.has_z ? (header.has_m ? " ZM" : " Z") : (header.has_m ? " M" : "");
  return absl::StrCat(type, axes);
}

std::vector<Value> DescribeFile(FileSystem& fs, const OpenFileInfo& info) {
  const fgb::File file{fs, info};
  const auto& header = file.GetHeader();
  const auto bounds = [&] {
    std::vector<Value> corners;
    if (header.bounds) {
      corners.append_range(*header.bounds);
    }
    return header.bounds ? Value::STRUCT(irs::pg::BOX2D(), std::move(corners))
                         : Value{};
  }();
  return {
    Value{info.path},
    Value{header.name},
    Value{ShapeName(header)},
    header.count == 0 ? Value{}
                      : Value::BIGINT(static_cast<int64_t>(header.count)),
    bounds,
    header.srid == 0 ? Value{}
                     : Value::INTEGER(static_cast<int32_t>(header.srid)),
    Value::BOOLEAN(file.HasTree()),
  };
}

}  // namespace

TableFunction ReadFlatGeobuf::GetSingleFileFunction() {
  auto function = RowReaderFunction("read_single_flatgeobuf", BindFlatGeobuf,
                                    StartFlatGeobuf);
  function.cardinality = CountFeatures;
  return function;
}

TableFunctionMultiFileSettings ReadFlatGeobuf::GetMultiFileSettings() {
  return RowReaderSettings("FlatGeobuf");
}

TableFunctionSet ReadFlatGeobuf::GetFunctionSet() {
  return TableFunctionMultiFileWrapper::CreateFunctionSet(
    GetSingleFileFunction(), Identifier{"read_flatgeobuf"},
    GetMultiFileSettings());
}

CopyFunction ReadFlatGeobuf::GetCopyFunction() {
  CopyFunction function{"flatgeobuf"};
  function.extension = "fgb";
  function.copy_from_bind =
    TableFunctionMultiFileWrapper::MultiFileBindCopyFormat<ReadFlatGeobuf>;
  function.copy_from_function = *GetFunctionSet().functions[0];
  SetFlatGeobufWriter(function);
  return function;
}

TableFunctionSet FlatGeobufMetadata::GetFunctionSet() {
  return FileMetadataFunction(
    "flatgeobuf_metadata",
    std::make_shared<FileDescription>(
      child_list_t<LogicalType>{{"file_name", LogicalType::VARCHAR},
                                {"name", LogicalType::VARCHAR},
                                {"geometry_type", LogicalType::VARCHAR},
                                {"feature_count", LogicalType::BIGINT},
                                {"bounds", irs::pg::BOX2D()},
                                {"srid", LogicalType::INTEGER},
                                {"has_index", LogicalType::BOOLEAN}},
      DescribeFile));
}

}  // namespace duckdb
