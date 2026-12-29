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

#include "server/formats/shapefile/read_shapefile.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>
#include <simdutf.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/coordinate_system_reader.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/formats/copy/option_mode.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/pushed_filters.hpp"
#include "server/formats/shapefile/converter.hpp"
#include "server/formats/shapefile/files.hpp"
#include "server/function/types/geometric.hpp"

namespace duckdb {
namespace {

namespace shp = irs::shapefile;

enum class AttributeEncoding : uint8_t {
  Utf8,
  Latin1,
  Bytes,
};

constexpr const char* kEncodings =
  "Valid encodings are \"utf-8\", \"iso-8859-1\" and \"blob\".";

std::optional<AttributeEncoding> FindEncoding(std::string_view name) {
  name = absl::StripAsciiWhitespace(name);
  for (const auto known : {"utf-8", "utf8", "65001"}) {
    if (absl::EqualsIgnoreCase(name, known)) {
      return AttributeEncoding::Utf8;
    }
  }
  for (const auto known : {"iso-8859-1", "iso88591", "latin1", "88591"}) {
    if (absl::EqualsIgnoreCase(name, known)) {
      return AttributeEncoding::Latin1;
    }
  }
  if (absl::EqualsIgnoreCase(name, "blob")) {
    return AttributeEncoding::Bytes;
  }
  return std::nullopt;
}

AttributeEncoding EncodingOf(FileSystem& fs, const std::string& path,
                             const Value* wanted) {
  if (wanted && !wanted->IsNull()) {
    const auto& name = StringValue::Get(*wanted);
    if (const auto encoding = FindEncoding(name)) {
      return *encoding;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid encoding \"", name, "\""),
                    ERR_HINT(kEncodings));
  }
  const auto named = shp::ReadSibling(fs, path, ".cpg");
  return named.empty() ? AttributeEncoding::Latin1
                       : FindEncoding(named).value_or(AttributeEncoding::Bytes);
}

std::optional<CoordinateReferenceSystem> SystemOf(FileSystem& fs,
                                                  const std::string& path) {
  const auto projection = shp::ReadSibling(fs, path, ".prj");
  const auto written = irs::geo::ReadCoordinateSystem(projection);
  const auto known = written ? written->Identify() : std::nullopt;
  if (!known) {
    return std::nullopt;
  }
  return CoordinateReferenceSystem{CoordinateReferenceSystem::NameOf(
    known->Srid(), CoordinateReferenceSystem::NameForm::Short)};
}

LogicalType GeometryOf(FileSystem& fs, const std::string& path) {
  const auto system = SystemOf(fs, path);
  return system ? LogicalType::GEOMETRY(*system) : LogicalType::GEOMETRY();
}

LogicalType TypeOf(const shp::Field& field, AttributeEncoding encoding) {
  constexpr uint8_t kBigintDigits = 18;
  switch (field.kind) {
    case shp::FieldKind::String:
      return encoding == AttributeEncoding::Bytes ? LogicalType::BLOB
                                                  : LogicalType::VARCHAR;
    case shp::FieldKind::Integer:
      return LogicalType::INTEGER;
    case shp::FieldKind::Double:
      return field.decimals == 0 && field.width <= kBigintDigits
               ? LogicalType::BIGINT
               : LogicalType::DOUBLE;
    case shp::FieldKind::Date:
      return LogicalType::DATE;
    case shp::FieldKind::Logical:
      return LogicalType::BOOLEAN;
  }
  std::unreachable();
}

struct Shapefile {
  Shapefile(FileSystem& fs, const std::string& path)
    : shapes{fs, path}, attributes{fs, path} {}

  shp::ShpFile shapes;
  shp::DbfFile attributes;
};

struct ShapefileData final : TableFunctionData {
  std::string path;
  std::shared_ptr<const Shapefile> file;
  AttributeEncoding encoding = AttributeEncoding::Latin1;
};

std::unique_ptr<FunctionData> BindShapefile(ClientContext& context,
                                            TableFunctionBindInput& input,
                                            std::vector<LogicalType>& types,
                                            std::vector<Identifier>& names) {
  auto& fs = FileSystem::GetFileSystem(context);
  auto data = std::make_unique<ShapefileData>();
  data->path = TableFunctionFileBindInput::GetFile(context, input).path;
  data->file = std::make_shared<Shapefile>(fs, data->path);
  const auto wanted = input.named_parameters.find("encoding");
  data->encoding = EncodingOf(
    fs, data->path,
    wanted == input.named_parameters.end() ? nullptr : &wanted->second);

  irs::containers::FlatHashSet<std::string> taken;
  const auto add = [&](std::string_view wanted_name, LogicalType type) {
    std::string name{wanted_name};
    for (idx_t count = 1; !taken.insert(name).second; ++count) {
      name = absl::StrCat(wanted_name, "_", count);
    }
    names.emplace_back(name);
    types.push_back(std::move(type));
  };
  for (const auto& field : data->file->attributes.Fields()) {
    add(field.name, TypeOf(field, data->encoding));
  }
  add("geom", GeometryOf(fs, data->path));
  return data;
}

enum class ColumnKind : uint8_t {
  Attribute,
  Shape,
  RowNumber,
};

struct OutputColumn {
  ColumnKind kind;
  uint32_t field;
};

struct ShapefileScan final : GlobalTableFunctionState {
  static constexpr uint32_t kRangeRows = 10 * STANDARD_VECTOR_SIZE;

  idx_t MaxThreads() const final { return count / kRangeRows + 1; }

  std::shared_ptr<const Shapefile> file;
  AttributeEncoding encoding;
  std::vector<OutputColumn> columns;
  optional_ptr<const TableFilterSet> filters;
  uint32_t count = 0;
  bool reads_shapes = false;
  std::atomic<uint32_t> next{0};
};

[[noreturn]] IRS_NO_INLINE void ThrowInvalidUtf8(std::string_view field) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
    ERR_MSG("invalid byte sequence for encoding \"UTF8\" in field \"", field,
            "\""),
    ERR_HINT(
      "Pass encoding => 'blob' to read the string attributes as bytes."));
}

[[noreturn]] IRS_NO_INLINE void ThrowInvalidDate(std::string_view field,
                                                 std::string_view value,
                                                 int code) {
  THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG("invalid date \"", value,
                                          "\" in field \"", field, "\""));
}

[[noreturn]] IRS_NO_INLINE void ThrowOutOfRange(std::string_view field,
                                                std::string_view value) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("value \"", value, "\" in field \"", field,
                          "\" is out of range for type bigint"));
}

constexpr fast_float::parse_options kIntegerSyntax{
  fast_float::chars_format::allow_leading_plus};
constexpr fast_float::parse_options kDoubleSyntax{
  fast_float::chars_format::general |
  fast_float::chars_format::allow_leading_plus};

template<typename T>
T NumberOf(std::string_view value, const fast_float::parse_options& syntax) {
  T number{};
  const auto parsed = fast_float::from_chars_advanced(
    value.data(), value.data() + value.size(), number, syntax);
  return parsed.ec == std::errc{} ? number : T{};
}

int64_t BigintOf(const shp::Field& field, std::string_view value) {
  int64_t number = 0;
  const auto* end = value.data() + value.size();
  const auto parsed =
    fast_float::from_chars_advanced(value.data(), end, number, kIntegerSyntax);
  if (parsed.ptr == end ||
      (*parsed.ptr != '.' && *parsed.ptr != 'e' && *parsed.ptr != 'E')) {
    return parsed.ec == std::errc{} ? number : 0;
  }
  const auto real = NumberOf<double>(value, kDoubleSyntax);
  if (!(real >= -0x1p63 && real < 0x1p63)) {
    ThrowOutOfRange(field.name, value);
  }
  return static_cast<int64_t>(real);
}

date_t DateOf(const shp::Field& field, std::string_view value) {
  if (value.size() != 8 || !absl::c_all_of(value, absl::ascii_isdigit)) {
    ThrowInvalidDate(field.name, value, ERRCODE_INVALID_DATETIME_FORMAT);
  }
  const auto digits = [&](size_t from, size_t count) {
    int32_t number = 0;
    for (const auto digit : value.substr(from, count)) {
      number = number * 10 + (digit - '0');
    }
    return number;
  };
  const auto year = digits(0, 4);
  const auto month = digits(4, 2);
  const auto day = digits(6, 2);
  if (!Date::IsValid(year, month, day)) {
    ThrowInvalidDate(field.name, value, ERRCODE_DATETIME_FIELD_OVERFLOW);
  }
  return Date::FromDate(year, month, day);
}

string_t TextOf(const shp::Field& field, std::string_view value,
                AttributeEncoding encoding, Vector& out) {
  switch (encoding) {
    case AttributeEncoding::Bytes:
      return StringVector::AddStringOrBlob(out, value.data(), value.size());
    case AttributeEncoding::Latin1: {
      auto text = StringVector::EmptyString(
        out, simdutf::utf8_length_from_latin1(value.data(), value.size()));
      std::ignore = simdutf::convert_latin1_to_utf8(value.data(), value.size(),
                                                    text.GetDataWriteable());
      text.Finalize();
      return text;
    }
    case AttributeEncoding::Utf8:
      if (!irs::utf8_utils::IsValid(value.data(), value.size())) {
        ThrowInvalidUtf8(field.name);
      }
      return StringVector::AddString(out, value);
  }
  std::unreachable();
}

class ShapefileReader final : public LocalTableFunctionState {
 public:
  ShapefileReader(ClientContext& context, ShapefileScan& scan) : _scan{scan} {
    _filters.Initialize(context, scan.filters);
  }

  bool Claim() {
    _row = _scan.next.fetch_add(ShapefileScan::kRangeRows,
                                std::memory_order_relaxed);
    _end = std::min<uint64_t>(uint64_t{_row} + ShapefileScan::kRangeRows,
                              _scan.count);
    return _row < _end;
  }

  idx_t Scan(TableFunctionInput& input, DataChunk& output) {
    _filters.UseOrder(input.filter_order);
    while (_row < _end) {
      output.Reset();
      const auto first = static_cast<uint32_t>(_row);
      Load(first, static_cast<uint32_t>(
                    std::min<uint64_t>(_end - _row, STANDARD_VECTOR_SIZE)));
      _row += _count;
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
    idx_t found = 0;
    for (idx_t at = 0; at != input.pk_lookups.size(); ++at) {
      const auto row = input.pk_lookups[at];
      if (row < 0 || row >= _scan.count) {
        continue;
      }
      Load(static_cast<uint32_t>(row), 1);
      if (_rows.empty()) {
        continue;
      }
      for (idx_t column = 0; column != output.ColumnCount(); ++column) {
        Decode(output.data[column], column, nullptr, found, 1);
      }
      input.pk_survivors[found++] = at;
    }
    if (_filters.Empty() || found == 0) {
      output.SetChildCardinality(found);
      return found;
    }
    output.SetChildCardinality(found);
    const auto kept = _filters.Scan(output, found);
    if (kept != found) {
      _filters.SliceRest(output, kept);
      _filters.Remap(input.pk_survivors, kept);
      output.SetChildCardinality(kept);
    }
    return kept;
  }

 private:
  void Load(uint32_t first, uint32_t count) {
    constexpr uint64_t kMostBytes = 64 << 20;
    _first = first;
    const auto& file = *_scan.file;
    if (_scan.reads_shapes) {
      file.shapes.Locate(first, count, kMostBytes, _shapes);
      count = static_cast<uint32_t>(_shapes.records.size());
    }
    _count = count;
    _known = file.attributes.Read(first, count, _attributes);
    _rows.clear();
    for (uint32_t row = 0; row != count; ++row) {
      if (row >= _known || !file.attributes.IsDeleted(_attributes, row)) {
        _rows.push_back(row);
      }
    }
  }

  idx_t Write(DataChunk& output) {
    const auto columns = output.ColumnCount();
    if (_filters.Empty()) {
      for (idx_t column = 0; column != columns; ++column) {
        Decode(output.data[column], column, nullptr, 0, _rows.size());
      }
      return _rows.size();
    }
    const auto kept = _filters.Scan(
      output, _rows.size(),
      [&](idx_t column, const SelectionVector* rows, idx_t count) {
        Decode(output.data[column], column, rows, 0, count);
      });
    const auto* rows = kept == _rows.size() ? nullptr : &_filters.Rows();
    for (idx_t column = 0; kept != 0 && column != columns; ++column) {
      if (!_filters.Filters(column)) {
        Decode(output.data[column], column, rows, 0, kept);
      }
    }
    return kept;
  }

  void Decode(Vector& out, idx_t column, const SelectionVector* rows,
              idx_t offset, idx_t count) {
    _wanted.clear();
    for (idx_t at = 0; at != count; ++at) {
      _wanted.push_back(_rows[rows ? rows->get_index(at) : at]);
    }
    const auto [kind, field] = _scan.columns[column];
    switch (kind) {
      case ColumnKind::Attribute:
        DecodeAttribute(out, _scan.file->attributes.Fields()[field], offset);
        break;
      case ColumnKind::Shape:
        DecodeShapes(out, offset);
        break;
      case ColumnKind::RowNumber: {
        auto* numbers = FlatVector::GetDataMutable<int64_t>(out);
        for (idx_t at = 0; at != count; ++at) {
          numbers[offset + at] = int64_t{_first} + _wanted[at];
        }
        break;
      }
    }
  }

  void DecodeShapes(Vector& out, idx_t offset) {
    _scan.file->shapes.Read(_first, _wanted, _shapes);
    irs::geo::ShapeWriter writer{StringVector::GetStringHeap(out)};
    shp::ShapeConverter converter{writer};
    auto* shapes = FlatVector::GetDataMutable<string_t>(out);
    for (idx_t at = 0; at != _wanted.size(); ++at) {
      const auto& shape = _shapes.shapes[at];
      if (shape.type == shp::ShapeType::Null) {
        FlatVector::SetNull(out, offset + at, true);
      } else {
        shapes[offset + at] = converter.Convert(shape);
      }
    }
  }

  template<typename T, typename IsNull, typename Parse>
  void Fill(Vector& out, const shp::Field& field, idx_t offset,
            IsNull&& is_null, Parse&& parse) {
    auto* values = FlatVector::GetDataMutable<T>(out);
    for (idx_t at = 0; at != _wanted.size(); ++at) {
      const auto row = _wanted[at];
      const auto value =
        row < _known ? _scan.file->attributes.Value(_attributes, row, field)
                     : std::string_view{};
      if (value.empty() || is_null(value)) {
        FlatVector::SetNull(out, offset + at, true);
      } else {
        values[offset + at] = parse(value);
      }
    }
  }

  void DecodeAttribute(Vector& out, const shp::Field& field, idx_t offset) {
    const auto never = [](std::string_view) { return false; };
    const auto has_no_number = [](std::string_view value) {
      return value[0] == '*';
    };
    switch (out.GetType().id()) {
      case LogicalTypeId::INTEGER:
        Fill<int32_t>(out, field, offset, has_no_number,
                      [](std::string_view value) {
                        return NumberOf<int32_t>(value, kIntegerSyntax);
                      });
        break;
      case LogicalTypeId::BIGINT:
        Fill<int64_t>(
          out, field, offset, has_no_number,
          [&](std::string_view value) { return BigintOf(field, value); });
        break;
      case LogicalTypeId::DOUBLE:
        Fill<double>(out, field, offset, has_no_number,
                     [](std::string_view value) {
                       return NumberOf<double>(value, kDoubleSyntax);
                     });
        break;
      case LogicalTypeId::DATE:
        Fill<date_t>(
          out, field, offset,
          [](std::string_view value) { return value == "00000000"; },
          [&](std::string_view value) { return DateOf(field, value); });
        break;
      case LogicalTypeId::BOOLEAN:
        Fill<bool>(
          out, field, offset,
          [](std::string_view value) { return value[0] == '?'; },
          [](std::string_view value) {
            const auto letter = absl::ascii_tolower(value[0]);
            return letter == 't' || letter == 'y';
          });
        break;
      default:
        Fill<string_t>(out, field, offset, never, [&](std::string_view value) {
          return TextOf(field, value, _scan.encoding, out);
        });
        break;
    }
  }

  ShapefileScan& _scan;
  PushedFilters _filters;
  uint64_t _row = 0;
  uint64_t _end = 0;
  uint32_t _first = 0;
  uint32_t _count = 0;
  uint32_t _known = 0;
  std::vector<uint32_t> _rows;
  std::vector<uint32_t> _wanted;
  shp::ShapeBuffer _shapes;
  irs::ScratchVector<std::byte> _attributes;
};

std::unique_ptr<GlobalTableFunctionState> StartShapefile(
  ClientContext& context, TableFunctionInitInput& input) {
  const auto& data = downCast<ShapefileData>(*input.bind_data);
  const auto& file_input = TableFunctionFileInitInput::Get(input);
  auto scan = std::make_unique<ShapefileScan>();
  scan->file = data.file;
  scan->encoding = data.encoding;
  scan->count = data.file->shapes.Count();
  scan->filters = input.filters.get();
  const auto fields = data.file->attributes.Fields().size();
  for (const auto id : input.column_ids) {
    if (file_input.VirtualColumn(id) ==
        MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
      scan->columns.push_back({ColumnKind::RowNumber, 0});
    } else if (id == fields) {
      scan->columns.push_back({ColumnKind::Shape, 0});
      scan->reads_shapes = true;
    } else {
      scan->columns.push_back(
        {ColumnKind::Attribute, static_cast<uint32_t>(id)});
    }
  }
  return scan;
}

std::unique_ptr<LocalTableFunctionState> StartReader(
  ExecutionContext& context, TableFunctionInitInput&,
  GlobalTableFunctionState* global) {
  return std::make_unique<ShapefileReader>(context.client,
                                           downCast<ShapefileScan>(*global));
}

bool ClaimRange(ClientContext&, TableFunctionInput& input) {
  return downCast<ShapefileReader>(*input.local_state).Claim();
}

void ScanShapefile(ClientContext&, TableFunctionInput& input,
                   DataChunk& output) {
  downCast<ShapefileReader>(*input.local_state).Scan(input, output);
}

void LookUpShapes(ClientContext&, TableFunctionInput& input,
                  DataChunk& output) {
  downCast<ShapefileReader>(*input.local_state).Lookup(input, output);
}

bool TakesFilter(ClientContext&, const LogicalGet&, Expression&) {
  return true;
}

double ProgressOf(ClientContext&, const FunctionData*,
                  const GlobalTableFunctionState* state) {
  if (!state) {
    return 0;
  }
  const auto& scan = downCast<ShapefileScan>(*state);
  return scan.count == 0
           ? 100
           : std::min(100.0, 100.0 * scan.next.load() / scan.count);
}

std::unique_ptr<NodeStatistics> CountShapes(ClientContext&,
                                            const FunctionData* data) {
  const auto count = downCast<ShapefileData>(*data).file->shapes.Count();
  return std::make_unique<NodeStatistics>(count, count);
}

std::unique_ptr<FunctionData> BindCopy(
  ClientContext& context, CopyFromFunctionBindInput& input,
  std::vector<Identifier>& expected_names,
  std::vector<LogicalType>& expected_types) {
  return TableFunctionMultiFileWrapper::MultiFileBindCopyWith(
    context, input, expected_names, expected_types,
    ReadShapefile::GetSingleFileFunction(),
    ReadShapefile::GetMultiFileSettings());
}

void ListCopyOptions(ClientContext&, CopyOptionsInput& input) {
  auto& options = input.options;
  options["encoding"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_ONLY);
  options["filename"] = CopyOption(LogicalType::ANY, CopyOptionMode::READ_ONLY);
  options["hive_types"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::READ_ONLY);
  for (const auto* name :
       {"hive_partitioning", "union_by_name", "hive_types_autocast",
        "file_row_number", "allow_empty"}) {
    options[name] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  }
}

std::string_view NameOf(shp::ShapeType type) {
  using enum shp::ShapeType;
  switch (type) {
    case Null:
      return "NULL";
    case Point:
      return "POINT";
    case PolyLine:
      return "LINESTRING";
    case Polygon:
      return "POLYGON";
    case MultiPoint:
      return "MULTIPOINT";
    case PointZ:
      return "POINT ZM";
    case PolyLineZ:
      return "LINESTRING ZM";
    case PolygonZ:
      return "POLYGON ZM";
    case MultiPointZ:
      return "MULTIPOINT ZM";
    case PointM:
      return "POINT M";
    case PolyLineM:
      return "LINESTRING M";
    case PolygonM:
      return "POLYGON M";
    case MultiPointM:
      return "MULTIPOINT M";
    case MultiPatch:
      return "MULTIPATCH";
  }
  return "";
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
  const auto files =
    MultiFileReader::Create(input.table_function)
      ->CreateFileList(context, input.inputs[0], FileGlobOptions::ALLOW_EMPTY);
  for (const auto& file : files->Files()) {
    if (absl::EndsWithIgnoreCase(file.path, ".shp")) {
      data->files.push_back(file);
    }
  }
  const std::pair<const char*, LogicalType> columns[] = {
    {"file_name", LogicalType::VARCHAR},  {"shape_type", LogicalType::VARCHAR},
    {"shape_count", LogicalType::BIGINT}, {"bounds", irs::pg::BOX2D()},
    {"srid", LogicalType::INTEGER},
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

void ReadMetadata(ClientContext& context, TableFunctionInput& input,
                  DataChunk& output) {
  const auto& data = downCast<MetadataData>(*input.bind_data);
  auto& state = downCast<MetadataState>(*input.global_state);
  auto& fs = FileSystem::GetFileSystem(context);
  const auto count =
    std::min<idx_t>(STANDARD_VECTOR_SIZE, data.files.size() - state.next);
  auto& bounds = StructVector::GetEntries(output.data[3]);
  for (idx_t row = 0; row != count; ++row) {
    const auto& path = data.files[state.next + row].path;
    const shp::ShpFile shapes{fs, path};
    FlatVector::GetDataMutable<string_t>(output.data[0])[row] =
      StringVector::AddString(output.data[0], path);
    FlatVector::GetDataMutable<string_t>(output.data[1])[row] =
      StringVector::AddString(output.data[1], NameOf(shapes.Type()));
    FlatVector::GetDataMutable<int64_t>(output.data[2])[row] = shapes.Count();
    if (shapes.Count() == 0) {
      FlatVector::SetNull(output.data[3], row, true);
    }
    for (size_t axis = 0; axis != 2; ++axis) {
      FlatVector::GetDataMutable<double>(bounds[axis])[row] =
        shapes.Min()[axis];
      FlatVector::GetDataMutable<double>(bounds[axis + 2])[row] =
        shapes.Max()[axis];
    }
    if (const auto system = SystemOf(fs, path)) {
      FlatVector::GetDataMutable<int32_t>(output.data[4])[row] =
        static_cast<int32_t>(system->GetSrid());
    } else {
      FlatVector::SetNull(output.data[4], row, true);
    }
  }
  state.next += count;
  output.SetChildCardinality(count);
}

}  // namespace

TableFunction ReadShapefile::GetSingleFileFunction() {
  TableFunction function{
    "read_single_shapefile",
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    ScanShapefile,
    BindShapefile,
    StartShapefile,
    StartReader};
  function.GetSignature().WithTypedKwargs("options", [](TypedKwargs& options) {
    options.Add("encoding", LogicalType::VARCHAR);
  });
  function.table_scan_progress = ProgressOf;
  function.cardinality = CountShapes;
  function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
  function.projection_pushdown = true;
  function.filter_pushdown = true;
  function.filter_prune = true;
  function.pushdown_expression = TakesFilter;
  return function;
}

TableFunctionMultiFileSettings ReadShapefile::GetMultiFileSettings() {
  TableFunctionMultiFileSettings settings;
  settings.reader_type = "Shapefile";
  settings.claim_batch = ClaimRange;
  settings.lookup = LookUpShapes;
  settings.row_storage = true;
  settings.row_id_names = {"file_index", "file_row_number"};
  return settings;
}

TableFunctionSet ReadShapefile::GetFunctionSet() {
  return TableFunctionMultiFileWrapper::CreateFunctionSet(
    GetSingleFileFunction(), Identifier{"read_shapefile"},
    GetMultiFileSettings());
}

CopyFunction ReadShapefile::GetCopyFunction() {
  CopyFunction function{"shapefile"};
  function.extension = "shp";
  function.copy_options = ListCopyOptions;
  function.copy_from_bind = BindCopy;
  function.copy_from_function = *GetFunctionSet().functions[0];
  return function;
}

TableFunctionSet ShapefileMetadata::GetFunctionSet() {
  TableFunction function{
    "shapefile_metadata",
    FunctionSignature().AddPositionalOnly("files", LogicalType::VARCHAR),
    ReadMetadata, BindMetadata, StartMetadata};
  return MultiFileReader::CreateFunctionSet(std::move(function));
}

}  // namespace duckdb
