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
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>
#include <simdutf.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <limits>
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
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/coordinate_system_reader.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/progress_data.hpp"
#include "server/formats/copy/option_mode.hpp"
#include "server/formats/file_metadata.hpp"
#include "server/formats/row_reader.hpp"
#include "server/formats/shapefile/converter.hpp"
#include "server/formats/shapefile/files.hpp"
#include "server/function/types/geometric.hpp"
#include "server/session/result/query_result.hpp"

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

std::string FieldName(const shp::Field& field, AttributeEncoding encoding) {
  const auto& name = field.name;
  if (encoding != AttributeEncoding::Latin1 &&
      irs::utf8_utils::IsValid(name.data(), name.size())) {
    return name;
  }
  std::string text;
  text.resize_and_overwrite(
    simdutf::utf8_length_from_latin1(name.data(), name.size()),
    [&](char* data, size_t) {
      return simdutf::convert_latin1_to_utf8(name.data(), name.size(), data);
    });
  return text;
}

struct Shapefile {
  Shapefile(FileSystem& fs, const OpenFileInfo& file)
    : shapes{fs, file}, attributes{fs, file.path} {}

  shp::ShpFile shapes;
  shp::DbfFile attributes;
};

struct ShapefileData final : TableFunctionData {
  std::shared_ptr<const Shapefile> file;
  AttributeEncoding encoding = AttributeEncoding::Latin1;
};

std::unique_ptr<FunctionData> BindShapefile(ClientContext& context,
                                            TableFunctionBindInput& input,
                                            std::vector<LogicalType>& types,
                                            std::vector<Identifier>& names) {
  auto& fs = FileSystem::GetFileSystem(context);
  auto data = std::make_unique<ShapefileData>();
  const auto file = TableFunctionFileBindInput::GetFile(context, input);
  data->file = std::make_shared<Shapefile>(fs, file);
  data->encoding =
    EncodingOf(fs, file.path, irs::FindIn(input.named_parameters, "encoding"));

  for (const auto& field : data->file->attributes.Fields()) {
    names.emplace_back(FieldName(field, data->encoding));
    types.push_back(TypeOf(field, data->encoding));
  }
  names.emplace_back("geom");
  types.push_back(GeometryOf(fs, file.path));
  QueryResult::DeduplicateColumns(names, nullptr, "_");
  return data;
}

struct ShapefileScan final : RowScan {
  static constexpr uint32_t kRangeRows = 10 * STANDARD_VECTOR_SIZE;

  ShapefileScan(const ShapefileData& data, const TableFunctionInitInput& input)
    : RowScan{data.file->shapes.Path(), input},
      file{data.file},
      encoding{data.encoding},
      count{file->shapes.Count()} {}

  idx_t MaxThreads() const final { return count / kRangeRows + 1; }
  double Progress() const final { return Percent(next.load(), count); }
  std::unique_ptr<LocalTableFunctionState> NewReader(
    ClientContext& context) final;

  column_t ShapeColumn() const { return file->attributes.Fields().size(); }
  bool ReadsShapes() const {
    return absl::c_linear_search(Columns(), ShapeColumn());
  }

  std::shared_ptr<const Shapefile> file;
  AttributeEncoding encoding;
  uint32_t count;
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

[[noreturn]] IRS_NO_INLINE void ThrowInvalid(std::string_view what,
                                             const shp::Field& field,
                                             std::string_view value, int code) {
  THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG("invalid ", what, " \"", value,
                                          "\" in field \"", field.name, "\""));
}

[[noreturn]] IRS_NO_INLINE void ThrowOutOfRange(const shp::Field& field,
                                                std::string_view value) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("number \"", value, "\" in field \"", field.name,
                          "\" is out of range"));
}

template<typename T>
std::errc ReadNumber(std::string_view value, T& number) {
  constexpr auto kPlus = fast_float::chars_format::allow_leading_plus;
  constexpr fast_float::parse_options kSyntax{
    std::is_integral_v<T> ? kPlus : fast_float::chars_format::general | kPlus};
  const auto* end = value.data() + value.size();
  const auto parsed =
    fast_float::from_chars_advanced(value.data(), end, number, kSyntax);
  return parsed.ptr == end ? parsed.ec : std::errc::invalid_argument;
}

template<typename T>
T NumberOf(const shp::Field& field, std::string_view value) {
  T number{};
  auto failed = ReadNumber(value, number);
  if constexpr (std::is_integral_v<T>) {
    if (failed == std::errc::invalid_argument) {
      constexpr auto kLimit =
        -static_cast<double>(std::numeric_limits<T>::min());
      double real = 0;
      failed = ReadNumber(value, real);
      if (failed == std::errc{} && real != std::trunc(real)) {
        failed = std::errc::invalid_argument;
      } else if (real >= -kLimit && real < kLimit) {
        number = static_cast<T>(real);
      } else if (failed == std::errc{}) {
        failed = std::errc::result_out_of_range;
      }
    }
  }
  if (failed == std::errc::result_out_of_range) {
    ThrowOutOfRange(field, value);
  }
  if (failed != std::errc{}) {
    ThrowInvalid("number", field, value, ERRCODE_INVALID_TEXT_REPRESENTATION);
  }
  return number;
}

date_t DateOf(const shp::Field& field, std::string_view value) {
  if (value.size() != 8 || !absl::c_all_of(value, absl::ascii_isdigit)) {
    ThrowInvalid("date", field, value, ERRCODE_INVALID_DATETIME_FORMAT);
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
    ThrowInvalid("date", field, value, ERRCODE_DATETIME_FIELD_OVERFLOW);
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

class ShapefileReader final : public RowReader {
 public:
  ShapefileReader(ClientContext& context, ShapefileScan& scan)
    : RowReader{context, scan},
      _scan{scan},
      _reads_shapes{scan.ReadsShapes()} {}

  bool Claim() final {
    _row = _scan.next.fetch_add(ShapefileScan::kRangeRows,
                                std::memory_order_relaxed);
    _end = std::min<uint64_t>(_row + ShapefileScan::kRangeRows, _scan.count);
    return _row < _end;
  }

 private:
  idx_t LoadNext() final {
    _rows.clear();
    while (_rows.empty() && _row < _end) {
      Load(static_cast<uint32_t>(_row),
           static_cast<uint32_t>(
             std::min<uint64_t>(_end - _row, STANDARD_VECTOR_SIZE)));
      _row += _count;
    }
    return _rows.size();
  }

  size_t LoadRows(std::span<const int64_t> ascending,
                  std::vector<uint32_t>& existing) final {
    constexpr int64_t kNearRows = 64;
    if (ascending[0] < 0 || ascending[0] >= _scan.count) {
      return 1;
    }
    const auto first = ascending[0];
    const auto end =
      std::min<int64_t>(first + STANDARD_VECTOR_SIZE, _scan.count);
    size_t size = 1;
    while (size != ascending.size() && ascending[size] < end &&
           ascending[size] - ascending[size - 1] <= kNearRows) {
      ++size;
    }
    Load(static_cast<uint32_t>(first),
         static_cast<uint32_t>(ascending[size - 1] - first + 1));
    _rows.clear();
    size_t taken = 0;
    for (; taken != size && ascending[taken] < first + _count; ++taken) {
      const auto row = static_cast<uint32_t>(ascending[taken] - first);
      if (!IsDeleted(row)) {
        _rows.push_back(row);
        existing.push_back(static_cast<uint32_t>(taken));
      }
    }
    return taken;
  }

  void Load(uint32_t first, uint32_t count) {
    constexpr uint64_t kMostBytes = 64 << 20;
    _first = first;
    const auto& file = *_scan.file;
    if (_reads_shapes) {
      file.shapes.Locate(first, count, kMostBytes, _shapes);
      count = static_cast<uint32_t>(_shapes.records.size());
    }
    _count = count;
    _known = file.attributes.Read(first, count, _attributes);
    for (uint32_t row = 0; row != count; ++row) {
      if (!IsDeleted(row)) {
        _rows.push_back(row);
      }
    }
  }

  bool IsDeleted(uint32_t row) const {
    return row < _known && _scan.file->attributes.IsDeleted(_attributes, row);
  }

  void Decode(Vector& out, column_t column, std::span<const uint32_t> rows,
              idx_t offset) final {
    _wanted = rows;
    if (_rows.size() != _count) {
      _mapped.resize(rows.size());
      absl::c_transform(rows, _mapped.begin(),
                        [&](uint32_t row) { return _rows[row]; });
      _wanted = _mapped;
    }
    if (column == RowScan::kRowNumber) {
      auto* numbers = FlatVector::GetDataMutable<int64_t>(out);
      for (size_t at = 0; at != _wanted.size(); ++at) {
        numbers[offset + at] = int64_t{_first} + _wanted[at];
      }
    } else if (column == _scan.ShapeColumn()) {
      DecodeShapes(out, offset);
    } else {
      DecodeAttribute(out, _scan.file->attributes.Fields()[column], offset);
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
    const auto number = [&]<typename T> {
      Fill<T>(
        out, field, offset,
        [](std::string_view value) { return value[0] == '*'; },
        [&](std::string_view value) { return NumberOf<T>(field, value); });
    };
    switch (out.GetType().id()) {
      case LogicalTypeId::INTEGER:
        number.template operator()<int32_t>();
        break;
      case LogicalTypeId::BIGINT:
        number.template operator()<int64_t>();
        break;
      case LogicalTypeId::DOUBLE:
        number.template operator()<double>();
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
        Fill<string_t>(
          out, field, offset, [](std::string_view) { return false; },
          [&](std::string_view value) {
            return TextOf(field, value, _scan.encoding, out);
          });
        break;
    }
  }

  ShapefileScan& _scan;
  bool _reads_shapes;
  uint64_t _row = 0;
  uint64_t _end = 0;
  uint32_t _first = 0;
  uint32_t _count = 0;
  uint32_t _known = 0;
  std::vector<uint32_t> _rows;
  std::vector<uint32_t> _mapped;
  std::span<const uint32_t> _wanted;
  shp::ShapeBuffer _shapes;
  irs::ScratchVector<std::byte> _attributes;
};

std::unique_ptr<LocalTableFunctionState> ShapefileScan::NewReader(
  ClientContext& context) {
  return std::make_unique<ShapefileReader>(context, *this);
}

std::unique_ptr<GlobalTableFunctionState> StartShapefile(
  ClientContext&, TableFunctionInitInput& input) {
  return std::make_unique<ShapefileScan>(
    downCast<ShapefileData>(*input.bind_data), input);
}

std::unique_ptr<NodeStatistics> CountShapes(ClientContext&,
                                            const FunctionData* data) {
  const auto count = downCast<ShapefileData>(*data).file->shapes.Count();
  return std::make_unique<NodeStatistics>(count, count);
}

void ListCopyOptions(ClientContext&, CopyOptionsInput& input) {
  input.options["encoding"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_ONLY);
  TableFunctionMultiFileWrapper::ListReadOptions(input);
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
  }
  std::unreachable();
}

std::vector<Value> DescribeFile(FileSystem& fs, const OpenFileInfo& file) {
  const shp::ShpFile shapes{fs, file};
  const auto system = SystemOf(fs, file.path);
  const auto& min = shapes.Min();
  const auto& max = shapes.Max();
  return {
    Value{file.path},
    Value{NameOf(shapes.Type())},
    Value::BIGINT(shapes.Count()),
    shapes.Count() == 0
      ? Value{}
      : Value::STRUCT(irs::pg::BOX2D(), {min[0], min[1], max[0], max[1]}),
    system ? Value::INTEGER(static_cast<int32_t>(system->GetSrid())) : Value{},
  };
}

}  // namespace

TableFunction ReadShapefile::GetSingleFileFunction() {
  auto function =
    RowReaderFunction("read_single_shapefile", BindShapefile, StartShapefile);
  function.GetSignature().WithTypedKwargs("options", [](TypedKwargs& options) {
    options.Add("encoding", LogicalType::VARCHAR);
  });
  function.cardinality = CountShapes;
  return function;
}

TableFunctionMultiFileSettings ReadShapefile::GetMultiFileSettings() {
  return RowReaderSettings("Shapefile");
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
  function.copy_from_bind =
    TableFunctionMultiFileWrapper::MultiFileBindCopyFormat<ReadShapefile>;
  function.copy_from_function = *GetFunctionSet().functions[0];
  return function;
}

TableFunctionSet ShapefileMetadata::GetFunctionSet() {
  return FileMetadataFunction(
    "shapefile_metadata",
    std::make_shared<FileDescription>(
      child_list_t<LogicalType>{{"file_name", LogicalType::VARCHAR},
                                {"shape_type", LogicalType::VARCHAR},
                                {"shape_count", LogicalType::BIGINT},
                                {"bounds", irs::pg::BOX2D()},
                                {"srid", LogicalType::INTEGER}},
      DescribeFile, ".shp"));
}

}  // namespace duckdb
