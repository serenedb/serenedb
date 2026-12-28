////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/spatial/modules/shapefile/shapefile_module.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>
#include <simdutf.h>

#include <bit>
#include <optional>
#include <span>
#include <utility>

#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/formats/shapefile.hpp"
#include "iresearch/pg/catalog/builtin_types.hpp"
#include "iresearch/spatial/geometry/geometry_local_state.hpp"
#include "iresearch/spatial/spatial_types.hpp"
#include "iresearch/spatial/util/function_builder.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {
namespace {

namespace shp = irs::shapefile;

// ######################################################################################################################
//  Shapefile Utilities
// ######################################################################################################################

enum class AttributeEncoding : uint8_t {
  UTF8,
  LATIN1,
  BLOB,
};

constexpr uint64_t kMaxShapeBytes = 64 << 20;
constexpr fast_float::parse_options kIntegerSyntax{
  fast_float::chars_format::allow_leading_plus};
constexpr fast_float::parse_options kDoubleSyntax{
  fast_float::chars_format::general |
  fast_float::chars_format::allow_leading_plus};

std::optional<AttributeEncoding> ParseEncoding(std::string_view name) {
  const auto lower = absl::AsciiStrToLower(name);
  if (lower == "utf-8") {
    return AttributeEncoding::UTF8;
  }
  if (lower == "iso-8859-1") {
    return AttributeEncoding::LATIN1;
  }
  if (lower == "blob") {
    return AttributeEncoding::BLOB;
  }
  return std::nullopt;
}

const void* Vertices(const shp::Shape& shape, uint32_t first, uint32_t count,
                     ArenaAllocator& arena) {
  if constexpr (std::endian::native == std::endian::little) {
    return shape.points + first * 2 * sizeof(double);
  } else {
    auto vertices = reinterpret_cast<double*>(
      arena.AllocateAligned(count * 2 * sizeof(double)));
    for (uint32_t i = 0; i < count; i++) {
      vertices[i * 2] = shp::PointX(shape, first + i);
      vertices[i * 2 + 1] = shp::PointY(shape, first + i);
    }
    return vertices;
  }
}

sgl::geometry* NewPart(ArenaAllocator& arena, sgl::geometry_type type) {
  return new (arena.AllocateAligned(sizeof(sgl::geometry)))
    sgl::geometry(type, false, false);
}

uint32_t PartEnd(const shp::Shape& shape, uint32_t part) {
  return part + 1 == shape.part_count ? shape.point_count
                                      : shp::PartStart(shape, part + 1);
}

[[noreturn]] void ThrowInvalidEncoding(std::string_view encoding) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid encoding \"", encoding, "\""),
    ERR_HINT("Valid encodings are \"utf-8\", \"iso-8859-1\" and \"blob\"."));
}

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

// ######################################################################################################################
//  Table Functions
// ######################################################################################################################

//======================================================================================================================
// ST_ReadSHP
//======================================================================================================================
//
// TODO: This does not handle Z and M values
//
struct ST_ReadSHP {
  //------------------------------------------------------------------------------------------------------------------
  // Bind
  //------------------------------------------------------------------------------------------------------------------
  struct ShapefileBindData final : TableFunctionData {
    std::string file_name;
    std::vector<LogicalType> attribute_types;
    uint32_t shape_count = 0;
    shp::ShapeType shape_type = shp::ShapeType::Null;
    AttributeEncoding attribute_encoding = AttributeEncoding::LATIN1;
  };

  static std::unique_ptr<FunctionData> Bind(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
    if (input.inputs[0].IsNull()) {
      throw BinderException(
        "ST_ReadSHP cannot take NULL as a file path parameter");
    }
    auto result = std::make_unique<ShapefileBindData>();
    result->file_name = StringValue::Get(input.inputs[0]);

    auto& fs = FileSystem::GetFileSystem(context);
    const shp::ShpReader shapes(fs, result->file_name);
    result->shape_count = shapes.Count();
    result->shape_type = shapes.Type();
    if (!shp::Readable(result->shape_type)) {
      shp::ThrowUnreadable(result->file_name, result->shape_type);
    }

    // A standards compliant shapefile should use ISO-8859-1 encoding for
    // attributes, but it can be overridden by a .cpg file. So check if there is
    // a .cpg file, if so use that to determine the encoding
    const auto cpg_file =
      absl::StrCat(shp::BasePath(result->file_name), ".cpg");
    if (fs.FileExists(cpg_file)) {
      auto cpg_handle = fs.OpenFile(cpg_file, FileFlags::FILE_FLAGS_READ);
      result->attribute_encoding =
        ParseEncoding(cpg_handle->ReadLine()).value_or(AttributeEncoding::BLOB);
    }
    for (auto& kv : input.named_parameters) {
      if (kv.first == "encoding") {
        const auto& encoding = StringValue::Get(kv.second);
        const auto parsed = ParseEncoding(encoding);
        if (!parsed) {
          ThrowInvalidEncoding(encoding);
        }
        result->attribute_encoding = *parsed;
      }
    }

    const shp::DbfReader attributes(fs, result->file_name);
    const auto fields = attributes.Fields();
    irs::containers::ReserveMore(names, fields.size() + 1);
    irs::containers::ReserveMore(return_types, fields.size() + 1);
    irs::containers::ReserveMore(result->attribute_types, fields.size());
    for (const auto& field : fields) {
      const auto type = [&]() -> LogicalType {
        switch (field.kind) {
          case shp::FieldKind::String:
            return result->attribute_encoding == AttributeEncoding::BLOB
                     ? LogicalType::BLOB
                     : LogicalType::VARCHAR;
          case shp::FieldKind::Integer:
            return LogicalType::INTEGER;
          case shp::FieldKind::Double:
            return field.decimals == 0 && field.width < 19
                     ? LogicalType::BIGINT
                     : LogicalType::DOUBLE;
          case shp::FieldKind::Date:
            return LogicalType::DATE;
          case shp::FieldKind::Logical:
            return LogicalType::BOOLEAN;
        }
        std::unreachable();
      }();
      names.emplace_back(field.name);
      return_types.push_back(type);
      result->attribute_types.push_back(type);
    }

    // Always return geometry last
    return_types.push_back(LogicalType::GEOMETRY());
    names.push_back("geom");

    // Deduplicate field names if necessary
    for (size_t i = 0; i < names.size(); i++) {
      idx_t count = 1;
      for (size_t j = i + 1; j < names.size(); j++) {
        if (names[i] == names[j]) {
          names[j] = Identifier(
            absl::StrCat(names[j].GetIdentifierName(), "_", count++));
        }
      }
    }

    return std::move(result);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Init Global
  //------------------------------------------------------------------------------------------------------------------
  struct ShapefileGlobalState final : GlobalTableFunctionState {
    ShapefileGlobalState(ClientContext& context,
                         const ShapefileBindData& bind_data,
                         std::vector<idx_t> column_ids_p)
      : shapes(FileSystem::GetFileSystem(context), bind_data.file_name),
        attributes(FileSystem::GetFileSystem(context), bind_data.file_name),
        arena(BufferAllocator::Get(context)),
        column_ids(std::move(column_ids_p)),
        geometry_column(bind_data.attribute_types.size()) {
      for (const auto column_id : column_ids) {
        (column_id == geometry_column ? reads_shapes : reads_attributes) = true;
      }
    }

    shp::ShpReader shapes;
    shp::DbfReader attributes;
    ArenaAllocator arena;
    std::vector<idx_t> column_ids;
    idx_t geometry_column;
    uint32_t shape_idx = 0;
    bool reads_shapes = false;
    bool reads_attributes = false;
  };

  static std::unique_ptr<GlobalTableFunctionState> InitGlobal(
    ClientContext& context, TableFunctionInitInput& input) {
    auto& bind_data = downCast<ShapefileBindData>(*input.bind_data);
    return std::make_unique<ShapefileGlobalState>(context, bind_data,
                                                  input.column_ids);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Geometry Conversion
  //------------------------------------------------------------------------------------------------------------------
  struct ConvertPoint {
    static void Convert(sgl::geometry& point, const shp::Shape& shape,
                        ArenaAllocator& arena) {
      point.set_type(sgl::geometry_type::POINT);
      point.set_vertex_array(Vertices(shape, 0, 1, arena), 1);
    }
  };

  struct ConvertLineString {
    static void Convert(sgl::geometry& line, const shp::Shape& shape,
                        ArenaAllocator& arena) {
      if (shape.part_count == 1) {
        line.set_type(sgl::geometry_type::LINESTRING);
        line.set_vertex_array(Vertices(shape, 0, shape.point_count, arena),
                              shape.point_count);
        return;
      }
      line.set_type(sgl::geometry_type::MULTI_LINESTRING);
      for (uint32_t part = 0; part < shape.part_count; part++) {
        const auto start = shp::PartStart(shape, part);
        const auto size = PartEnd(shape, part) - start;
        auto part_ptr = NewPart(arena, sgl::geometry_type::LINESTRING);
        part_ptr->set_vertex_array(Vertices(shape, start, size, arena), size);
        line.append_part(part_ptr);
      }
    }
  };

  struct ConvertPolygon {
    static bool IsOuterRing(const shp::Shape& shape, uint32_t part) {
      double area = 0;
      const auto end = PartEnd(shape, part);
      for (auto point = shp::PartStart(shape, part); point + 1 < end; point++) {
        area += shp::PointX(shape, point) * shp::PointY(shape, point + 1) -
                shp::PointX(shape, point + 1) * shp::PointY(shape, point);
      }
      return area < 0;
    }

    static sgl::geometry* NewRing(const shp::Shape& shape, uint32_t part,
                                  ArenaAllocator& arena) {
      const auto start = shp::PartStart(shape, part);
      const auto size = PartEnd(shape, part) - start;
      auto ring = NewPart(arena, sgl::geometry_type::LINESTRING);
      ring->set_vertex_array(Vertices(shape, start, size, arena), size);
      return ring;
    }

    static void Convert(sgl::geometry& poly, const shp::Shape& shape,
                        ArenaAllocator& arena) {
      auto outer = reinterpret_cast<bool*>(arena.Allocate(shape.part_count));
      uint32_t first_outer = shape.part_count;
      uint32_t outer_count = 0;
      for (uint32_t part = 0; part < shape.part_count; part++) {
        outer[part] = IsOuterRing(shape, part);
        if (outer[part]) {
          first_outer = std::min(first_outer, part);
          outer_count++;
        }
      }
      if (outer_count < 2) {
        poly.set_type(sgl::geometry_type::POLYGON);
        for (uint32_t part = 0; part < shape.part_count; part++) {
          poly.append_part(NewRing(shape, part, arena));
        }
        return;
      }
      poly.set_type(sgl::geometry_type::MULTI_POLYGON);
      sgl::geometry* polygon = nullptr;
      for (uint32_t part = first_outer; part < shape.part_count; part++) {
        if (outer[part]) {
          polygon = NewPart(arena, sgl::geometry_type::POLYGON);
          poly.append_part(polygon);
        }
        polygon->append_part(NewRing(shape, part, arena));
      }
    }
  };

  struct ConvertMultiPoint {
    static void Convert(sgl::geometry& mpoint, const shp::Shape& shape,
                        ArenaAllocator& arena) {
      mpoint.set_type(sgl::geometry_type::MULTI_POINT);
      for (uint32_t point = 0; point < shape.point_count; point++) {
        auto point_ptr = NewPart(arena, sgl::geometry_type::POINT);
        point_ptr->set_vertex_array(Vertices(shape, point, 1, arena), 1);
        mpoint.append_part(point_ptr);
      }
    }
  };

  template<typename OP>
  static void ConvertGeomLoop(Vector& result,
                              std::span<const shp::Shape> shapes,
                              ArenaAllocator& arena) {
    auto result_data = FlatVector::GetDataMutable<string_t>(result);
    for (idx_t row = 0; row < shapes.size(); row++) {
      const auto& shape = shapes[row];
      if (shape.type == shp::ShapeType::Null) {
        FlatVector::SetNull(result, row, true);
        continue;
      }
      sgl::geometry geom;
      OP::Convert(geom, shape, arena);

      result_data[row] = GeometryLocalState::Serialize(result, geom);
    }
  }

  static void ConvertGeometryVector(Vector& result,
                                    std::span<const shp::Shape> shapes,
                                    ArenaAllocator& arena,
                                    shp::ShapeType geom_type) {
    switch (geom_type) {
      case shp::ShapeType::Null:
        FlatVector::ValidityMutable(result).SetAllInvalid(shapes.size());
        break;
      case shp::ShapeType::Point:
        ConvertGeomLoop<ConvertPoint>(result, shapes, arena);
        break;
      case shp::ShapeType::PolyLine:
        ConvertGeomLoop<ConvertLineString>(result, shapes, arena);
        break;
      case shp::ShapeType::Polygon:
        ConvertGeomLoop<ConvertPolygon>(result, shapes, arena);
        break;
      case shp::ShapeType::MultiPoint:
        ConvertGeomLoop<ConvertMultiPoint>(result, shapes, arena);
        break;
      default:
        D_ASSERT(false);
    }
  }

  //------------------------------------------------------------------------------------------------------------------
  // Attribute Conversion
  //------------------------------------------------------------------------------------------------------------------

  static bool IsNullNumber(std::string_view value) {
    return value.empty() || value[0] == '*';
  }

  template<typename T>
  static T ParseNumber(std::string_view value,
                       const fast_float::parse_options& syntax) {
    T result{};
    const auto parsed = fast_float::from_chars_advanced(
      value.data(), value.data() + value.size(), result, syntax);
    return parsed.ec == std::errc{} ? result : T{};
  }

  static int64_t ParseBigInt(const shp::Field& field, std::string_view value) {
    int64_t result = 0;
    const auto parsed = fast_float::from_chars_advanced(
      value.data(), value.data() + value.size(), result, kIntegerSyntax);
    if (parsed.ptr == value.data() + value.size() ||
        (*parsed.ptr != '.' && *parsed.ptr != 'e' && *parsed.ptr != 'E')) {
      return parsed.ec == std::errc{} ? result : 0;
    }
    const auto real = ParseNumber<double>(value, kDoubleSyntax);
    if (!(real >= -0x1p63 && real < 0x1p63)) {
      ThrowOutOfRange(field.name, value);
    }
    return static_cast<int64_t>(real);
  }

  template<typename T, typename CONVERT>
  static void ConvertAttributeLoop(Vector& result, const shp::DbfReader& dbf,
                                   const shp::Field& field, uint32_t rows,
                                   uint32_t count, CONVERT&& convert) {
    auto result_data = FlatVector::GetDataMutable<T>(result);
    for (uint32_t row = 0; row < count; row++) {
      if (row >= rows) {
        FlatVector::SetNull(result, row, true);
        continue;
      }
      const auto value = dbf.Value(row, field);
      if (!convert(value, result_data[row])) {
        FlatVector::SetNull(result, row, true);
      }
    }
  }

  static void ConvertAttributeVector(Vector& result, const shp::DbfReader& dbf,
                                     const shp::Field& field, uint32_t rows,
                                     uint32_t count,
                                     AttributeEncoding attribute_encoding) {
    switch (result.GetType().id()) {
      case LogicalTypeId::BLOB:
        ConvertAttributeLoop<string_t>(
          result, dbf, field, rows, count,
          [&](std::string_view value, string_t& out) {
            if (value.empty()) {
              return false;
            }
            out =
              StringVector::AddStringOrBlob(result, value.data(), value.size());
            return true;
          });
        break;
      case LogicalTypeId::VARCHAR:
        if (attribute_encoding == AttributeEncoding::LATIN1) {
          ConvertAttributeLoop<string_t>(
            result, dbf, field, rows, count,
            [&](std::string_view value, string_t& out) {
              if (value.empty()) {
                return false;
              }
              const auto size =
                simdutf::utf8_length_from_latin1(value.data(), value.size());
              out = StringVector::EmptyString(result, size);
              simdutf::convert_latin1_to_utf8(value.data(), value.size(),
                                              out.GetDataWriteable());
              out.Finalize();
              return true;
            });
        } else {
          ConvertAttributeLoop<string_t>(
            result, dbf, field, rows, count,
            [&](std::string_view value, string_t& out) {
              if (value.empty()) {
                return false;
              }
              if (!irs::utf8_utils::IsValid(value.data(), value.size())) {
                ThrowInvalidUtf8(field.name);
              }
              out = StringVector::AddString(result, value);
              return true;
            });
        }
        break;
      case LogicalTypeId::INTEGER:
        ConvertAttributeLoop<int32_t>(result, dbf, field, rows, count,
                                      [](std::string_view value, int32_t& out) {
                                        if (IsNullNumber(value)) {
                                          return false;
                                        }
                                        out = ParseNumber<int32_t>(
                                          value, kIntegerSyntax);
                                        return true;
                                      });
        break;
      case LogicalTypeId::BIGINT:
        ConvertAttributeLoop<int64_t>(
          result, dbf, field, rows, count,
          [&](std::string_view value, int64_t& out) {
            if (IsNullNumber(value)) {
              return false;
            }
            out = ParseBigInt(field, value);
            return true;
          });
        break;
      case LogicalTypeId::DOUBLE:
        ConvertAttributeLoop<double>(result, dbf, field, rows, count,
                                     [](std::string_view value, double& out) {
                                       if (IsNullNumber(value)) {
                                         return false;
                                       }
                                       out = ParseNumber<double>(value,
                                                                 kDoubleSyntax);
                                       return true;
                                     });
        break;
      case LogicalTypeId::DATE:
        ConvertAttributeLoop<date_t>(
          result, dbf, field, rows, count,
          [&](std::string_view value, date_t& out) {
            if (value.empty() || value == "00000000") {
              return false;
            }
            if (value.size() != 8 ||
                !absl::c_all_of(value, absl::ascii_isdigit)) {
              ThrowInvalidDate(field.name, value,
                               ERRCODE_INVALID_DATETIME_FORMAT);
            }
            const auto digits = [&](size_t from, size_t to) {
              int32_t number = 0;
              for (auto i = from; i < to; i++) {
                number = number * 10 + (value[i] - '0');
              }
              return number;
            };
            const auto year = digits(0, 4);
            const auto month = digits(4, 6);
            const auto day = digits(6, 8);
            if (!Date::IsValid(year, month, day)) {
              ThrowInvalidDate(field.name, value,
                               ERRCODE_DATETIME_FIELD_OVERFLOW);
            }
            out = Date::FromDate(year, month, day);
            return true;
          });
        break;
      case LogicalTypeId::BOOLEAN:
        ConvertAttributeLoop<bool>(result, dbf, field, rows, count,
                                   [](std::string_view value, bool& out) {
                                     if (value.empty() || value[0] == '?') {
                                       return false;
                                     }
                                     out = value[0] == 'T' || value[0] == 't' ||
                                           value[0] == 'Y' || value[0] == 'y';
                                     return true;
                                   });
        break;
      default:
        D_ASSERT(false);
    }
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(ClientContext& context, TableFunctionInput& input,
                      DataChunk& output) {
    auto& bind_data = downCast<ShapefileBindData>(*input.bind_data);
    auto& gstate = downCast<ShapefileGlobalState>(*input.global_state);

    // Reset the buffer allocator
    gstate.arena.Reset();

    const auto first = gstate.shape_idx;
    auto count =
      std::min<uint32_t>(STANDARD_VECTOR_SIZE, bind_data.shape_count - first);
    std::span<const shp::Shape> shapes;
    if (gstate.reads_shapes && count > 0) {
      shapes = gstate.shapes.Read(first, count, kMaxShapeBytes);
      count = static_cast<uint32_t>(shapes.size());
    }
    const auto rows =
      gstate.reads_attributes ? gstate.attributes.Read(first, count) : 0;

    for (idx_t col_idx = 0; col_idx < output.ColumnCount(); col_idx++) {
      auto& col_vec = output.data[col_idx];
      const auto column_id = gstate.column_ids[col_idx];
      if (column_id == gstate.geometry_column) {
        ConvertGeometryVector(col_vec, shapes, gstate.arena,
                              bind_data.shape_type);
      } else {
        ConvertAttributeVector(col_vec, gstate.attributes,
                               gstate.attributes.Fields()[column_id], rows,
                               count, bind_data.attribute_encoding);
      }
    }

    gstate.shape_idx += count;
    output.SetChildCardinality(count);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Progress, Cardinality and Replacement Scans
  //------------------------------------------------------------------------------------------------------------------
  static double GetProgress(ClientContext& context,
                            const FunctionData* bind_data_p,
                            const GlobalTableFunctionState* global_state) {
    auto& gstate = downCast<ShapefileGlobalState>(*global_state);
    auto& bind_data = downCast<ShapefileBindData>(*bind_data_p);
    return static_cast<double>(gstate.shape_idx) /
           static_cast<double>(bind_data.shape_count);
  }

  static std::unique_ptr<NodeStatistics> GetCardinality(
    ClientContext& context, const FunctionData* data) {
    auto& bind_data = downCast<ShapefileBindData>(*data);
    auto result = std::make_unique<NodeStatistics>();

    // This is the maximum number of shapes in a single file
    result->has_max_cardinality = true;
    result->max_cardinality = bind_data.shape_count;

    return result;
  }

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionSignature signature;
    signature.AddParameter("file_name", LogicalType::VARCHAR)
      .WithTypedKwargs("options", [&](TypedKwargs& options) {
        options.Add("encoding", LogicalType::VARCHAR);
      });
    TableFunction read_func("ST_ReadSHP", std::move(signature), Execute, Bind,
                            InitGlobal);

    read_func.table_scan_progress = GetProgress;
    read_func.cardinality = GetCardinality;
    read_func.projection_pushdown = true;
    read_func.parallelism = TableFunctionParallelism::SEQUENTIAL;
    FunctionBuilder::RegisterTable(loader,
                                   TableFunctionSet(std::move(read_func)),
                                   "Read a Shapefile into a table");
  }
};

//======================================================================================================================
// shapefile_meta
//======================================================================================================================

struct ShapeTypeEntry {
  shp::ShapeType shp_type;
  const char* shp_name;
};

constexpr ShapeTypeEntry shape_type_map[] = {
  {shp::ShapeType::Null, "NULL"},
  {shp::ShapeType::Point, "POINT"},
  {shp::ShapeType::PolyLine, "LINESTRING"},
  {shp::ShapeType::Polygon, "POLYGON"},
  {shp::ShapeType::MultiPoint, "MULTIPOINT"},
  {shp::ShapeType::PointZ, "POINTZ"},
  {shp::ShapeType::PolyLineZ, "LINESTRINGZ"},
  {shp::ShapeType::PolygonZ, "POLYGONZ"},
  {shp::ShapeType::MultiPointZ, "MULTIPOINTZ"},
  {shp::ShapeType::PointM, "POINTM"},
  {shp::ShapeType::PolyLineM, "LINESTRINGM"},
  {shp::ShapeType::PolygonM, "POLYGONM"},
  {shp::ShapeType::MultiPointM, "MULTIPOINTM"},
  {shp::ShapeType::MultiPatch, "MULTIPATCH"},
};

struct Shapefile_Meta {
  struct ShapeFileMetaBindData final : TableFunctionData {
    std::vector<OpenFileInfo> files;
  };

  static std::unique_ptr<FunctionData> Bind(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
    auto result = std::make_unique<ShapeFileMetaBindData>();

    auto multi_file_reader = MultiFileReader::Create(input.table_function);
    auto file_list = multi_file_reader->CreateFileList(
      context, input.inputs[0], FileGlobOptions::ALLOW_EMPTY);

    for (auto& file : file_list->Files()) {
      if (absl::EndsWithIgnoreCase(file.path, ".shp")) {
        result->files.push_back(file);
      }
    }

    static const auto shape_type = [] {
      std::string_view names[std::size(shape_type_map)];
      absl::c_transform(shape_type_map, names, [](const ShapeTypeEntry& entry) {
        return entry.shp_name;
      });
      return GeoTypes::ENUM(irs::pg::kSdbShapeKind, "SHAPE_TYPE", names);
    }();
    return_types.push_back(LogicalType::VARCHAR);
    return_types.push_back(shape_type);
    return_types.push_back(GeoTypes::BOX_2D());
    return_types.push_back(LogicalType::INTEGER);
    names.push_back("name");
    names.push_back("shape_type");
    names.push_back("bounds");
    names.push_back("count");
    return std::move(result);
  }

  struct ShapeFileMetaGlobalState final : GlobalTableFunctionState {
    idx_t current_file_idx = 0;
  };

  static std::unique_ptr<GlobalTableFunctionState> InitGlobal(
    ClientContext& context, TableFunctionInitInput& input) {
    return std::make_unique<ShapeFileMetaGlobalState>();
  }

  static void Execute(ClientContext& context, TableFunctionInput& input,
                      DataChunk& output) {
    auto& bind_data = downCast<ShapeFileMetaBindData>(*input.bind_data);
    auto& state = downCast<ShapeFileMetaGlobalState>(*input.global_state);
    auto& fs = FileSystem::GetFileSystem(context);

    auto& file_name_vector = output.data[0];
    auto file_name_data =
      FlatVector::GetDataMutable<string_t>(file_name_vector);
    auto& shape_type_vector = output.data[1];
    auto shape_type_data =
      FlatVector::GetDataMutable<uint8_t>(shape_type_vector);
    auto& bounds_vector = output.data[2];
    auto& bounds_vector_children = StructVector::GetEntries(bounds_vector);
    auto minx_data =
      FlatVector::GetDataMutable<double>(bounds_vector_children[0]);
    auto miny_data =
      FlatVector::GetDataMutable<double>(bounds_vector_children[1]);
    auto maxx_data =
      FlatVector::GetDataMutable<double>(bounds_vector_children[2]);
    auto maxy_data =
      FlatVector::GetDataMutable<double>(bounds_vector_children[3]);
    auto& record_count_vector = output.data[3];
    auto record_count_data =
      FlatVector::GetDataMutable<int32_t>(record_count_vector);

    auto output_count = std::min<idx_t>(
      STANDARD_VECTOR_SIZE, bind_data.files.size() - state.current_file_idx);

    for (idx_t out_idx = 0; out_idx < output_count; out_idx++) {
      auto& file = bind_data.files[state.current_file_idx + out_idx];
      const shp::ShpReader shapes(fs, file.path);

      file_name_data[out_idx] =
        StringVector::AddString(file_name_vector, file.path);
      shape_type_data[out_idx] = 0;
      for (size_t shape_type_idx = 0;
           shape_type_idx < sizeof(shape_type_map) / sizeof(ShapeTypeEntry);
           shape_type_idx++) {
        if (shape_type_map[shape_type_idx].shp_type == shapes.Type()) {
          shape_type_data[out_idx] = shape_type_idx;
          break;
        }
      }
      minx_data[out_idx] = shapes.Min()[0];
      miny_data[out_idx] = shapes.Min()[1];
      maxx_data[out_idx] = shapes.Max()[0];
      maxy_data[out_idx] = shapes.Max()[1];
      record_count_data[out_idx] = static_cast<int32_t>(shapes.Count());
    }

    state.current_file_idx += output_count;
    FlatVector::SetSize(bounds_vector_children[0], count_t(output_count));
    FlatVector::SetSize(bounds_vector_children[1], count_t(output_count));
    FlatVector::SetSize(bounds_vector_children[2], count_t(output_count));
    FlatVector::SetSize(bounds_vector_children[3], count_t(output_count));
    output.SetChildCardinality(output_count);
  }

  static double GetProgress(ClientContext& context,
                            const FunctionData* bind_data_p,
                            const GlobalTableFunctionState* gstate) {
    auto& state = downCast<ShapeFileMetaGlobalState>(*gstate);
    auto& bind_data = downCast<ShapeFileMetaBindData>(*bind_data_p);
    return static_cast<double>(state.current_file_idx) /
           static_cast<double>(bind_data.files.size());
  }

  static std::unique_ptr<NodeStatistics> GetCardinality(
    ClientContext& context, const FunctionData* bind_data_p) {
    auto& bind_data = downCast<ShapeFileMetaBindData>(*bind_data_p);
    auto result = std::make_unique<NodeStatistics>();
    result->has_max_cardinality = true;
    result->max_cardinality = bind_data.files.size();
    result->has_estimated_cardinality = true;
    result->estimated_cardinality = bind_data.files.size();
    return result;
  }

  static void Register(BuiltinFunctions& loader) {
    TableFunction meta_func(
      "shapefile_meta",
      FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
      Execute, Bind, InitGlobal);
    meta_func.table_scan_progress = GetProgress;
    meta_func.cardinality = GetCardinality;
    loader.AddFunction(MultiFileReader::CreateFunctionSet(meta_func));
  }
};

}  // namespace

// ######################################################################################################################
//  Module Registration
// ######################################################################################################################

void RegisterShapefileModule(BuiltinFunctions& loader) {
  ST_ReadSHP::Register(loader);
  Shapefile_Meta::Register(loader);
}

}  // namespace duckdb
