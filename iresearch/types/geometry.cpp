////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/types/geometry.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/charconv.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include "fast_float/fast_float.h"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/bits/digits.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/vector.hpp"

//----------------------------------------------------------------------------------------------------------------------
// Internals
//----------------------------------------------------------------------------------------------------------------------
namespace duckdb {
namespace {

class FixedSizeBlobWriter {
 public:
  FixedSizeBlobWriter(char* data, uint32_t size)
    : beg(data), pos(data), end(data + size) {}

  template<typename T>
  void Write(const T& value) {
    if (pos + sizeof(T) > end) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
        ERR_MSG("Writing beyond end of binary data at position ", pos - beg));
    }
    absl::little_endian::Store(pos, value);
    pos += sizeof(T);
  }

  void Write(const char* data, size_t size) {
    if (size == 0) {
      return;  // nothing to write
    }
    if (pos + size > end) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
        ERR_MSG("Writing beyond end of binary data at position ", pos - beg));
    }
    memcpy(pos, data, size);
    pos += size;
  }

  void Skip(size_t size) {
    if (pos + size > end) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
        ERR_MSG("Skipping beyond end of binary data at position ", pos - beg));
    }
    pos += size;
  }

  size_t GetPosition() const { return static_cast<idx_t>(pos - beg); }

 private:
  const char* beg;
  char* pos;
  const char* end;
};

class TextWriter {
 public:
  explicit TextWriter(char* out_p) : out(out_p) {}
  template<size_t MAX_SIZE>
  void Write(const std::array<char, MAX_SIZE>& padded, size_t size) {
    memcpy(out, padded.data(), MAX_SIZE);
    out += size;
  }
  void Write(std::string_view str) {
    memcpy(out, str.data(), str.size());
    out += str.size();
  }
  void Write(char c) { *out++ = c; }
  void Write(double value) {
    out = NumberText::WriteFloat<NumberText::DuckDB>(value, out);
  }
  char* End() const { return out; }

 private:
  char* out;
};

constexpr std::string_view kTypeNames[] = {
  "INVALID",    "POINT",           "LINESTRING",   "POLYGON",
  "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION"};

constexpr std::string_view GetTypeName(GeometryType type) {
  return kTypeNames[static_cast<uint8_t>(type)];
}

struct GeometryTag {
  std::array<char, 23> text;
  uint8_t size;
};

constexpr auto kGeometryTags = [] {
  constexpr std::string_view kFlags[] = {" ", " Z ", " M ", " ZM "};
  std::array<std::array<GeometryTag, std::size(kFlags)>, std::size(kTypeNames)>
    tags = {};
  for (size_t type = 0; type < std::size(kTypeNames); type++) {
    for (size_t flag = 0; flag < std::size(kFlags); flag++) {
      auto& tag = tags[type][flag];
      for (const auto part : {kTypeNames[type], kFlags[flag]}) {
        for (const auto c : part) {
          tag.text[tag.size++] = c;
        }
      }
    }
  }
  return tags;
}();

constexpr GeometryType GetPartType(GeometryType multi_type) {
  return static_cast<GeometryType>(static_cast<uint8_t>(multi_type) - 3);
}

class GeometryTextParser {
 public:
  GeometryTextParser(const string_t& text, ArenaAllocator& arena,
                     std::string& error_message)
    : beg(text.GetData()),
      pos(beg),
      end(beg + text.GetSize()),
      arena(arena),
      error_message(error_message) {}

  bool Parse(string_t& result) {
    capacity = end - beg + LIST_HEADER_SIZE + sizeof(VertexXYZM);
    blob = arena.Allocate(capacity);
    SkipWhitespace();
    auto own_type = VertexType::XY;
    if (!ReadGeometry(Enclosing(), own_type) || !ReadEnd()) {
      arena.ShrinkHead(capacity);
      return false;
    }
    if (size > string_t::MAX_STRING_SIZE) [[unlikely]] {
      string_t::ThrowTooLarge(size);
    }
    result =
      StringVector::FinalizeShrinkableBuffer(arena, blob, capacity, size);
    return true;
  }

  IRS_NO_INLINE bool SetError(std::string_view message) {
    error_message = absl::StrCat("Failed to parse geometry: ", message,
                                 " at offset ", pos - beg);
    return false;
  }

  bool HasTrailingText() const { return has_trailing_text; }

  [[noreturn]] IRS_NO_INLINE void ThrowError(
    QueryLocation query_location) const {
    if (query_location.IsValid()) {
      query_location = QueryLocation(query_location.Start() + (pos - beg), 0);
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG(error_message), CURSOR_POS(query_location));
  }

 private:
  static constexpr idx_t POINT_HEADER_SIZE = sizeof(uint8_t) + sizeof(uint32_t);
  static constexpr idx_t LIST_HEADER_SIZE =
    POINT_HEADER_SIZE + sizeof(uint32_t);

  struct Enclosing {
    bool has_tag = false;
    bool takes_vertices = true;
  };

  bool ReadGeometry(Enclosing enclosing, VertexType& own_type) {
    StackDepth::Check();
    if (TryMatch("SRID") && !ReadSRID()) {
      return false;
    }
    const auto type = ReadType();
    if (type == GeometryType::INVALID) {
      return SetError("Unknown geometry type");
    }
    own_type = ReadTag();
    if (own_type != VertexType::XY) {
      if (enclosing.has_tag) {
        enclosing.takes_vertices &= own_type == *vertex_type;
      } else if (!MatchVertexType(own_type, pos)) {
        return false;
      }
      enclosing.has_tag = true;
    }
    if (type == GeometryType::POINT) {
      return ReadPoint(false, enclosing, own_type);
    }
    return ReadBody(type, enclosing, own_type);
  }

  bool ReadSRID() {
    double srid;
    return Expect('=') && (ReadNumber(srid) || SetError("Expected number")) &&
           Expect(';');
  }

  GeometryType ReadType() {
    for (size_t type = 1; type < std::size(kTypeNames); type++) {
      if (TryMatch(kTypeNames[type])) {
        return static_cast<GeometryType>(type);
      }
    }
    return GeometryType::INVALID;
  }

  VertexType ReadTag() {
    const auto has_z = TryMatch("Z");
    const auto has_m = TryMatch("M");
    return static_cast<VertexType>((has_z ? 1 : 0) | (has_m ? 2 : 0));
  }

  bool ReadPoint(bool is_part, Enclosing enclosing, VertexType& own_type) {
    const auto begin = pos;
    const auto header = size;
    Reserve(POINT_HEADER_SIZE);
    const auto has_parenthesis = TryMatch('(');
    if ((is_part || !has_parenthesis) && TryMatch("EMPTY")) {
      if (!MatchEmpty(enclosing, begin)) {
        return false;
      }
      const auto dimensions = GetDimensions(*vertex_type);
      const auto vertex = Reserve(dimensions * sizeof(double));
      for (uint32_t i = 0; i < dimensions; i++) {
        absl::little_endian::Store(vertex + i * sizeof(double),
                                   std::numeric_limits<double>::quiet_NaN());
      }
    } else if (!is_part && !has_parenthesis) {
      return Expect('(');
    } else if (!ReadFirstVertex(begin, enclosing, own_type)) {
      return false;
    }
    if (has_parenthesis && !Expect(')')) {
      return false;
    }
    WriteHeader(header, GeometryType::POINT);
    return true;
  }

  bool ReadBody(GeometryType type, Enclosing enclosing, VertexType& own_type) {
    const auto begin = pos;
    const auto header = size;
    Reserve(LIST_HEADER_SIZE);
    uint32_t count = 0;
    if (TryMatch("EMPTY") ? !MatchEmpty(enclosing, begin)
                          : !ReadItems(type, enclosing, own_type, count)) {
      return false;
    }
    WriteHeader(header, type);
    WriteCount(header + POINT_HEADER_SIZE, count);
    return true;
  }

  bool ReadItems(GeometryType type, Enclosing enclosing, VertexType& own_type,
                 uint32_t& count) {
    if (type == GeometryType::LINESTRING) {
      return ReadVertices(enclosing, own_type, count);
    }
    if (type == GeometryType::POLYGON) {
      return ReadList(count, [&] { return ReadRing(enclosing, own_type); });
    }
    const auto tag = own_type;
    return ReadList(count, [&] {
      auto part_type = tag;
      if (!ReadPart(type, enclosing, part_type)) {
        return false;
      }
      if (count == 0 && tag == VertexType::XY) {
        own_type = part_type;
        enclosing.takes_vertices &= part_type == *vertex_type;
      }
      return true;
    });
  }

  bool ReadPart(GeometryType multi_type, Enclosing enclosing,
                VertexType& own_type) {
    switch (multi_type) {
      case GeometryType::MULTIPOINT:
        return ReadPoint(true, enclosing, own_type);
      case GeometryType::GEOMETRYCOLLECTION:
        return ReadGeometry(enclosing, own_type);
      default:
        return ReadBody(GetPartType(multi_type), enclosing, own_type);
    }
  }

  bool ReadRing(Enclosing enclosing, VertexType& own_type) {
    const auto header = size;
    Reserve(sizeof(uint32_t));
    uint32_t count = 0;
    if (!ReadVertices(enclosing, own_type, count)) {
      return false;
    }
    WriteCount(header, count);
    return true;
  }

  bool ReadList(uint32_t& count, auto&& read_item) {
    if (!Expect('(')) {
      return false;
    }
    do {
      if (!read_item()) {
        return false;
      }
      count++;
    } while (TryMatch(','));
    return Expect(')');
  }

  bool ReadVertices(Enclosing enclosing, VertexType& own_type,
                    uint32_t& count) {
    const auto begin = pos;
    if (!Expect('(') || !ReadFirstVertex(begin, enclosing, own_type)) {
      return false;
    }
    const auto dimensions = GetDimensions(own_type);
    count = 1;
    while (TryMatch(',')) {
      const auto vertex = Reserve(dimensions * sizeof(double));
      for (uint32_t i = 0; i < dimensions; i++) {
        double value;
        if (!ReadNumber(value)) {
          return SetError("Expected number");
        }
        absl::little_endian::Store(vertex + i * sizeof(double), value);
      }
      count++;
    }
    return Expect(')');
  }

  bool ReadFirstVertex(const char* begin, Enclosing enclosing,
                       VertexType& own_type) {
    const auto vertex = Reserve(sizeof(VertexXYZM));
    uint32_t dimensions = 0;
    double value;
    while (dimensions < VertexXYZM::WIDTH && !IsAtVertexEnd() &&
           ReadNumber(value)) {
      absl::little_endian::Store(vertex + dimensions * sizeof(double), value);
      dimensions++;
    }
    size -= (VertexXYZM::WIDTH - dimensions) * sizeof(double);
    if (dimensions < VertexXY::WIDTH ||
        (dimensions < GetDimensions(own_type) && !IsAtVertexEnd())) {
      return SetError("Expected number");
    }
    if (own_type == VertexType::XY) {
      static constexpr VertexType kTypes[] = {VertexType::XY, VertexType::XYZ,
                                              VertexType::XYZM};
      own_type = kTypes[dimensions - VertexXY::WIDTH];
    }
    if (!enclosing.takes_vertices || dimensions != GetDimensions(own_type)) {
      return SetMismatch(begin);
    }
    return MatchVertexType(own_type, begin);
  }

  bool MatchEmpty(Enclosing enclosing, const char* begin) {
    return enclosing.has_tag || MatchVertexType(VertexType::XY, begin);
  }

  bool MatchVertexType(VertexType type, const char* begin) {
    if (!vertex_type) {
      vertex_type = type;
    }
    return *vertex_type == type || SetMismatch(begin);
  }

  bool SetMismatch(const char* begin) {
    pos = begin;
    return SetError("Geometry has inconsistent Z/M dimensions");
  }

  bool ReadNumber(double& value) {
    const auto parsed = fast_float::from_chars(pos, end, value);
    if (parsed.ec == std::errc::invalid_argument || !IsNumberEnd(parsed.ptr))
      [[unlikely]] {
      return ReadUncommonNumber(value);
    }
    pos = parsed.ptr;
    SkipWhitespace();
    return true;
  }

  IRS_NO_INLINE bool ReadUncommonNumber(double& value) {
    const auto digits = pos != end && *pos == '+' ? pos + 1 : pos;
    const auto number_end = absl::from_chars(digits, end, value).ptr;
    if (!IsNumberEnd(number_end) ||
        !absl::SimpleAtod(std::string_view(pos, number_end), &value)) {
      return false;
    }
    pos = number_end;
    SkipWhitespace();
    return true;
  }

  bool IsNumberEnd(const char* ptr) const {
    return ptr == end || !(absl::ascii_isalnum(*ptr) || *ptr == '.');
  }

  bool IsAtVertexEnd() const {
    return pos == end || *pos == ',' || *pos == ')';
  }

  bool ReadEnd() {
    has_trailing_text = pos != end;
    return !has_trailing_text || SetError("Unexpected trailing text");
  }

  bool TryMatch(char c) {
    if (pos == end || *pos != c) {
      return false;
    }
    pos++;
    SkipWhitespace();
    return true;
  }

  bool TryMatch(std::string_view word) {
    if (pos == end || absl::ascii_toupper(*pos) != word.front() ||
        !absl::StartsWithIgnoreCase(std::string_view(pos, end), word)) {
      return false;
    }
    pos += word.size();
    SkipWhitespace();
    return true;
  }

  bool Expect(char c) { return TryMatch(c) || SetUnexpected(c); }

  IRS_NO_INLINE bool SetUnexpected(char c) {
    const std::string_view expected(&c, 1);
    if (pos == end) {
      return SetError(
        absl::StrCat("Expected '", expected, "' but got end of input"));
    }
    const auto text = const_data_ptr_cast(pos);
    const auto next = irs::utf8_utils::Next(text, const_data_ptr_cast(end));
    return SetError(absl::StrCat("Expected '", expected, "' but got '",
                                 std::string_view(pos, next - text), "'"));
  }

  void SkipWhitespace() {
    while (pos != end && absl::ascii_isspace(*pos)) {
      pos++;
    }
  }

  data_ptr_t Reserve(idx_t bytes) {
    if (capacity - size < bytes) [[unlikely]] {
      Grow();
    }
    const auto reserved = blob + size;
    size += bytes;
    return reserved;
  }

  IRS_NO_INLINE void Grow() {
    const auto old_blob = blob;
    arena.ShrinkHead(capacity);
    capacity *= 2;
    blob = arena.Allocate(capacity);
    if (blob != old_blob) {
      memcpy(blob, old_blob, size);
    }
  }

  void WriteHeader(idx_t offset, GeometryType type) {
    blob[offset] = 1;
    absl::little_endian::Store(blob + offset + 1,
                               WKBTypeCode::Encode(type, *vertex_type));
  }

  void WriteCount(idx_t offset, uint32_t count) {
    absl::little_endian::Store(blob + offset, count);
  }

  const char* beg;
  const char* pos;
  const char* end;
  ArenaAllocator& arena;
  std::string& error_message;
  data_ptr_t blob = nullptr;
  idx_t size = 0;
  idx_t capacity = 0;
  std::optional<VertexType> vertex_type;
  bool has_trailing_text = false;
};

class GeometryTextFormatter {
 public:
  GeometryTextFormatter(const string_t& geom, char* out)
    : reader(geom.GetData(), static_cast<uint32_t>(geom.GetSize())),
      writer(out) {}

  char* Format() {
    FormatGeometry(true);
    return writer.End();
  }

 private:
  void FormatGeometry(bool is_root) {
    StackDepth::Check();

    const auto [type, read_type] = reader.ReadHeader();
    if (is_root) {
      vertex_type = read_type;
    } else if (vertex_type != read_type) [[unlikely]] {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
        ERR_MSG(
          "Geometry has inconsistent Z/M dimensions, starting at position ",
          reader.GetPosition()));
    }

    const auto& tag = kGeometryTags[static_cast<uint8_t>(type)]
                                   [static_cast<uint8_t>(vertex_type)];
    writer.Write(tag.text, tag.size);
    switch (type) {
      case GeometryType::POINT:
        FormatPoint<true>();
        break;
      case GeometryType::LINESTRING:
        FormatVertices();
        break;
      case GeometryType::POLYGON:
        FormatRings();
        break;
      case GeometryType::MULTIPOINT:
        FormatParts(type, [&] { FormatPoint<false>(); });
        break;
      case GeometryType::MULTILINESTRING:
        FormatParts(type, [&] { FormatVertices(); });
        break;
      case GeometryType::MULTIPOLYGON:
        FormatParts(type, [&] { FormatRings(); });
        break;
      default:
        FormatList([&] { FormatGeometry(false); });
        break;
    }
  }

  template<typename FORMAT>
  void FormatParts(GeometryType multi_type, FORMAT&& format_part) {
    FormatList([&] {
      const auto [type, read_type] = reader.ReadHeader();
      if (type != GetPartType(multi_type)) [[unlikely]] {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
          ERR_MSG("Expected ", GetTypeName(GetPartType(multi_type)), " in ",
                  GetTypeName(multi_type), " but got ",
                  static_cast<int>(type)));
      }
      if (vertex_type != read_type) [[unlikely]] {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
          ERR_MSG("Geometry has inconsistent Z/M dimensions in ",
                  GetTypeName(multi_type), ", starting at position ",
                  reader.GetPosition()));
      }
      format_part();
    });
  }

  template<typename FORMAT>
  void FormatList(FORMAT&& format_item) {
    FormatList(reader.Read<uint32_t>(), format_item);
  }

  template<typename FORMAT>
  void FormatList(uint32_t count, FORMAT&& format_item) {
    if (count == 0) {
      writer.Write("EMPTY");
      return;
    }
    writer.Write('(');
    for (uint32_t i = 0; i < count; i++) {
      if (i > 0) {
        writer.Write(", ");
      }
      format_item();
    }
    writer.Write(')');
  }

  void FormatVertices() { FormatVertices(reader.Read<uint32_t>()); }

  void FormatVertices(uint32_t count) {
    const auto dimensions = GetDimensions(vertex_type);
    FormatList(count, [&] {
      WriteVertex(reader.Reserve(dimensions * sizeof(double)), dimensions);
    });
  }

  IRS_FORCE_INLINE void WriteVertex(const char* vertex, uint32_t dimensions) {
    for (uint32_t i = 0; i < dimensions; i++) {
      if (i > 0) {
        writer.Write(' ');
      }
      writer.Write(
        absl::little_endian::Load<double>(vertex + i * sizeof(double)));
    }
  }

  void FormatRings() {
    const auto count = reader.Read<uint32_t>();
    bool has_ring = false;
    for (uint32_t i = 0; i < count; i++) {
      const auto vertices = reader.Read<uint32_t>();
      if (vertices == 0) {
        continue;
      }
      if (has_ring) {
        writer.Write(", ");
      } else {
        writer.Write('(');
        has_ring = true;
      }
      FormatVertices(vertices);
    }
    if (has_ring) {
      writer.Write(')');
    } else {
      writer.Write("EMPTY");
    }
  }

  template<bool HAS_PARENTHESES>
  void FormatPoint() {
    const auto dimensions = GetDimensions(vertex_type);
    const auto vertex = reader.Reserve(dimensions * sizeof(double));
    auto is_empty = true;
    for (uint32_t i = 0; i < dimensions; i++) {
      is_empty &= std::isnan(
        absl::little_endian::Load<double>(vertex + i * sizeof(double)));
    }
    if (is_empty) {
      writer.Write("EMPTY");
      return;
    }
    if constexpr (HAS_PARENTHESES) {
      writer.Write('(');
    }
    WriteVertex(vertex, dimensions);
    if constexpr (HAS_PARENTHESES) {
      writer.Write(')');
    }
  }

  WKBReader reader;
  TextWriter writer;
  VertexType vertex_type = VertexType::XY;
};

constexpr std::string_view GetUnsupportedTypeName(uint32_t type_id) {
  constexpr std::string_view kNames[] = {"CIRCULARSTRING",
                                         "COMPOUNDCURVE",
                                         "CURVEPOLYGON",
                                         "MULTICURVE",
                                         "MULTISURFACE",
                                         "CURVE",
                                         "SURFACE",
                                         "POLYHEDRALSURFACE",
                                         "TIN",
                                         "TRIANGLE",
                                         "CIRCLE",
                                         "GEODESICSTRING",
                                         "ELLIPTICALCURVE",
                                         "NURBSCURVE",
                                         "CLOTHOID",
                                         "SPIRALCURVE",
                                         "COMPOUNDSURFACE",
                                         "ORIENTABLESURFACE"};
  constexpr uint32_t kFirst = 8;
  constexpr uint32_t kAffinePlacement = 102;
  if (type_id >= kFirst && type_id < kFirst + std::size(kNames)) {
    return kNames[type_id - kFirst];
  }
  return type_id == kAffinePlacement ? "AFFINEPLACEMENT" : "UNKNOWN";
}

struct WKBHeader {
  GeometryType type;
  VertexType vertex_type;
  bool is_little_endian;
  bool is_normalized;
};

class WKBParser {
 public:
  WKBParser(const string_t& wkb, MixedDimensions mixed_dimensions)
    : beg(wkb.GetData()),
      pos(beg),
      end(beg + wkb.GetSize()),
      mixed_dimensions(mixed_dimensions) {}

  template<typename SINK>
  bool Parse(SINK& sink) {
    pos = beg;
    WKBHeader header;
    if (!ReadHeader(header) || !ParseBody(sink, header)) {
      return false;
    }
    if (pos != end) [[unlikely]] {
      return SetError("Unexpected trailing data at position ", pos - beg);
    }
    return true;
  }

  const std::string& GetErrorMessage() const { return error_message; }

 private:
  template<typename SINK>
  bool ParsePart(SINK& sink, const WKBHeader& parent) {
    WKBHeader header;
    return ReadHeader(header) && CheckPart(parent, header) &&
           ParseBody(sink, header);
  }

  template<typename SINK>
  IRS_FORCE_INLINE bool ParseBody(SINK& sink, const WKBHeader& header) {
    sink.WriteHeader(header);

    switch (header.type) {
      case GeometryType::POINT:
        return ParseVertices(sink, header, 1);
      case GeometryType::LINESTRING:
        return ParseVertices(sink, header);
      case GeometryType::POLYGON:
        return ParseList(sink, header,
                         [&] { return ParseVertices(sink, header); });
      case GeometryType::GEOMETRYCOLLECTION:
        StackDepth::Check();
        [[fallthrough]];
      default:
        return ParseList(sink, header, [&] { return ParsePart(sink, header); });
    }
  }

  IRS_FORCE_INLINE bool ReadHeader(WKBHeader& header) {
    uint8_t byte_order;
    if (!Read(byte_order, true)) {
      return false;
    }
    if (byte_order > 1) [[unlikely]] {
      return SetError("Unsupported byte order ", byte_order, " in WKB");
    }
    header.is_little_endian = byte_order == 1;

    uint32_t code;
    if (!Read(code, header.is_little_endian)) {
      return false;
    }
    const WKBTypeCode type_code(code);
    uint32_t srid = 0;
    if (type_code.has_srid && !Read(srid, header.is_little_endian)) {
      return false;
    }
    if (!type_code.HasValidVertexType()) [[unlikely]] {
      return SetError("Unsupported geometry flag ", type_code.vertex_type_id,
                      " in WKB");
    }
    header.vertex_type = type_code.GetVertexType();
    if (!type_code.HasValidType()) [[unlikely]] {
      constexpr std::string_view kFlags[] = {"", " Z", " M", " ZM"};
      return SetError("WKB type '", GetUnsupportedTypeName(type_code.type_id),
                      kFlags[type_code.vertex_type_id],
                      "' is not supported! (type id: ", code, ", SRID: ", srid,
                      ")");
    }
    header.type = type_code.GetType();
    header.is_normalized =
      header.is_little_endian &&
      code == WKBTypeCode::Encode(header.type, header.vertex_type);
    return true;
  }

  bool CheckPart(const WKBHeader& parent, const WKBHeader& part) {
    if (parent.type != GeometryType::GEOMETRYCOLLECTION &&
        part.type != GetPartType(parent.type)) [[unlikely]] {
      return SetError("Unexpected geometry type ", static_cast<int>(part.type),
                      " in a collection of type ",
                      static_cast<int>(parent.type), " at position ",
                      pos - beg);
    }
    if (parent.vertex_type != part.vertex_type &&
        mixed_dimensions == MixedDimensions::REJECT) [[unlikely]] {
      return SetError(
        "Geometry has inconsistent Z/M dimensions, starting at position ",
        pos - beg);
    }
    return true;
  }

  template<typename SINK, typename PARSE>
  bool ParseList(SINK& sink, const WKBHeader& header, PARSE&& parse_item) {
    uint32_t count;
    if (!Read(count, header.is_little_endian)) {
      return false;
    }
    sink.WriteCount(count);
    for (uint32_t i = 0; i < count; i++) {
      if (!parse_item()) {
        return false;
      }
    }
    return true;
  }

  template<typename SINK>
  bool ParseVertices(SINK& sink, const WKBHeader& header) {
    uint32_t count;
    if (!Read(count, header.is_little_endian)) {
      return false;
    }
    sink.WriteCount(count);
    return ParseVertices(sink, header, count);
  }

  template<typename SINK>
  bool ParseVertices(SINK& sink, const WKBHeader& header, idx_t count) {
    const auto size =
      count * GetDimensions(header.vertex_type) * sizeof(double);
    if (size > static_cast<idx_t>(end - pos)) [[unlikely]] {
      return SetError("Skipping beyond end of binary data at position ",
                      pos - beg);
    }
    sink.WriteVertices(header, pos, count);
    pos += size;
    return true;
  }

  template<typename T>
  IRS_FORCE_INLINE bool Read(T& value, bool is_little_endian) {
    if (sizeof(T) > static_cast<idx_t>(end - pos)) [[unlikely]] {
      return SetError("Unexpected end of binary data at position ", pos - beg);
    }
    value = is_little_endian ? absl::little_endian::Load<T>(pos)
                             : absl::big_endian::Load<T>(pos);
    pos += sizeof(T);
    return true;
  }

  template<typename... Parts>
  [[gnu::noinline]] bool SetError(Parts... parts) {
    error_message = absl::StrCat(parts...);
    return false;
  }

  const char* beg;
  const char* pos;
  const char* end;
  MixedDimensions mixed_dimensions;
  std::string error_message;
};

class WKBAnalyzer {
 public:
  void WriteHeader(const WKBHeader& header) {
    size += sizeof(uint8_t) + sizeof(uint32_t);
    const auto vertex_type_id = static_cast<uint8_t>(header.vertex_type);
    all_dimensions &= vertex_type_id;
    any_dimensions |= vertex_type_id;
    is_normalized &= header.is_normalized;
  }
  void WriteCount(uint32_t) { size += sizeof(uint32_t); }
  void WriteVertices(const WKBHeader&, const char*, idx_t count) {
    vertex_count += count;
  }

  bool IsNormalized() const {
    return is_normalized && all_dimensions == any_dimensions;
  }
  VertexType GetVertexType() const {
    return static_cast<VertexType>(any_dimensions);
  }
  idx_t GetSize() const {
    return size +
           vertex_count * GetDimensions(GetVertexType()) * sizeof(double);
  }

 private:
  idx_t size = 0;
  idx_t vertex_count = 0;
  uint8_t all_dimensions = static_cast<uint8_t>(VertexType::XYZM);
  uint8_t any_dimensions = static_cast<uint8_t>(VertexType::XY);
  bool is_normalized = true;
};

class WKBNormalizer {
 public:
  WKBNormalizer(string_t& blob, VertexType vertex_type)
    : writer(blob.GetDataWriteable(), static_cast<uint32_t>(blob.GetSize())),
      vertex_type(vertex_type) {}

  void WriteHeader(const WKBHeader& header) {
    writer.Write<uint8_t>(1);
    writer.Write<uint32_t>(WKBTypeCode::Encode(header.type, vertex_type));
  }
  void WriteCount(uint32_t count) { writer.Write(count); }
  void WriteVertices(const WKBHeader& header, const char* vertices,
                     idx_t count) {
    const auto read = [&] {
      const auto value = header.is_little_endian
                           ? absl::little_endian::Load<double>(vertices)
                           : absl::big_endian::Load<double>(vertices);
      vertices += sizeof(double);
      return value;
    };
    for (idx_t i = 0; i < count; i++) {
      const auto x = read();
      const auto y = read();
      const auto is_empty =
        header.type == GeometryType::POINT && std::isnan(x) && std::isnan(y);
      const auto missing =
        is_empty ? std::numeric_limits<double>::quiet_NaN() : 0.0;
      const auto z = HasZ(header.vertex_type) ? read() : missing;
      const auto m = HasM(header.vertex_type) ? read() : missing;
      writer.Write(x);
      writer.Write(y);
      if (HasZ(vertex_type)) {
        writer.Write(z);
      }
      if (HasM(vertex_type)) {
        writer.Write(m);
      }
    }
  }

 private:
  FixedSizeBlobWriter writer;
  VertexType vertex_type;
};

class NanProbe {
 public:
  template<typename VERTEX_TYPE>
  void Add(const VERTEX_TYPE& vertex) {
    sum += vertex.x + vertex.y;
    if constexpr (VERTEX_TYPE::HAS_Z) {
      sum += vertex.z;
    }
    if constexpr (VERTEX_TYPE::HAS_M) {
      sum += vertex.m;
    }
  }

  bool MayHaveNan() const { return std::isnan(sum); }

 private:
  double sum = 0;
};

bool IsStoredPoint(const string_t& wkb) {
  constexpr std::array<char, 5> kHeader = {
    1, static_cast<char>(GeometryType::POINT), 0, 0, 0};
  return wkb.GetSize() == kHeader.size() + sizeof(VertexXY) &&
         memcmp(wkb.GetData(), kHeader.data(), kHeader.size()) == 0;
}

IRS_NO_INLINE bool TryRewriteBinary(const string_t& wkb, string_t& result,
                                    StringHeap& heap,
                                    MixedDimensions mixed_dimensions,
                                    std::string& error_message) {
  WKBParser parser(wkb, mixed_dimensions);
  WKBAnalyzer analyzer;
  if (!parser.Parse(analyzer)) {
    error_message = parser.GetErrorMessage();
    return false;
  }
  if (analyzer.IsNormalized()) {
    result = wkb;
    return true;
  }
  result = heap.EmptyString(analyzer.GetSize());
  WKBNormalizer normalizer(result, analyzer.GetVertexType());
  parser.Parse(normalizer);
  result.Finalize();
  return true;
}

bool TryParseText(const string_t& text, GeometryTextParser& parser,
                  string_t& result, StringHeap& heap) {
  auto hex = text.AsView();
  if ((hex.starts_with('S') || hex.starts_with('s')) &&
      absl::StartsWithIgnoreCase(hex, "SRID=")) {
    hex.remove_prefix(std::min(hex.find(';'), hex.size() - 1) + 1);
  }
  if (hex.starts_with('0')) {
    std::string error;
    return Geometry::TryFromHexBinary(
             string_t(hex.data(), UnsafeNumericCast<uint32_t>(hex.size())),
             result, heap, MixedDimensions::REJECT, error) ||
           parser.SetError("Invalid hexadecimal WKB");
  }
  return parser.Parse(result);
}

}  // namespace
}  // namespace duckdb

//----------------------------------------------------------------------------------------------------------------------
// Public interface
//----------------------------------------------------------------------------------------------------------------------
namespace duckdb {

bool Geometry::TryNormalizeBinary(const string_t& wkb, string_t& result,
                                  StringHeap& heap,
                                  MixedDimensions mixed_dimensions,
                                  std::string& error_message) {
  if (IsStoredPoint(wkb)) {
    result = wkb;
    return true;
  }
  return TryRewriteBinary(wkb, result, heap, mixed_dimensions, error_message);
}

bool Geometry::TryFromBinary(const string_t& wkb, string_t& result,
                             StringHeap& heap, std::string& error_message) {
  if (!TryNormalizeBinary(wkb, result, heap, MixedDimensions::REJECT,
                          error_message)) {
    return false;
  }
  if (result.GetData() == wkb.GetData()) {
    result = heap.CopyBlob(wkb);
  }
  return true;
}

bool Geometry::FromBinary(const string_t& wkb, string_t& result,
                          StringHeap& heap, bool strict) {
  std::string error_message;
  if (TryFromBinary(wkb, result, heap, error_message)) {
    return true;
  }
  if (strict) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG(error_message));
  }
  return false;
}

bool Geometry::FromBinary(const Vector& source, Vector& result, idx_t count,
                          bool strict) {
  auto& heap = StringVector::GetStringHeap(result);
  auto all_ok = true;
  UnaryExecutor::Execute<string_t, string_t>(
    source, result, count, [&](const string_t& wkb) -> std::optional<string_t> {
      string_t geom;
      if (!FromBinary(wkb, geom, heap, strict)) {
        all_ok = false;
        return std::nullopt;
      }
      return geom;
    });
  return all_ok;
}

bool Geometry::TryFromHexBinary(const string_t& hex, string_t& result,
                                StringHeap& heap,
                                MixedDimensions mixed_dimensions,
                                std::string& error_message) {
  if (hex.GetSize() % 2 != 0) {
    error_message = "Invalid HEX WKB string, length must be even.";
    return false;
  }
  auto wkb = heap.EmptyString(hex.GetSize() / 2);
  const auto digits = hex.AsView();
  const auto valid =
    irs::HexToBytes(digits, data_ptr_cast(wkb.GetDataWriteable()));
  if (valid != digits.size()) {
    error_message = absl::StrCat("Invalid character in HEX WKB string: '",
                                 digits.substr(valid - valid % 2, 2), "'");
    return false;
  }
  wkb.Finalize();
  if (!TryNormalizeBinary(wkb, result, heap, mixed_dimensions, error_message)) {
    error_message =
      absl::StrCat("Could not parse HEX WKB string: ", error_message);
    return false;
  }
  return true;
}

void Geometry::ToBinary(const Vector& source, Vector& result) {
  // We are currently using WKB internally, so just copy as-is!
  result.Reinterpret(source);
}

bool Geometry::TryFromWKT(const string_t& wkt, string_t& result,
                          StringHeap& heap, std::string& error_message) {
  return GeometryTextParser(wkt, heap.GetAllocator(), error_message)
    .Parse(result);
}

bool Geometry::TryFromString(const string_t& text, string_t& result,
                             StringHeap& heap, std::string& error_message) {
  GeometryTextParser parser(text, heap.GetAllocator(), error_message);
  return TryParseText(text, parser, result, heap);
}

bool Geometry::FromString(const string_t& text, string_t& result,
                          StringHeap& heap, bool strict,
                          QueryLocation query_location) {
  std::string error_message;
  GeometryTextParser parser(text, heap.GetAllocator(), error_message);
  if (TryParseText(text, parser, result, heap)) {
    return true;
  }
  if (parser.HasTrailingText() && !strict) {
    return false;
  }
  parser.ThrowError(query_location);
}

idx_t Geometry::TextBound(const string_t& geom) {
  return 6 * geom.GetSize() + 64;
}

char* Geometry::WriteText(const string_t& geom, char* out) {
  return GeometryTextFormatter(geom, out).Format();
}

string_t Geometry::ToString(StringHeap& heap, const string_t& geom) {
  auto& allocator = heap.GetAllocator();
  const auto bound = TextBound(geom);
  const auto buffer = StringVector::AllocateShrinkableBuffer(allocator, bound);
  const auto end = WriteText(geom, char_ptr_cast(buffer));
  return StringVector::FinalizeShrinkableBuffer(
    allocator, buffer, bound, NumericCast<idx_t>(end - char_ptr_cast(buffer)));
}

std::pair<GeometryType, VertexType> Geometry::GetType(const string_t& wkb) {
  WKBReader reader(wkb.GetData(), static_cast<uint32_t>(wkb.GetSize()));
  return reader.ReadHeader();
}

template<NanOrdinate NAN_ORDINATE, typename VERTEX_TYPE>
static uint32_t ParseVerticesInternal(WKBReader& reader, GeometryExtent& extent,
                                      uint32_t vert_count, bool check_nan) {
  uint32_t count = 0;

  // Issue a single .Reserve() for all vertices, to minimize bounds checking
  // overhead
  const auto ptr =
    const_data_ptr_cast(reader.Reserve(vert_count * sizeof(VERTEX_TYPE)));
  if (NAN_ORDINATE == NanOrdinate::UNKNOWN && !check_nan) {
    auto known = extent;
    NanProbe probe;
    for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
      const auto vertex =
        Load<VERTEX_TYPE>(ptr + vert_idx * sizeof(VERTEX_TYPE));
      known.Extend<NanOrdinate::MISSING>(vertex);
      probe.Add(vertex);
    }
    if (!probe.MayHaveNan()) {
      extent = known;
      return vert_count;
    }
  }
  for (uint32_t vert_idx = 0; vert_idx < vert_count; vert_idx++) {
    const auto vertex = Load<VERTEX_TYPE>(ptr + vert_idx * sizeof(VERTEX_TYPE));
    if (check_nan && vertex.AllNan()) {
      continue;
    }

    extent.Extend<NAN_ORDINATE>(vertex);
    count++;
  }
  return count;
}

template<NanOrdinate NAN_ORDINATE>
static uint32_t ParseVertices(WKBReader& reader, GeometryExtent& extent,
                              uint32_t vert_count, VertexType type,
                              bool check_nan) {
  switch (type) {
    case VertexType::XY:
      return ParseVerticesInternal<NAN_ORDINATE, VertexXY>(
        reader, extent, vert_count, check_nan);
    case VertexType::XYZ:
      return ParseVerticesInternal<NAN_ORDINATE, VertexXYZ>(
        reader, extent, vert_count, check_nan);
    case VertexType::XYM:
      return ParseVerticesInternal<NAN_ORDINATE, VertexXYM>(
        reader, extent, vert_count, check_nan);
    case VertexType::XYZM:
      return ParseVerticesInternal<NAN_ORDINATE, VertexXYZM>(
        reader, extent, vert_count, check_nan);
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
        ERR_MSG("Unsupported vertex type ", static_cast<int>(type), " in WKB"));
  }
}

template<NanOrdinate NAN_ORDINATE>
static uint32_t ParseExtent(const string_t& wkb, GeometryExtent& extent,
                            bool& has_any_empty) {
  if (IsStoredPoint(wkb)) {
    const auto vertex = Load<VertexXY>(const_data_ptr_cast(wkb.GetData()) +
                                       wkb.GetSize() - sizeof(VertexXY));
    if (vertex.AllNan()) {
      has_any_empty = true;
      return 0;
    }
    extent.Extend<NAN_ORDINATE>(vertex);
    return 1;
  }
  WKBReader reader(wkb.GetData(), static_cast<uint32_t>(wkb.GetSize()));

  uint32_t vertex_count = 0;

  while (!reader.IsAtEnd()) {
    const auto [geom_type, vert_type] = reader.ReadHeader();

    switch (geom_type) {
      case GeometryType::POINT: {
        const auto parsed_count =
          ParseVertices<NAN_ORDINATE>(reader, extent, 1, vert_type, true);
        if (parsed_count == 0) {
          has_any_empty = true;
          continue;
        }
        vertex_count += parsed_count;
      } break;
      case GeometryType::LINESTRING: {
        const auto vert_count = reader.Read<uint32_t>();
        if (vert_count == 0) {
          has_any_empty = true;
          continue;
        }
        vertex_count += ParseVertices<NAN_ORDINATE>(reader, extent, vert_count,
                                                    vert_type, false);
      } break;
      case GeometryType::POLYGON: {
        const auto ring_count = reader.Read<uint32_t>();
        if (ring_count == 0) {
          has_any_empty = true;
          continue;
        }
        for (uint32_t ring_idx = 0; ring_idx < ring_count; ring_idx++) {
          const auto vert_count = reader.Read<uint32_t>();
          if (vert_count == 0) {
            has_any_empty = true;
            continue;
          }
          vertex_count += ParseVertices<NAN_ORDINATE>(
            reader, extent, vert_count, vert_type, false);
        }
      } break;
      case GeometryType::MULTIPOINT:
      case GeometryType::MULTILINESTRING:
      case GeometryType::MULTIPOLYGON:
      case GeometryType::GEOMETRYCOLLECTION: {
        const auto part_count = reader.Read<uint32_t>();
        if (part_count == 0) {
          has_any_empty = true;
        }
      } break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                        ERR_MSG("Unsupported geometry type ",
                                static_cast<int>(geom_type), " in WKB"));
    }
  }
  return vertex_count;
}

uint32_t Geometry::GetExtent(const string_t& wkb, GeometryExtent& extent,
                             bool& has_any_empty, NanOrdinate nan_ordinate) {
  return irs::Resolve(
    nan_ordinate, [&]<NanOrdinate NAN_ORDINATE> IRS_FORCE_INLINE {
      return ParseExtent<NAN_ORDINATE>(wkb, extent, has_any_empty);
    });
}

//----------------------------------------------------------------------------------------------------------------------
// Shredding
//----------------------------------------------------------------------------------------------------------------------

template<typename V = VertexXY>
static void ToPoints(const Vector& source_vec, Vector& target_vec,
                     idx_t row_count) {
  const auto geom_data = source_vec.Values<string_t>();
  auto vert_writer =
    FlatVector::Writer<typename V::STRUCT_TYPE>(target_vec, row_count);

  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    auto geom_entry = geom_data[row_idx];
    if (!geom_entry.IsValid()) {
      vert_writer.WriteNull();
      continue;
    }

    const auto& blob = geom_entry.GetValue();
    const auto blob_data = blob.GetData();
    const auto blob_size = blob.GetSize();

    WKBReader reader(blob_data, static_cast<uint32_t>(blob_size));

    // Skip byte order and type/meta
    reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));

    vert_writer.ForEach([&](auto& child_writer) {
      child_writer.WriteValue(reader.Read<double>());
    });
  }
}

template<typename V = VertexXY>
static void FromPoints(const Vector& source_vec, Vector& target_vec,
                       idx_t row_count, idx_t result_offset) {
  auto vert_iter = source_vec.Values<typename V::STRUCT_TYPE>();
  auto result_data =
    FlatVector::Writer<string_t>(target_vec, row_count, result_offset);
  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    const auto vert_entry = vert_iter[row_idx];
    if (!vert_entry.IsValid()) {
      result_data.WriteNull();
      continue;
    }

    // byte order + type/meta + vertex data
    const auto blob_size = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(V);
    auto& blob = result_data.WriteEmptyString(blob_size);
    const auto blob_data = blob.GetDataWriteable();

    FixedSizeBlobWriter writer(blob_data, static_cast<uint32_t>(blob_size));

    const auto meta = static_cast<uint32_t>(GeometryType::POINT) +
                      (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

    writer.Write<uint8_t>(1);      // Little-endian
    writer.Write<uint32_t>(meta);  // Type/meta

    // Write vertex data
    vert_entry.ForEach(
      [&](const auto& v) { writer.Write<double>(v.GetValueUnsafe()); });

    blob.Finalize();
  }
}

template<typename V = VertexXY>
static void ToLineStrings(const Vector& source_vec, Vector& target_vec,
                          idx_t row_count) {
  auto geom_data = source_vec.Values<string_t>();
  auto list_writer =
    FlatVector::Writer<VectorListType<typename V::STRUCT_TYPE>>(target_vec,
                                                                row_count);

  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    auto geom_entry = geom_data[row_idx];
    if (!geom_entry.IsValid()) {
      list_writer.WriteNull();
      continue;
    }

    const auto& blob = geom_entry.GetValue();
    WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));

    // Skip byte order and type/meta
    reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
    const auto vert_count = reader.Read<uint32_t>();

    for (auto& vert_writer : list_writer.WriteList(vert_count)) {
      vert_writer.ForEach([&](auto& dim_writer) {
        dim_writer.WriteValue(reader.Read<double>());
      });
    }
  }
}

template<typename V = VertexXY>
static void FromLineStrings(const Vector& source_vec, Vector& target_vec,
                            idx_t row_count, idx_t result_offset) {
  auto line_iter = source_vec.Values<VectorListType<typename V::STRUCT_TYPE>>();
  auto result_data =
    FlatVector::Writer<string_t>(target_vec, row_count, result_offset);

  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    const auto line_entry = line_iter[row_idx];
    if (!line_entry.IsValid()) {
      result_data.WriteNull();
      continue;
    }

    const auto vert_count = line_entry.GetListLength();

    // byte order + type/meta + vertex count + vertex data
    const auto blob_size = sizeof(uint8_t) + sizeof(uint32_t) +
                           sizeof(uint32_t) + vert_count * sizeof(V);
    auto& blob = result_data.WriteEmptyString(blob_size);
    FixedSizeBlobWriter writer(blob.GetDataWriteable(),
                               static_cast<uint32_t>(blob_size));

    const auto meta = static_cast<uint32_t>(GeometryType::LINESTRING) +
                      (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

    writer.Write<uint8_t>(1);
    writer.Write<uint32_t>(meta);
    writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(vert_count));

    for (const auto vert_entry : line_entry.GetChildValues()) {
      vert_entry.ForEach(
        [&](const auto& v) { writer.Write<double>(v.GetValueUnsafe()); });
    }

    blob.Finalize();
  }
}

template<typename V = VertexXY>
static void ToPolygons(const Vector& source_vec, Vector& target_vec,
                       idx_t row_count) {
  auto geom_data = source_vec.Values<string_t>();
  auto poly_writer =
    FlatVector::Writer<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>(
      target_vec, row_count);
  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    auto geom_entry = geom_data[row_idx];
    if (!geom_entry.IsValid()) {
      poly_writer.WriteNull();
      continue;
    }
    const auto& blob = geom_entry.GetValue();
    WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));
    reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
    const auto ring_count = reader.Read<uint32_t>();
    for (auto& ring_writer : poly_writer.WriteList(ring_count)) {
      const auto vert_count = reader.Read<uint32_t>();
      for (auto& vert_writer : ring_writer.WriteList(vert_count)) {
        vert_writer.ForEach([&](auto& dim_writer) {
          dim_writer.WriteValue(reader.Read<double>());
        });
      }
    }
  }
}

template<typename V = VertexXY>
static void FromPolygons(const Vector& source_vec, Vector& target_vec,
                         idx_t row_count, idx_t result_offset) {
  auto poly_iter =
    source_vec
      .Values<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>();
  auto result_data =
    FlatVector::Writer<string_t>(target_vec, row_count, result_offset);

  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    const auto poly_entry = poly_iter[row_idx];
    if (!poly_entry.IsValid()) {
      result_data.WriteNull();
      continue;
    }

    const auto ring_count = poly_entry.GetListLength();

    // byte order + type/meta + ring count
    idx_t blob_size = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
    for (const auto ring_entry : poly_entry.GetChildValues()) {
      blob_size += sizeof(uint32_t) + ring_entry.GetListLength() * sizeof(V);
    }
    auto& blob = result_data.WriteEmptyString(blob_size);
    FixedSizeBlobWriter writer(blob.GetDataWriteable(),
                               static_cast<uint32_t>(blob_size));

    const auto meta = static_cast<uint32_t>(GeometryType::POLYGON) +
                      (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

    writer.Write<uint8_t>(1);
    writer.Write<uint32_t>(meta);
    writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(ring_count));

    for (const auto ring_entry : poly_entry.GetChildValues()) {
      writer.Write<uint32_t>(
        UnsafeNumericCast<uint32_t>(ring_entry.GetListLength()));
      for (const auto vert_entry : ring_entry.GetChildValues()) {
        vert_entry.ForEach(
          [&](const auto& v) { writer.Write<double>(v.GetValueUnsafe()); });
      }
    }

    blob.Finalize();
  }
}

template<typename V = VertexXY>
static void ToMultiPoints(const Vector& source_vec, Vector& target_vec,
                          idx_t row_count) {
  auto geom_data = source_vec.Values<string_t>();
  auto mult_writer =
    FlatVector::Writer<VectorListType<typename V::STRUCT_TYPE>>(target_vec,
                                                                row_count);
  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    auto geom_value = geom_data[row_idx];
    if (!geom_value.IsValid()) {
      mult_writer.WriteNull();
      continue;
    }
    const auto& blob = geom_value.GetValue();
    WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));
    reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
    const auto part_count = reader.Read<uint32_t>();
    for (auto& vert_writer : mult_writer.WriteList(part_count)) {
      reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
      vert_writer.ForEach([&](auto& dim_writer) {
        dim_writer.WriteValue(reader.Read<double>());
      });
    }
  }
}

template<typename V = VertexXY>
static void FromMultiPoints(const Vector& source_vec, Vector& target_vec,
                            idx_t row_count, idx_t result_offset) {
  auto mult_iter = source_vec.Values<VectorListType<typename V::STRUCT_TYPE>>();
  auto result_data =
    FlatVector::Writer<string_t>(target_vec, row_count, result_offset);

  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    const auto mult_entry = mult_iter[row_idx];
    if (!mult_entry.IsValid()) {
      result_data.WriteNull();
      continue;
    }

    const auto part_count = mult_entry.GetListLength();

    // byte order + type/meta + part count + (point header + vertex) per part
    const auto blob_size =
      sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t) +
      part_count * (sizeof(uint8_t) + sizeof(uint32_t) + sizeof(V));

    auto& blob = result_data.WriteEmptyString(blob_size);
    FixedSizeBlobWriter writer(blob.GetDataWriteable(),
                               static_cast<uint32_t>(blob_size));

    const auto meta = static_cast<uint32_t>(GeometryType::MULTIPOINT) +
                      (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

    writer.Write<uint8_t>(1);
    writer.Write<uint32_t>(meta);
    writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(part_count));

    const auto point_meta = static_cast<uint32_t>(GeometryType::POINT) +
                            (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);
    for (const auto vert_entry : mult_entry.GetChildValues()) {
      writer.Write<uint8_t>(1);
      writer.Write<uint32_t>(point_meta);
      vert_entry.ForEach(
        [&](const auto& v) { writer.Write<double>(v.GetValueUnsafe()); });
    }

    blob.Finalize();
  }
}

template<typename V = VertexXY>
static void ToMultiLineStrings(const Vector& source_vec, Vector& target_vec,
                               idx_t row_count) {
  source_vec.Flatten();
  const auto geom_data = FlatVector::GetData<string_t>(source_vec);
  auto mult_writer =
    FlatVector::Writer<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>(
      target_vec, row_count);
  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    if (FlatVector::IsNull(source_vec, row_idx)) {
      mult_writer.WriteNull();
      continue;
    }
    const auto& blob = geom_data[row_idx];
    WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));
    reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
    const auto line_count = reader.Read<uint32_t>();
    for (auto& line_writer : mult_writer.WriteList(line_count)) {
      reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
      const auto vert_count = reader.Read<uint32_t>();
      for (auto& vert_writer : line_writer.WriteList(vert_count)) {
        vert_writer.ForEach([&](auto& dim_writer) {
          dim_writer.WriteValue(reader.Read<double>());
        });
      }
    }
  }
}

template<typename V = VertexXY>
static void FromMultiLineStrings(const Vector& source_vec, Vector& target_vec,
                                 idx_t row_count, idx_t result_offset) {
  auto mult_iter =
    source_vec
      .Values<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>();
  auto result_data =
    FlatVector::Writer<string_t>(target_vec, row_count, result_offset);

  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    const auto mult_entry = mult_iter[row_idx];
    if (!mult_entry.IsValid()) {
      result_data.WriteNull();
      continue;
    }

    const auto line_count = mult_entry.GetListLength();

    // byte order + type/meta + line count
    idx_t blob_size = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
    for (const auto line_entry : mult_entry.GetChildValues()) {
      // line header (byte order + type/meta + vertex count) + vertex data
      blob_size += sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t) +
                   line_entry.GetListLength() * sizeof(V);
    }

    auto& blob = result_data.WriteEmptyString(blob_size);
    FixedSizeBlobWriter writer(blob.GetDataWriteable(),
                               static_cast<uint32_t>(blob_size));

    const auto meta = static_cast<uint32_t>(GeometryType::MULTILINESTRING) +
                      (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

    writer.Write<uint8_t>(1);
    writer.Write<uint32_t>(meta);
    writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(line_count));

    const auto line_meta = static_cast<uint32_t>(GeometryType::LINESTRING) +
                           (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);
    for (const auto line_entry : mult_entry.GetChildValues()) {
      writer.Write<uint8_t>(1);
      writer.Write<uint32_t>(line_meta);
      writer.Write<uint32_t>(
        UnsafeNumericCast<uint32_t>(line_entry.GetListLength()));
      for (const auto vert_entry : line_entry.GetChildValues()) {
        vert_entry.ForEach(
          [&](const auto& v) { writer.Write<double>(v.GetValueUnsafe()); });
      }
    }

    blob.Finalize();
  }
}

template<typename V = VertexXY>
static void ToMultiPolygons(const Vector& source_vec, Vector& target_vec,
                            idx_t row_count) {
  source_vec.Flatten();
  const auto geom_data = FlatVector::GetData<string_t>(source_vec);
  auto mult_writer = FlatVector::Writer<
    VectorListType<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>>(
    target_vec, row_count);
  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    if (FlatVector::IsNull(source_vec, row_idx)) {
      mult_writer.WriteNull();
      continue;
    }
    const auto& blob = geom_data[row_idx];
    WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));
    reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
    const auto poly_count = reader.Read<uint32_t>();
    for (auto& poly_writer : mult_writer.WriteList(poly_count)) {
      reader.Skip(sizeof(uint8_t) + sizeof(uint32_t));
      const auto ring_count = reader.Read<uint32_t>();
      for (auto& ring_writer : poly_writer.WriteList(ring_count)) {
        const auto vert_count = reader.Read<uint32_t>();
        for (auto& vert_writer : ring_writer.WriteList(vert_count)) {
          vert_writer.ForEach([&](auto& dim_writer) {
            dim_writer.WriteValue(reader.Read<double>());
          });
        }
      }
    }
  }
}

template<typename V = VertexXY>
static void FromMultiPolygons(const Vector& source_vec, Vector& target_vec,
                              idx_t row_count, idx_t result_offset) {
  auto mult_iter = source_vec.Values<
    VectorListType<VectorListType<VectorListType<typename V::STRUCT_TYPE>>>>();
  auto result_data =
    FlatVector::Writer<string_t>(target_vec, row_count, result_offset);

  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    const auto mult_entry = mult_iter[row_idx];
    if (!mult_entry.IsValid()) {
      result_data.WriteNull();
      continue;
    }

    const auto poly_count = mult_entry.GetListLength();

    // byte order + type/meta + polygon count
    idx_t blob_size = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
    for (const auto poly_entry : mult_entry.GetChildValues()) {
      // polygon header (byte order + type/meta + ring count)
      blob_size += sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
      for (const auto ring_entry : poly_entry.GetChildValues()) {
        blob_size += sizeof(uint32_t) + ring_entry.GetListLength() * sizeof(V);
      }
    }

    auto& blob = result_data.WriteEmptyString(blob_size);
    FixedSizeBlobWriter writer(blob.GetDataWriteable(),
                               static_cast<uint32_t>(blob_size));

    const auto meta = static_cast<uint32_t>(GeometryType::MULTIPOLYGON) +
                      (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);
    writer.Write<uint8_t>(1);
    writer.Write<uint32_t>(meta);
    writer.Write<uint32_t>(UnsafeNumericCast<uint32_t>(poly_count));

    const auto poly_meta = static_cast<uint32_t>(GeometryType::POLYGON) +
                           (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);
    for (const auto poly_entry : mult_entry.GetChildValues()) {
      writer.Write<uint8_t>(1);
      writer.Write<uint32_t>(poly_meta);
      writer.Write<uint32_t>(
        UnsafeNumericCast<uint32_t>(poly_entry.GetListLength()));

      for (const auto ring_entry : poly_entry.GetChildValues()) {
        writer.Write<uint32_t>(
          UnsafeNumericCast<uint32_t>(ring_entry.GetListLength()));
        for (const auto vert_entry : ring_entry.GetChildValues()) {
          vert_entry.ForEach(
            [&](const auto& v) { writer.Write<double>(v.GetValueUnsafe()); });
        }
      }
    }

    blob.Finalize();
  }
}

template<typename V = VertexXY>
static void ToVectorizedFormatInternal(const Vector& source, Vector& target,
                                       idx_t count, GeometryType geom_type) {
  switch (geom_type) {
    case GeometryType::POINT:
      ToPoints<V>(source, target, count);
      break;
    case GeometryType::LINESTRING:
      ToLineStrings<V>(source, target, count);
      break;
    case GeometryType::POLYGON:
      ToPolygons<V>(source, target, count);
      break;
    case GeometryType::MULTIPOINT:
      ToMultiPoints<V>(source, target, count);
      break;
    case GeometryType::MULTILINESTRING:
      ToMultiLineStrings<V>(source, target, count);
      break;
    case GeometryType::MULTIPOLYGON:
      ToMultiPolygons<V>(source, target, count);
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Unsupported geometry type ", static_cast<int>(geom_type)));
  }
}

template<typename V = VertexXY>
static void FromVectorizedFormatInternal(const Vector& source, Vector& target,
                                         idx_t count, GeometryType geom_type,
                                         idx_t result_offset) {
  switch (geom_type) {
    case GeometryType::POINT:
      FromPoints<V>(source, target, count, result_offset);
      break;
    case GeometryType::LINESTRING:
      FromLineStrings<V>(source, target, count, result_offset);
      break;
    case GeometryType::POLYGON:
      FromPolygons<V>(source, target, count, result_offset);
      break;
    case GeometryType::MULTIPOINT:
      FromMultiPoints<V>(source, target, count, result_offset);
      break;
    case GeometryType::MULTILINESTRING:
      FromMultiLineStrings<V>(source, target, count, result_offset);
      break;
    case GeometryType::MULTIPOLYGON:
      FromMultiPolygons<V>(source, target, count, result_offset);
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Unsupported geometry type ", static_cast<int>(geom_type)));
  }
}

}  // namespace duckdb
