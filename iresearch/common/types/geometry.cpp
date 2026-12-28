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

#include "iresearch/common/types/geometry.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/charconv.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include <array>

#include "fast_float/fast_float.h"
#include "iresearch/common/number_text.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/utf8_utils.hpp"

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
      throw InvalidInputException(
        "Writing beyond end of binary data at position %zu", pos - beg);
    }
    absl::little_endian::Store(pos, value);
    pos += sizeof(T);
  }

  void Write(const char* data, size_t size) {
    if (size == 0) {
      return;  // nothing to write
    }
    if (pos + size > end) {
      throw InvalidInputException(
        "Writing beyond end of binary data at position %zu", pos - beg);
    }
    memcpy(pos, data, size);
    pos += size;
  }

  void Skip(size_t size) {
    if (pos + size > end) {
      throw InvalidInputException(
        "Skipping beyond end of binary data at position %zu", pos - beg);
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
    if (!query_location.IsValid()) {
      throw InvalidInputException(error_message);
    }
    const QueryLocation error_location(query_location.Start() + (pos - beg), 0);
    throw InvalidInputException(Exception::InitializeExtraInfo(error_location),
                                error_message);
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
      throw InvalidInputException(
        "Geometry has inconsistent Z/M dimensions, starting at position %zu",
        reader.GetPosition());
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
        throw InvalidInputException(
          "Expected %s in %s but got %d", GetTypeName(GetPartType(multi_type)),
          GetTypeName(multi_type), static_cast<int>(type));
      }
      if (vertex_type != read_type) [[unlikely]] {
        throw InvalidInputException(
          "Geometry has inconsistent Z/M dimensions in %s, starting at "
          "position %zu",
          GetTypeName(multi_type), reader.GetPosition());
      }
      format_part();
    });
  }

  template<typename FORMAT>
  void FormatList(FORMAT&& format_item) {
    const auto count = reader.Read<uint32_t>();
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

  void FormatVertices() {
    const auto dimensions = GetDimensions(vertex_type);
    FormatList([&] {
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
    FormatList([&] { FormatVertices(); });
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
      return SetError("Unexpected trailing data at position %zu", pos - beg);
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
      return SetError("Unsupported byte order %d in WKB",
                      static_cast<int>(byte_order));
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
      return SetError("Unsupported geometry flag %d in WKB",
                      type_code.vertex_type_id);
    }
    header.vertex_type = type_code.GetVertexType();
    if (!type_code.HasValidType()) [[unlikely]] {
      constexpr std::string_view kFlags[] = {"", " Z", " M", " ZM"};
      return SetError(
        "WKB type '%s%s' is not supported! (type id: %u, SRID: %u)",
        GetUnsupportedTypeName(type_code.type_id),
        kFlags[type_code.vertex_type_id], code, srid);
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
      return SetError(
        "Unexpected geometry type %d in a collection of type %d at position "
        "%zu",
        static_cast<int>(part.type), static_cast<int>(parent.type), pos - beg);
    }
    if (parent.vertex_type != part.vertex_type &&
        mixed_dimensions == MixedDimensions::REJECT) [[unlikely]] {
      return SetError(
        "Geometry has inconsistent Z/M dimensions, starting at position %zu",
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
      return SetError("Skipping beyond end of binary data at position %zu",
                      pos - beg);
    }
    sink.WriteVertices(header, pos, count);
    pos += size;
    return true;
  }

  template<typename T>
  IRS_FORCE_INLINE bool Read(T& value, bool is_little_endian) {
    if (sizeof(T) > static_cast<idx_t>(end - pos)) [[unlikely]] {
      return SetError("Unexpected end of binary data at position %zu",
                      pos - beg);
    }
    value = is_little_endian ? absl::little_endian::Load<T>(pos)
                             : absl::big_endian::Load<T>(pos);
    pos += sizeof(T);
    return true;
  }

  template<typename... ARGS>
  [[gnu::noinline]] bool SetError(const char* format, ARGS... args) {
    error_message = StringUtil::Format(format, args...);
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
  if (text.GetSize() > 0 && text.GetData()[0] == '0') {
    std::string error;
    return Geometry::TryFromHexBinary(text, result, heap,
                                      MixedDimensions::REJECT, error) ||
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
    throw InvalidInputException(error_message);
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
  const auto digits = hex.GetData();
  const auto out = wkb.GetDataWriteable();
  for (idx_t i = 0; i < wkb.GetSize(); i++) {
    const auto high = digits[2 * i];
    const auto low = digits[2 * i + 1];
    if (!absl::IsHexDigit(high) || !absl::IsHexDigit(low)) {
      error_message = StringUtil::Format(
        "Invalid character in HEX WKB string: '%c%c'", high, low);
      return false;
    }
    out[i] = static_cast<char>(absl::HexDigitValue(high) << 4 |
                               absl::HexDigitValue(low));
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
      throw InvalidInputException("Unsupported vertex type %d in WKB",
                                  static_cast<int>(type));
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
        throw InvalidInputException("Unsupported geometry type %d in WKB",
                                    static_cast<int>(geom_type));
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

namespace {

constexpr idx_t kWkbHeaderSize = sizeof(uint8_t) + sizeof(uint32_t);
constexpr idx_t kMaxListLevels = 3;

consteval idx_t ListLevels(GeometryType type) {
  switch (type) {
    case GeometryType::LINESTRING:
    case GeometryType::MULTIPOINT:
      return 1;
    case GeometryType::POLYGON:
    case GeometryType::MULTILINESTRING:
      return 2;
    case GeometryType::MULTIPOLYGON:
      return 3;
    default:
      return 0;
  }
}

consteval GeometryType PartOf(GeometryType type) {
  switch (type) {
    case GeometryType::MULTIPOINT:
      return GeometryType::POINT;
    case GeometryType::MULTILINESTRING:
      return GeometryType::LINESTRING;
    case GeometryType::MULTIPOLYGON:
      return GeometryType::POLYGON;
    default:
      return GeometryType::INVALID;
  }
}

template<typename V, GeometryType TYPE>
constexpr uint32_t kWkbMeta =
  static_cast<uint32_t>(TYPE) + (V::HAS_Z ? 1000 : 0) + (V::HAS_M ? 2000 : 0);

struct ListSizes {
  template<idx_t LEVEL>
  void List(uint32_t count) {
    sizes[LEVEL] += count;
  }
  void Vertices(const_data_ptr_t, uint32_t) {}

  std::array<idx_t, kMaxListLevels> sizes{};
};

template<typename V>
struct NumberArrays {
  template<idx_t LEVEL>
  void List(uint32_t count) {
    lists[LEVEL][rows[LEVEL]++] = list_entry_t(sizes[LEVEL], count);
    sizes[LEVEL] += count;
  }
  void Vertices(const_data_ptr_t source, uint32_t count) {
    const auto to = axes;
    const auto first = vertices;
    for (idx_t i = 0; i < count; i++) {
      for (idx_t axis = 0; axis < V::WIDTH; axis++) {
        to[axis][first + i] =
          Load<double>(source + (i * V::WIDTH + axis) * sizeof(double));
      }
    }
    vertices += count;
  }

  std::array<list_entry_t*, kMaxListLevels> lists{};
  std::array<idx_t, kMaxListLevels> rows{};
  std::array<idx_t, kMaxListLevels> sizes{};
  std::array<double*, V::WIDTH> axes{};
  idx_t vertices = 0;
};

template<typename V>
class ShapeWalker {
 public:
  explicit ShapeWalker(const string_t& blob)
    : _pos(const_data_ptr_cast(blob.GetData())), _end(_pos + blob.GetSize()) {}

  template<GeometryType TYPE, typename OUT>
  bool Walk(OUT& out) {
    return Shape<TYPE, 0>(out) && _pos == _end;
  }

 private:
  template<GeometryType TYPE, idx_t LEVEL, typename OUT>
  bool Shape(OUT& out) {
    if (!Fits(1, kWkbHeaderSize) || Load<uint8_t>(_pos) != 1 ||
        Load<uint32_t>(_pos + sizeof(uint8_t)) != kWkbMeta<V, TYPE>) {
      return false;
    }
    _pos += kWkbHeaderSize;
    if constexpr (TYPE == GeometryType::POINT) {
      if (!Fits(1, sizeof(V)) || Load<V>(_pos).AllNan()) {
        return false;
      }
      Vertices(1, out);
      return true;
    } else if constexpr (TYPE == GeometryType::LINESTRING) {
      return Line<LEVEL>(out);
    } else {
      uint32_t parts;
      if (!Count(parts)) {
        return false;
      }
      out.template List<LEVEL>(parts);
      for (uint32_t part = 0; part < parts; part++) {
        if constexpr (TYPE == GeometryType::POLYGON) {
          if (!Line<LEVEL + 1>(out)) {
            return false;
          }
        } else if (!Shape<PartOf(TYPE), LEVEL + 1>(out)) {
          return false;
        }
      }
      return true;
    }
  }

  template<idx_t LEVEL, typename OUT>
  bool Line(OUT& out) {
    uint32_t count;
    if (!Count(count) || !Fits(count, sizeof(V))) {
      return false;
    }
    out.template List<LEVEL>(count);
    Vertices(count, out);
    return true;
  }

  template<typename OUT>
  void Vertices(uint32_t count, OUT& out) {
    out.Vertices(_pos, count);
    _pos += count * sizeof(V);
  }

  bool Count(uint32_t& count) {
    if (!Fits(1, sizeof(uint32_t))) {
      return false;
    }
    count = Load<uint32_t>(_pos);
    _pos += sizeof(uint32_t);
    return count != 0;
  }

  bool Fits(idx_t count, idx_t size) const {
    return count <= static_cast<idx_t>(_end - _pos) / size;
  }

  const_data_ptr_t _pos;
  const_data_ptr_t _end;
};

template<typename V, GeometryType TYPE>
bool ToNumbers(const Vector& source, Vector& target, idx_t count) {
  static constexpr auto kLevels = ListLevels(TYPE);
  const auto blobs = source.Values<string_t>();
  ListSizes sizes;
  if constexpr (kLevels != 0) {
    for (idx_t row = 0; row < count; row++) {
      const auto blob = blobs[row];
      if (blob.IsValid() &&
          !ShapeWalker<V>(blob.GetValue()).template Walk<TYPE>(sizes)) {
        return false;
      }
    }
  }
  FlatVector::SetSize(target, count);
  NumberArrays<V> numbers;
  auto* vector = &target;
  for (idx_t level = 0; level < kLevels; level++) {
    ListVector::Reserve(*vector, sizes.sizes[level]);
    ListVector::SetListSize(*vector, sizes.sizes[level]);
    numbers.lists[level] = FlatVector::GetDataMutable<list_entry_t>(*vector);
    vector = &ListVector::GetChildMutable(*vector);
  }
  auto& axes = StructVector::GetEntries(*vector);
  for (idx_t axis = 0; axis < V::WIDTH; axis++) {
    numbers.axes[axis] = FlatVector::GetDataMutable<double>(axes[axis]);
  }
  for (idx_t row = 0; row < count; row++) {
    const auto blob = blobs[row];
    if (blob.IsValid()) {
      if (!ShapeWalker<V>(blob.GetValue()).template Walk<TYPE>(numbers)) {
        return false;
      }
      continue;
    }
    FlatVector::SetNull(target, row, true);
    if constexpr (kLevels == 0) {
      numbers.vertices++;
    } else {
      numbers.template List<0>(0);
    }
  }
  return true;
}

VectorWriter<string_t> RowWriter(Vector& target, idx_t count, idx_t offset) {
  if (target.size() < offset + count) {
    FlatVector::SetSize(target, offset + count);
  }
  auto& validity = FlatVector::ValidityMutable(target);
  if (validity.CanHaveNull()) {
    for (idx_t row = offset; row < offset + count; row++) {
      validity.SetValid(row);
    }
  }
  return VectorWriter<string_t>(target, count, offset);
}

template<typename V>
class ShapeWriter {
 public:
  ShapeWriter(const Vector& source, const UnifiedVectorFormat& rows,
              idx_t levels) {
    const auto* vector = &source;
    for (idx_t level = 0; level < levels; level++) {
      _lists[level] = level == 0
                        ? UnifiedVectorFormat::GetData<list_entry_t>(rows)
                        : FlatVector::GetData<list_entry_t>(*vector);
      vector = &ListVector::GetChild(*vector);
      vector->Flatten();
    }
    const auto& axes = StructVector::GetEntries(*vector);
    for (idx_t axis = 0; axis < V::WIDTH; axis++) {
      _axes[axis] = FlatVector::GetData<double>(axes[axis]);
    }
  }

  template<GeometryType TYPE, idx_t LEVEL = 0>
  idx_t Size(idx_t at) const {
    if constexpr (TYPE == GeometryType::POINT) {
      return kWkbHeaderSize + sizeof(V);
    } else if constexpr (TYPE == GeometryType::LINESTRING) {
      return kWkbHeaderSize + LineSize(_lists[LEVEL][at]);
    } else {
      const auto parts = _lists[LEVEL][at];
      auto size = kWkbHeaderSize + sizeof(uint32_t);
      for (idx_t part = parts.offset; part < parts.offset + parts.length;
           part++) {
        if constexpr (TYPE == GeometryType::POLYGON) {
          size += LineSize(_lists[LEVEL + 1][part]);
        } else {
          size += Size<PartOf(TYPE), LEVEL + 1>(part);
        }
      }
      return size;
    }
  }

  template<GeometryType TYPE, idx_t LEVEL = 0>
  data_ptr_t Write(idx_t at, data_ptr_t out) const {
    Store<uint64_t>(uint64_t{kWkbMeta<V, TYPE>} << 8 | 1, out);
    out += kWkbHeaderSize;
    if constexpr (TYPE == GeometryType::POINT) {
      return Vertices(at, 1, out);
    } else if constexpr (TYPE == GeometryType::LINESTRING) {
      return Line(_lists[LEVEL][at], out);
    } else {
      const auto parts = _lists[LEVEL][at];
      out = Count(parts, out);
      for (idx_t part = parts.offset; part < parts.offset + parts.length;
           part++) {
        if constexpr (TYPE == GeometryType::POLYGON) {
          out = Line(_lists[LEVEL + 1][part], out);
        } else {
          out = Write<PartOf(TYPE), LEVEL + 1>(part, out);
        }
      }
      return out;
    }
  }

 private:
  static idx_t LineSize(const list_entry_t& line) {
    return sizeof(uint32_t) + line.length * sizeof(V);
  }

  static data_ptr_t Count(const list_entry_t& list, data_ptr_t out) {
    Store<uint32_t>(static_cast<uint32_t>(list.length), out);
    return out + sizeof(uint32_t);
  }

  data_ptr_t Line(const list_entry_t& line, data_ptr_t out) const {
    return Vertices(line.offset, line.length, Count(line, out));
  }

  data_ptr_t Vertices(idx_t first, idx_t count, data_ptr_t out) const {
    const auto from = _axes;
    for (idx_t i = 0; i < count; i++) {
      for (idx_t axis = 0; axis < V::WIDTH; axis++) {
        Store<double>(from[axis][first + i],
                      out + (i * V::WIDTH + axis) * sizeof(double));
      }
    }
    return out + count * sizeof(V);
  }

  std::array<const list_entry_t*, kMaxListLevels> _lists{};
  std::array<const double*, V::WIDTH> _axes{};
};

template<typename V, GeometryType TYPE>
void FromNumbers(const Vector& source, Vector& target, idx_t count,
                 idx_t offset) {
  static constexpr auto kLevels = ListLevels(TYPE);
  if constexpr (kLevels == 0) {
    source.Flatten();
  }
  UnifiedVectorFormat rows;
  source.ToUnifiedFormat(rows);
  const ShapeWriter<V> shapes(source, rows, kLevels);
  idx_t size = 0;
  for (idx_t row = 0; row < count; row++) {
    const auto at = rows.sel->get_index(row);
    if (rows.validity.RowIsValid(at)) {
      size += shapes.template Size<TYPE>(at);
    }
  }
  auto blobs = RowWriter(target, count, offset);
  auto out = blobs.GetHeap().GetAllocator().Allocate(size);
  for (idx_t row = 0; row < count; row++) {
    const auto at = rows.sel->get_index(row);
    if (!rows.validity.RowIsValid(at)) {
      blobs.WriteNull();
      continue;
    }
    const auto end = shapes.template Write<TYPE>(at, out);
    blobs.WriteStringRef(
      string_t(const_char_ptr_cast(out), static_cast<uint32_t>(end - out)));
    out = end;
  }
}

}  // namespace

template<typename V = VertexXY>
static bool ToVectorizedFormatInternal(const Vector& source, Vector& target,
                                       idx_t count, GeometryType geom_type) {
  switch (geom_type) {
    case GeometryType::POINT:
      return ToNumbers<V, GeometryType::POINT>(source, target, count);
    case GeometryType::LINESTRING:
      return ToNumbers<V, GeometryType::LINESTRING>(source, target, count);
    case GeometryType::POLYGON:
      return ToNumbers<V, GeometryType::POLYGON>(source, target, count);
    case GeometryType::MULTIPOINT:
      return ToNumbers<V, GeometryType::MULTIPOINT>(source, target, count);
    case GeometryType::MULTILINESTRING:
      return ToNumbers<V, GeometryType::MULTILINESTRING>(source, target, count);
    case GeometryType::MULTIPOLYGON:
      return ToNumbers<V, GeometryType::MULTIPOLYGON>(source, target, count);
    default:
      throw NotImplementedException("Unsupported geometry type %d",
                                    static_cast<int>(geom_type));
  }
}

template<typename V = VertexXY>
static void FromVectorizedFormatInternal(const Vector& source, Vector& target,
                                         idx_t count, GeometryType geom_type,
                                         idx_t result_offset) {
  switch (geom_type) {
    case GeometryType::POINT:
      FromNumbers<V, GeometryType::POINT>(source, target, count, result_offset);
      break;
    case GeometryType::LINESTRING:
      FromNumbers<V, GeometryType::LINESTRING>(source, target, count,
                                               result_offset);
      break;
    case GeometryType::POLYGON:
      FromNumbers<V, GeometryType::POLYGON>(source, target, count,
                                            result_offset);
      break;
    case GeometryType::MULTIPOINT:
      FromNumbers<V, GeometryType::MULTIPOINT>(source, target, count,
                                               result_offset);
      break;
    case GeometryType::MULTILINESTRING:
      FromNumbers<V, GeometryType::MULTILINESTRING>(source, target, count,
                                                    result_offset);
      break;
    case GeometryType::MULTIPOLYGON:
      FromNumbers<V, GeometryType::MULTIPOLYGON>(source, target, count,
                                                 result_offset);
      break;
    default:
      throw NotImplementedException("Unsupported geometry type %d",
                                    static_cast<int>(geom_type));
  }
}

bool Geometry::TryToVectorizedFormat(const Vector& source, Vector& target,
                                     idx_t count, GeometryType geom_type,
                                     VertexType vert_type) {
  switch (vert_type) {
    case VertexType::XY:
      return ToVectorizedFormatInternal<VertexXY>(source, target, count,
                                                  geom_type);
    case VertexType::XYZ:
      return ToVectorizedFormatInternal<VertexXYZ>(source, target, count,
                                                   geom_type);
    case VertexType::XYM:
      return ToVectorizedFormatInternal<VertexXYM>(source, target, count,
                                                   geom_type);
    case VertexType::XYZM:
      return ToVectorizedFormatInternal<VertexXYZM>(source, target, count,
                                                    geom_type);
    default:
      throw InvalidInputException("Unsupported vertex type %d",
                                  static_cast<int>(vert_type));
  }
}

void Geometry::FromVectorizedFormat(const Vector& source, Vector& target,
                                    idx_t count, GeometryType geom_type,
                                    VertexType vert_type, idx_t result_offset) {
  switch (vert_type) {
    case VertexType::XY:
      FromVectorizedFormatInternal<VertexXY>(source, target, count, geom_type,
                                             result_offset);
      break;
    case VertexType::XYZ:
      FromVectorizedFormatInternal<VertexXYZ>(source, target, count, geom_type,
                                              result_offset);
      break;
    case VertexType::XYM:
      FromVectorizedFormatInternal<VertexXYM>(source, target, count, geom_type,
                                              result_offset);
      break;
    case VertexType::XYZM:
      FromVectorizedFormatInternal<VertexXYZM>(source, target, count, geom_type,
                                               result_offset);
      break;
    default:
      throw InvalidInputException("Unsupported vertex type %d",
                                  static_cast<int>(vert_type));
  }
}

static LogicalType GetVectorizedTypeInternal(GeometryType geom_type,
                                             LogicalType vertex_type) {
  switch (geom_type) {
    case GeometryType::POINT:
      return vertex_type;
    case GeometryType::LINESTRING:
      return LogicalType::LIST(vertex_type);
    case GeometryType::POLYGON:
      return LogicalType::LIST(LogicalType::LIST(vertex_type));
    case GeometryType::MULTIPOINT:
      return LogicalType::LIST(vertex_type);
    case GeometryType::MULTILINESTRING:
      return LogicalType::LIST(LogicalType::LIST(vertex_type));
    case GeometryType::MULTIPOLYGON:
      return LogicalType::LIST(
        LogicalType::LIST(LogicalType::LIST(vertex_type)));
    case GeometryType::GEOMETRYCOLLECTION:
      throw NotImplementedException(
        "GEOMETRYCOLLECTION vectorized type not implemented");
    default:
      throw InvalidInputException("Unsupported geometry type %d",
                                  static_cast<int>(geom_type));
  }
}

LogicalType Geometry::GetVectorizedType(GeometryType geom_type,
                                        VertexType vert_type) {
  switch (vert_type) {
    case VertexType::XY: {
      auto vert = LogicalType::STRUCT(
        {{"x", LogicalType::DOUBLE}, {"y", LogicalType::DOUBLE}});
      return GetVectorizedTypeInternal(geom_type, std::move(vert));
    }
    case VertexType::XYZ: {
      auto vert = LogicalType::STRUCT({{"x", LogicalType::DOUBLE},
                                       {"y", LogicalType::DOUBLE},
                                       {"z", LogicalType::DOUBLE}});
      return GetVectorizedTypeInternal(geom_type, std::move(vert));
    }
    case VertexType::XYM: {
      auto vert = LogicalType::STRUCT({{"x", LogicalType::DOUBLE},
                                       {"y", LogicalType::DOUBLE},
                                       {"m", LogicalType::DOUBLE}});
      return GetVectorizedTypeInternal(geom_type, std::move(vert));
    }
    case VertexType::XYZM: {
      auto vert = LogicalType::STRUCT({{"x", LogicalType::DOUBLE},
                                       {"y", LogicalType::DOUBLE},
                                       {"z", LogicalType::DOUBLE},
                                       {"m", LogicalType::DOUBLE}});
      return GetVectorizedTypeInternal(geom_type, std::move(vert));
    }
    default:
      throw InvalidInputException("Unsupported vertex type %d",
                                  static_cast<int>(vert_type));
  }
}

}  // namespace duckdb
