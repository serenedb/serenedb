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

#include <array>
#include <cstddef>
#include <utility>

#include "fast_float/fast_float.h"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/bits/digits.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geojson_reader.hpp"
#include "iresearch/utils/geo/shape_text.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"

//----------------------------------------------------------------------------------------------------------------------
// Internals
//----------------------------------------------------------------------------------------------------------------------
namespace duckdb {
namespace {

constexpr uint32_t MIN_LINE_VERTICES = 2;
constexpr uint32_t MIN_RING_VERTICES = 4;

constexpr std::string_view SHORT_LINE = "A line needs at least 2 points";
constexpr std::string_view SHORT_RING = "A ring needs at least 4 points";
constexpr std::string_view OPEN_RING = "A ring has to end where it starts";

template<typename Load>
bool IsClosed(const char* first, const char* last, Load&& load) {
  if (memcmp(first, last, sizeof(VertexXY)) == 0) {
    return true;
  }
  return load(first) == load(last) &&
         load(first + sizeof(double)) == load(last + sizeof(double));
}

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

  std::string& GetErrorMessage() { return error_message; }

  bool HasTrailingText() const { return has_trailing_text; }

  std::string_view HexAfterSRID() {
    SkipWhitespace();
    if (TryMatch("SRID") && ReadSRID() && pos != end && *pos == '0') {
      return {pos, end};
    }
    pos = beg;
    return {};
  }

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
    for (size_t type = 1; type < irs::geo::kTypeNames.size(); type++) {
      if (TryMatch(irs::geo::kTypeNames[type])) {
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
      const auto begin = pos;
      return ReadVertices(enclosing, own_type, count) &&
             (count >= MIN_LINE_VERTICES || SetErrorAt(begin, SHORT_LINE));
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
    const auto begin = pos;
    const auto header = size;
    Reserve(sizeof(uint32_t));
    uint32_t count = 0;
    if (!ReadVertices(enclosing, own_type, count)) {
      return false;
    }
    if (count < MIN_RING_VERTICES) {
      return SetErrorAt(begin, SHORT_RING);
    }
    const auto* first = const_char_ptr_cast(blob) + header + sizeof(uint32_t);
    const auto* last = const_char_ptr_cast(blob) + size -
                       GetDimensions(own_type) * sizeof(double);
    if (!IsClosed(first, last, absl::little_endian::Load<double>)) {
      return SetErrorAt(begin, OPEN_RING);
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

  bool SetErrorAt(const char* begin, std::string_view message) {
    pos = begin;
    return SetError(message);
  }

  bool SetMismatch(const char* begin) {
    return SetErrorAt(begin, "Geometry has inconsistent Z/M dimensions");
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
  WKBParser(const string_t& wkb, BrokenShapes broken)
    : beg(wkb.GetData()), pos(beg), end(beg + wkb.GetSize()), broken(broken) {}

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
      case GeometryType::LINESTRING: {
        uint32_t count;
        return Read(count, header.is_little_endian) &&
               ParseLine(sink, header, count);
      }
      case GeometryType::POLYGON:
        return ParseRings(sink, header);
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
    if (parent.vertex_type != part.vertex_type) [[unlikely]] {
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
  bool ParseRings(SINK& sink, const WKBHeader& header) {
    uint32_t count;
    if (!Read(count, header.is_little_endian)) {
      return false;
    }
    const auto place = sink.ReserveCount();
    uint32_t rings = 0;
    for (uint32_t i = 0; i < count; i++) {
      uint32_t vertices;
      if (!Read(vertices, header.is_little_endian)) {
        return false;
      }
      if (vertices == 0) {
        continue;
      }
      if (!ParseLine(sink, header, vertices)) {
        return false;
      }
      ++rings;
    }
    sink.StoreCount(place, count, rings);
    return true;
  }

  template<typename SINK>
  bool ParseLine(SINK& sink, const WKBHeader& header, uint32_t count) {
    sink.WriteCount(count);
    const auto* vertices = pos;
    return ParseVertices(sink, header, count) &&
           (broken == BrokenShapes::KEEP ||
            CheckVertices(header, vertices, count));
  }

  bool CheckVertices(const WKBHeader& header, const char* vertices,
                     uint32_t count) {
    const auto message = [&] -> std::string_view {
      if (header.type == GeometryType::LINESTRING) {
        return count == 1 ? SHORT_LINE : std::string_view{};
      }
      if (count < MIN_RING_VERTICES) {
        return SHORT_RING;
      }
      const auto* last =
        pos - GetDimensions(header.vertex_type) * sizeof(double);
      const bool closed =
        header.is_little_endian
          ? IsClosed(vertices, last, absl::little_endian::Load<double>)
          : IsClosed(vertices, last, absl::big_endian::Load<double>);
      return closed ? std::string_view{} : OPEN_RING;
    }();
    return message.empty() ||
           SetError(message, ", starting at position ", vertices - beg);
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
  BrokenShapes broken;
  std::string error_message;
};

struct WKBMeasure {
  void WriteHeader(const WKBHeader& header) {
    size += sizeof(uint8_t) + sizeof(uint32_t);
    is_normalized &= header.is_normalized;
  }
  void WriteCount(uint32_t) { size += sizeof(uint32_t); }
  std::nullptr_t ReserveCount() {
    size += sizeof(uint32_t);
    return nullptr;
  }
  void StoreCount(std::nullptr_t, uint32_t count, uint32_t kept) {
    is_normalized &= kept == count;
  }
  void WriteVertices(const WKBHeader& header, const char*, idx_t count) {
    size += count * GetDimensions(header.vertex_type) * sizeof(double);
  }

  idx_t size = 0;
  bool is_normalized = true;
};

struct WKBNormalizer {
  void WriteHeader(const WKBHeader& header) {
    *out++ = 1;
    WriteCount(WKBTypeCode::Encode(header.type, header.vertex_type));
  }
  void WriteCount(uint32_t count) {
    absl::little_endian::Store32(out, count);
    out += sizeof(uint32_t);
  }
  char* ReserveCount() { return std::exchange(out, out + sizeof(uint32_t)); }
  void StoreCount(char* place, uint32_t, uint32_t kept) {
    absl::little_endian::Store32(place, kept);
  }
  void WriteVertices(const WKBHeader& header, const char* vertices,
                     idx_t count) {
    const auto values = count * GetDimensions(header.vertex_type);
    if (header.is_little_endian) {
      memcpy(out, vertices, values * sizeof(double));
    } else {
      for (idx_t value = 0; value != values; ++value) {
        absl::little_endian::Store64(
          out + value * sizeof(double),
          absl::big_endian::Load64(vertices + value * sizeof(double)));
      }
    }
    out += values * sizeof(double);
  }

  char* out;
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
                                    StringHeap& heap, BrokenShapes broken,
                                    std::string& error_message) {
  WKBParser parser(wkb, broken);
  WKBMeasure measure;
  if (!parser.Parse(measure)) {
    error_message = parser.GetErrorMessage();
    return false;
  }
  if (measure.is_normalized) {
    result = wkb;
    return true;
  }
  result = heap.EmptyString(measure.size);
  WKBNormalizer normalizer{.out = result.GetDataWriteable()};
  parser.Parse(normalizer);
  result.Finalize();
  return true;
}

bool TryNormalizeBinary(const string_t& wkb, string_t& result, StringHeap& heap,
                        BrokenShapes broken, std::string& error_message) {
  if (IsStoredPoint(wkb)) {
    result = wkb;
    return true;
  }
  return TryRewriteBinary(wkb, result, heap, broken, error_message);
}

bool TryParseText(const string_t& text, GeometryTextParser& parser,
                  string_t& result, StringHeap& heap) {
  const auto first = text.GetSize() > 0 ? text.GetData()[0] : '\0';
  if (first == '0') {
    return Geometry::TryFromHexBinary(text, result, heap,
                                      parser.GetErrorMessage());
  }
  if (first == '{') {
    return irs::geo::GeoJsonReader{}.ReadText(text.AsView(), heap, result,
                                              parser.GetErrorMessage());
  }
  if (const auto hex = parser.HexAfterSRID(); !hex.empty()) {
    return Geometry::TryFromHexBinary(string_t{hex}, result, heap,
                                      parser.GetErrorMessage());
  }
  return parser.Parse(result);
}

}  // namespace
}  // namespace duckdb

//----------------------------------------------------------------------------------------------------------------------
// Public interface
//----------------------------------------------------------------------------------------------------------------------
namespace duckdb {

bool Geometry::TryFromBinary(const string_t& wkb, string_t& result,
                             StringHeap& heap, BrokenShapes broken,
                             std::string& error_message) {
  if (!TryNormalizeBinary(wkb, result, heap, broken, error_message)) {
    return false;
  }
  if (result.GetData() == wkb.GetData()) {
    result = heap.CopyBlob(wkb);
  }
  return true;
}

GeometryExtent GeometryExtent::KnownAxes(GeometryModel model) const {
  const auto on_globe = [](double longitude) {
    return longitude >= irs::geo::kWestmost && longitude <= irs::geo::kEastmost;
  };
  auto known = Unknown();
  if (model == GeometryModel::SPHERE ? on_globe(x_min) && on_globe(x_max)
                                     : x_min <= x_max) {
    known.SetLongitudes(GetLongitudes());
  }
  if (y_min <= y_max) {
    known.y_min = y_min;
    known.y_max = y_max;
  }
  if (z_min <= z_max) {
    known.z_min = z_min;
    known.z_max = z_max;
  }
  if (m_min <= m_max) {
    known.m_min = m_min;
    known.m_max = m_max;
  }
  return known;
}

bool Geometry::FromBinary(const string_t& wkb, string_t& result,
                          StringHeap& heap, bool strict) {
  std::string error_message;
  if (TryFromBinary(wkb, result, heap, BrokenShapes::REJECT, error_message)) {
    return true;
  }
  if (strict) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG(error_message));
  }
  return false;
}

bool Geometry::TryFromHexBinary(const string_t& hex, string_t& result,
                                StringHeap& heap, std::string& error_message) {
  if (hex.GetSize() % 2 != 0) {
    error_message =
      "Failed to parse geometry: Hexadecimal WKB needs an even number of "
      "digits";
    return false;
  }
  auto wkb = heap.EmptyString(hex.GetSize() / 2);
  const auto digits = hex.AsView();
  const auto valid =
    irs::HexToBytes(digits, data_ptr_cast(wkb.GetDataWriteable()));
  if (valid != digits.size()) {
    const auto at = valid - valid % 2;
    error_message =
      absl::StrCat("Failed to parse geometry: '", digits.substr(at, 2),
                   "' are no hexadecimal digits of WKB at offset ", at);
    return false;
  }
  wkb.Finalize();
  if (!TryNormalizeBinary(wkb, result, heap, BrokenShapes::KEEP,
                          error_message)) {
    error_message = absl::StrCat("Failed to parse geometry: ", error_message);
    return false;
  }
  return true;
}

void Geometry::ToBinary(const Vector& source, Vector& result) {
  // We are currently using WKB internally, so just copy as-is!
  result.Reinterpret(source);
}

void Geometry::WriteExtended(const string_t& geom, uint32_t srid, char* out) {
  constexpr auto kType = sizeof(uint8_t);
  constexpr auto kHeader = kType + sizeof(uint32_t);
  const auto size = static_cast<uint32_t>(geom.GetSize());
  const auto* in = geom.GetData();
  auto* const body = out + (srid == 0 ? 0 : sizeof(uint32_t));
  memcpy(out, in, kHeader);
  memcpy(body + kHeader, in + kHeader, size - kHeader);
  WKBReader reader(in, size);
  const auto [root, vertex] = reader.ReadHeader();
  const auto code = WKBTypeCode::EncodeExtended(root, vertex);
  if (srid == 0) {
    absl::little_endian::Store32(out + kType, code);
  } else {
    absl::little_endian::Store32(out + kType,
                                 code | WKBTypeCode::EXTENDED_SRID);
    absl::little_endian::Store32(out + kHeader, srid);
  }
  if (vertex == VertexType::XY || root <= GeometryType::POLYGON) {
    return;
  }
  const size_t width = GetDimensions(vertex) * sizeof(double);
  reader.Skip(sizeof(uint32_t));
  while (!reader.IsAtEnd()) {
    const auto at = reader.GetPosition();
    const auto type = reader.ReadHeader().first;
    absl::little_endian::Store32(body + at + kType,
                                 WKBTypeCode::EncodeExtended(type, vertex));
    if (type == GeometryType::POINT) {
      reader.Skip(width);
      continue;
    }
    const auto parts = reader.Read<uint32_t>();
    if (type == GeometryType::LINESTRING) {
      reader.Skip(parts * width);
    } else if (type == GeometryType::POLYGON) {
      for (uint32_t ring = 0; ring != parts; ++ring) {
        reader.Skip(reader.Read<uint32_t>() * width);
      }
    }
  }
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
  irs::geo::BoundedText text{out};
  irs::geo::WktSink sink{text, irs::geo::WktForm::Standard,
                         NumberText::ALL_DECIMALS};
  irs::geo::BlobStream{geom, sink}.Read();
  return text.At();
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

}  // namespace duckdb
