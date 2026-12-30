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

#pragma once

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

struct GeometryStatsData;
class StringHeap;

inline GeometryModel ModelOf(const LogicalType& type) {
  return type.id() == LogicalTypeId::GEOGRAPHY ? GeometryModel::SPHERE
                                               : GeometryModel::PLANE;
}

struct VertexXY {
  static constexpr auto TYPE = VertexType::XY;
  static constexpr auto HAS_Z = false;
  static constexpr auto HAS_M = false;
  static constexpr auto WIDTH = 2;

  double x;
  double y;

  bool AllNan() const { return std::isnan(x) && std::isnan(y); }
};

struct VertexXYZ {
  static constexpr auto TYPE = VertexType::XYZ;
  static constexpr auto HAS_Z = true;
  static constexpr auto HAS_M = false;
  static constexpr auto WIDTH = 3;

  double x;
  double y;
  double z;

  bool AllNan() const {
    return std::isnan(x) && std::isnan(y) && std::isnan(z);
  }
};
struct VertexXYM {
  static constexpr auto TYPE = VertexType::XYM;
  static constexpr auto HAS_M = true;
  static constexpr auto HAS_Z = false;
  static constexpr auto WIDTH = 3;

  double x;
  double y;
  double m;

  bool AllNan() const {
    return std::isnan(x) && std::isnan(y) && std::isnan(m);
  }
};

struct VertexXYZM {
  static constexpr auto TYPE = VertexType::XYZM;
  static constexpr auto HAS_Z = true;
  static constexpr auto HAS_M = true;
  static constexpr auto WIDTH = 4;

  double x;
  double y;
  double z;
  double m;

  bool AllNan() const {
    return std::isnan(x) && std::isnan(y) && std::isnan(z) && std::isnan(m);
  }
};

enum class NanOrdinate : uint8_t {
  UNKNOWN,
  MISSING,
};

class GeometryExtent {
 public:
  static constexpr auto UNKNOWN_MIN = -std::numeric_limits<double>::infinity();
  static constexpr auto UNKNOWN_MAX = +std::numeric_limits<double>::infinity();

  static constexpr auto EMPTY_MIN = +std::numeric_limits<double>::infinity();
  static constexpr auto EMPTY_MAX = -std::numeric_limits<double>::infinity();

  // "Unknown" extent means we don't know the bounding box.
  // Merging with an unknown extent results in an unknown extent.
  // Everything intersects with an unknown extent.
  static GeometryExtent Unknown() {
    return GeometryExtent{UNKNOWN_MIN, UNKNOWN_MIN, UNKNOWN_MIN, UNKNOWN_MIN,
                          UNKNOWN_MAX, UNKNOWN_MAX, UNKNOWN_MAX, UNKNOWN_MAX};
  }

  // "Empty" extent means the smallest possible bounding box.
  // Merging with an empty extent has no effect.
  // Nothing intersects with an empty extent.
  static GeometryExtent Empty() {
    return GeometryExtent{EMPTY_MIN, EMPTY_MIN, EMPTY_MIN, EMPTY_MIN,
                          EMPTY_MAX, EMPTY_MAX, EMPTY_MAX, EMPTY_MAX};
  }

  // Does this extent have the X axis set?
  // In other words, is the range of the x-axis not empty and not unknown?
  bool HasX() const { return std::isfinite(x_min) && std::isfinite(x_max); }
  // Does this extent have the Y axis set?
  // In other words, is the range of the y-axis not empty and not unknown?
  bool HasY() const { return std::isfinite(y_min) && std::isfinite(y_max); }
  // Does this extent have both X and Y axes set?
  // In other words, are the ranges of both the x and y axes not empty and not
  // unknown? Used to gate serialization, where a non-finite axis cannot be
  // represented.
  bool HasXY() const { return HasX() && HasY(); }
  // Can this extent be used for X/Y zonemap pruning?
  // A single finite axis is enough: an unknown axis is treated as an infinite
  // range, which intersects everything, so pruning simply degrades to the
  // finite axis.
  bool CanPruneXY() const { return HasX() || HasY(); }
  // Does this extent have any Z values set?
  // In other words, is the range of the Z-axis not empty and not unknown?
  bool HasZ() const { return std::isfinite(z_min) && std::isfinite(z_max); }
  // Does this extent have any M values set?
  // In other words, is the range of the M-axis not empty and not unknown?
  bool HasM() const { return std::isfinite(m_min) && std::isfinite(m_max); }

  bool IsEmptyXY() const {
    return !(x_min <= x_max || HasX()) || !(y_min <= y_max);
  }

  GeometryExtent KnownAxes(GeometryModel model) const;

  irs::geo::Longitudes GetLongitudes() const { return {x_min, x_max}; }
  void SetLongitudes(const irs::geo::Longitudes& longitudes) {
    x_min = longitudes.west;
    x_max = longitudes.east;
  }

  template<NanOrdinate NAN_ORDINATE = NanOrdinate::UNKNOWN, typename VERTEX>
  void Extend(const VERTEX& vertex) {
    ExtendAxis<NAN_ORDINATE>(x_min, x_max, vertex.x);
    ExtendAxis<NAN_ORDINATE>(y_min, y_max, vertex.y);
    if constexpr (VERTEX::HAS_Z) {
      ExtendAxis<NAN_ORDINATE>(z_min, z_max, vertex.z);
    }
    if constexpr (VERTEX::HAS_M) {
      ExtendAxis<NAN_ORDINATE>(m_min, m_max, vertex.m);
    }
  }

  void Merge(const GeometryExtent& other, GeometryModel model) {
    if (model == GeometryModel::SPHERE && HasX() && other.HasX()) {
      SetLongitudes(GetLongitudes().Merged(other.GetLongitudes()));
    } else {
      MergeAxis(x_min, x_max, other.x_min, other.x_max);
    }
    MergeAxis(y_min, y_max, other.y_min, other.y_max);
    MergeAxis(z_min, z_max, other.z_min, other.z_max);
    MergeAxis(m_min, m_max, other.m_min, other.m_max);
  }

  bool IntersectsXY(const GeometryExtent& other, GeometryModel model) const {
    if (y_min > other.y_max || y_max < other.y_min) {
      return false;
    }
    if (model == GeometryModel::SPHERE && HasX() && other.HasX()) {
      return GetLongitudes().Overlaps(other.GetLongitudes());
    }
    return !(x_min > other.x_max || x_max < other.x_min);
  }

  bool IntersectsXYZM(const GeometryExtent& other) const {
    return !(x_min > other.x_max || x_max < other.x_min ||
             y_min > other.y_max || y_max < other.y_min ||
             z_min > other.z_max || z_max < other.z_min ||
             m_min > other.m_max || m_max < other.m_min);
  }

  bool ContainsXY(const GeometryExtent& other, GeometryModel model) const {
    if (!(y_min <= other.y_min && y_max >= other.y_max)) {
      return false;
    }
    if (model == GeometryModel::SPHERE && HasX() && other.HasX()) {
      return GetLongitudes().Covers(other.GetLongitudes());
    }
    return x_min <= other.x_min && x_max >= other.x_max;
  }

 private:
  template<NanOrdinate NAN_ORDINATE>
  static void ExtendAxis(double& min, double& max, double ordinate) {
    if constexpr (NAN_ORDINATE == NanOrdinate::UNKNOWN) {
      if (std::isnan(ordinate)) {
        min = UNKNOWN_MIN;
        max = UNKNOWN_MAX;
        return;
      }
    }
    min = std::min(min, ordinate);
    max = std::max(max, ordinate);
  }

  static void MergeAxis(double& min, double& max, double other_min,
                        double other_max) {
    if (std::isnan(other_min) || std::isnan(other_max)) {
      min = UNKNOWN_MIN;
      max = UNKNOWN_MAX;
      return;
    }
    min = std::min(min, other_min);
    max = std::max(max, other_max);
  }

 public:
  double x_min;
  double y_min;
  double z_min;
  double m_min;

  double x_max;
  double y_max;
  double z_max;
  double m_max;
};

enum class GeometryStorageType : uint8_t {
  WKB = 1,

  // Base: 16
  POINT_XY = 17,
  LINESTRING_XY = 18,
  POLYGON_XY = 19,
  MULTIPOINT_XY = 20,
  MULTILINESTRING_XY = 21,
  MULTIPOLYGON_XY = 22,

  // Base: 32
  POINT_XYZ = 33,
  LINESTRING_XYZ = 34,
  POLYGON_XYZ = 35,
  MULTIPOINT_XYZ = 36,
  MULTILINESTRING_XYZ = 37,
  MULTIPOLYGON_XYZ = 38,

  // Base: 64
  POINT_XYM = 65,
  LINESTRING_XYM = 66,
  POLYGON_XYM = 67,
  MULTIPOINT_XYM = 68,
  MULTILINESTRING_XYM = 69,
  MULTIPOLYGON_XYM = 70,

  // Base: 96
  POINT_XYZM = 97,
  LINESTRING_XYZM = 98,
  POLYGON_XYZM = 99,
  MULTIPOINT_XYZM = 100,
  MULTILINESTRING_XYZM = 101,
  MULTIPOLYGON_XYZM = 102,
};

enum class BrokenShapes : uint8_t {
  REJECT,
  KEEP,
};

struct WKBTypeCode {
  static constexpr uint32_t EXTENDED_Z = 0x80000000;
  static constexpr uint32_t EXTENDED_M = 0x40000000;
  static constexpr uint32_t EXTENDED_SRID = 0x20000000;
  static constexpr uint32_t BASE_BITS = 0x0FFFFFFF;

  static constexpr uint32_t Encode(GeometryType type, VertexType vertex_type) {
    return static_cast<uint32_t>(type) +
           1000 * static_cast<uint32_t>(vertex_type);
  }

  static constexpr uint32_t EncodeExtended(GeometryType type,
                                           VertexType vertex_type) {
    return static_cast<uint32_t>(type) |
           (duckdb::HasZ(vertex_type) ? EXTENDED_Z : 0) |
           (duckdb::HasM(vertex_type) ? EXTENDED_M : 0);
  }

  explicit constexpr WKBTypeCode(uint32_t code)
    : type_id(code), vertex_type_id(0), has_srid(false) {
    if (code >= 1000) {
      const auto base = code & BASE_BITS;
      type_id = base % 1000;
      vertex_type_id =
        base / 1000 | (code & EXTENDED_Z ? 1 : 0) | (code & EXTENDED_M ? 2 : 0);
      has_srid = (code & EXTENDED_SRID) != 0;
    }
  }

  constexpr bool HasValidType() const { return type_id >= 1 && type_id <= 7; }
  constexpr bool HasValidVertexType() const { return vertex_type_id <= 3; }
  constexpr GeometryType GetType() const {
    return static_cast<GeometryType>(type_id);
  }
  constexpr VertexType GetVertexType() const {
    return static_cast<VertexType>(vertex_type_id);
  }

  uint32_t type_id;
  uint32_t vertex_type_id;
  bool has_srid;
};

class WKBWriter {
 public:
  template<typename T>
  void Write(const T& value) {
    auto le_value = absl::little_endian::FromHost(value);
    auto ptr = reinterpret_cast<const char*>(&le_value);
    buffer.insert(buffer.end(), ptr, ptr + sizeof(T));
  }

  template<typename T>
  struct Reserved {
    size_t offset;
    T value;
  };

  template<typename T>
  Reserved<T> Reserve() {
    auto offset = buffer.size();
    buffer.resize(buffer.size() + sizeof(T));
    return {offset, T()};
  }

  template<typename T>
  void Write(const Reserved<T>& reserved) {
    if (reserved.offset + sizeof(T) > buffer.size()) {
      throw InternalException("Write out of bounds in BinaryWriter");
    }
    absl::little_endian::Store(buffer.data() + reserved.offset, reserved.value);
  }

  void WriteHeader(GeometryType type, VertexType vertex_type) {
    Write<uint8_t>(1);
    Write<uint32_t>(WKBTypeCode::Encode(type, vertex_type));
  }

  const std::vector<char>& GetBuffer() const { return buffer; }

  void Clear() { buffer.clear(); }

 private:
  std::vector<char> buffer;
};

class WKBReader {
 public:
  WKBReader(const char* data, uint32_t size)
    : beg(data), pos(data), end(data + size) {}

  template<typename T>
  T Read() {
    if (pos + sizeof(T) > end) [[unlikely]] {
      ThrowEnd("Unexpected");
    }
    const auto value = absl::little_endian::Load<T>(pos);
    pos += sizeof(T);
    return value;
  }

  IRS_FORCE_INLINE std::pair<GeometryType, VertexType> ReadHeader() {
    const auto byte_order = Read<uint8_t>();
    const WKBTypeCode type_code(Read<uint32_t>());
    if (byte_order != 1 || !type_code.HasValidType() ||
        !type_code.HasValidVertexType()) [[unlikely]] {
      ThrowInvalidHeader(byte_order, type_code);
    }
    return {type_code.GetType(), type_code.GetVertexType()};
  }

  void Skip(size_t size) {
    if (pos + size > end) [[unlikely]] {
      ThrowEnd("Skipping beyond");
    }
    pos += size;
  }

  const char* Reserve(size_t size) {
    if (pos + size > end) [[unlikely]] {
      ThrowEnd("Reserving beyond");
    }
    auto current_pos = pos;
    pos += size;
    return current_pos;
  }

  size_t GetPosition() const { return static_cast<idx_t>(pos - beg); }

  const char* GetDataPtr() const { return pos; }

  bool IsAtEnd() const { return pos >= end; }

 private:
  [[noreturn]] IRS_NO_INLINE void ThrowEnd(const char* action) const {
    throw InvalidInputException("%s end of binary data at position %zu", action,
                                pos - beg);
  }

  [[noreturn]] IRS_NO_INLINE static void ThrowInvalidHeader(
    uint8_t byte_order, WKBTypeCode type_code) {
    if (byte_order != 1) {
      throw InvalidInputException("Unsupported byte order %d in WKB",
                                  byte_order);
    }
    if (!type_code.HasValidType()) {
      throw InvalidInputException("Unsupported geometry type %d in WKB",
                                  type_code.type_id);
    }
    throw InvalidInputException("Unsupported geometry flag %d in WKB",
                                type_code.vertex_type_id);
  }

  const char* beg;
  const char* pos;
  const char* end;
};

class Geometry {
 public:
  static bool TryFromWKT(const string_t& wkt, string_t& result,
                         StringHeap& heap, std::string& error_message);
  //! Convert from WKT or the hexadecimal form of WKB, returns false and sets
  //! error_message if the text is neither
  static bool TryFromString(const string_t& text, string_t& result,
                            StringHeap& heap, std::string& error_message);
  //! Convert from WKT or the hexadecimal form of WKB
  static bool FromString(const string_t& text, string_t& result,
                         StringHeap& heap, bool strict,
                         QueryLocation query_location);

  //! Convert to WKT
  static string_t ToString(StringHeap& heap, const string_t& geom);
  static idx_t TextBound(const string_t& geom);
  static char* WriteText(const string_t& geom, char* out);

  //! Convert from WKB
  static bool FromBinary(const string_t& wkb, string_t& result,
                         StringHeap& heap, bool strict);
  static bool TryFromBinary(const string_t& wkb, string_t& result,
                            StringHeap& heap, BrokenShapes broken,
                            std::string& error_message);
  static bool TryFromHexBinary(const string_t& hex, string_t& result,
                               StringHeap& heap, std::string& error_message);

  static void FromStoredBinary(const Vector& source, Vector& result,
                               idx_t count);
  static void FromStoredText(const Vector& source, Vector& result, idx_t count);
  static void FromStoredShapes(GeometryShape shape, Vector& source,
                               Vector& result, idx_t count);
  static void FromStoredUnion(const Vector& source, Vector& result,
                              idx_t count);
  static void FromStoredCollections(VertexType vertex, const Vector& source,
                                    Vector& result, idx_t count);

  static std::optional<GeometryModel> ModelOfEdges(std::string_view edges);
  static GeometryType TypeOfEncoding(std::string_view encoding);

  //! Convert to WKB
  static void ToBinary(const Vector& source, Vector& result);

  static bool IsExtended(const string_t& geom, uint32_t srid) {
    const auto code =
      Load<uint32_t>(const_data_ptr_cast(geom.GetPrefix())) >> 8;
    return srid == 0 &&
           code - 1 < static_cast<uint32_t>(GeometryType::GEOMETRYCOLLECTION);
  }
  static idx_t ExtendedSize(const string_t& geom, uint32_t srid) {
    return geom.GetSize() + (srid == 0 ? 0 : sizeof(uint32_t));
  }
  static void WriteExtended(const string_t& geom, uint32_t srid, char* out);

  //! Get the geometry type and vertex type from the WKB
  static std::pair<GeometryType, VertexType> GetType(const string_t& wkb);

  //! Update the bounding box, return number of vertices processed
  static uint32_t GetExtent(const string_t& wkb, GeometryExtent& extent,
                            NanOrdinate nan_ordinate = NanOrdinate::UNKNOWN) {
    bool has_any_empty = false;
    return GetExtent(wkb, extent, has_any_empty, nan_ordinate);
  }
  static uint32_t GetExtent(const string_t& wkb, GeometryExtent& extent,
                            bool& has_any_empty,
                            NanOrdinate nan_ordinate = NanOrdinate::UNKNOWN);
};

}  // namespace duckdb
