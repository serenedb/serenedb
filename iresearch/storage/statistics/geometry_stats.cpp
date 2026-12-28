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

#include "iresearch/storage/statistics/geometry_stats.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/geo/sphere.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"

namespace duckdb {

std::vector<std::string> GeometryTypeSet::ToString(bool snake_case) const {
  std::vector<std::string> result;
  for (auto d = 0; d < VERT_TYPES; d++) {
    for (auto i = 0; i < PART_TYPES; i++) {
      if (sets[d] & (1 << i)) {
        const auto part_name = [&]() -> std::string_view {
          switch (i) {
            case 1:
              return snake_case ? "point" : "Point";
            case 2:
              return snake_case ? "linestring" : "LineString";
            case 3:
              return snake_case ? "polygon" : "Polygon";
            case 4:
              return snake_case ? "multipoint" : "MultiPoint";
            case 5:
              return snake_case ? "multilinestring" : "MultiLineString";
            case 6:
              return snake_case ? "multipolygon" : "MultiPolygon";
            case 7:
              return snake_case ? "geometrycollection" : "GeometryCollection";
            default:
              return snake_case ? "unknown" : "Unknown";
          }
        }();
        const auto vertex_suffix = [&]() -> std::string_view {
          switch (d) {
            case 1:
              return snake_case ? "_z" : " Z";
            case 2:
              return snake_case ? "_m" : " M";
            case 3:
              return snake_case ? "_zm" : " ZM";
            default:
              return {};
          }
        }();
        result.push_back(absl::StrCat(part_name, vertex_suffix));
      }
    }
  }
  return result;
}

BaseStatistics GeometryStats::CreateUnknown(LogicalType type) {
  BaseStatistics result(std::move(type));
  result.InitializeUnknown();
  GetDataUnsafe(result).SetUnknown();
  return result;
}

BaseStatistics GeometryStats::CreateEmpty(LogicalType type) {
  BaseStatistics result(std::move(type));
  result.InitializeEmpty();
  GetDataUnsafe(result).SetEmpty();
  return result;
}

void GeometryStats::Serialize(const BaseStatistics& stats,
                              Serializer& serializer) {
  const auto& data = GetDataUnsafe(stats);

  // Write extent
  serializer.WriteObject(300, "extent", [&](Serializer& extent) {
    extent.WriteProperty<double>(101, "x_min", data.extent.x_min);
    extent.WriteProperty<double>(102, "x_max", data.extent.x_max);
    extent.WriteProperty<double>(103, "y_min", data.extent.y_min);
    extent.WriteProperty<double>(104, "y_max", data.extent.y_max);
    extent.WriteProperty<double>(105, "z_min", data.extent.z_min);
    extent.WriteProperty<double>(106, "z_max", data.extent.z_max);
    extent.WriteProperty<double>(107, "m_min", data.extent.m_min);
    extent.WriteProperty<double>(108, "m_max", data.extent.m_max);
  });

  // Write types
  serializer.WriteObject(301, "types", [&](Serializer& types) {
    types.WriteProperty<uint8_t>(101, "types_xy", data.types.sets[0]);
    types.WriteProperty<uint8_t>(102, "types_xyz", data.types.sets[1]);
    types.WriteProperty<uint8_t>(103, "types_xym", data.types.sets[2]);
    types.WriteProperty<uint8_t>(104, "types_xyzm", data.types.sets[3]);
  });

  // Write flags
  serializer.WritePropertyWithDefault(302, "flags", data.flags.flags);
}

void GeometryStats::Deserialize(Deserializer& deserializer,
                                BaseStatistics& base) {
  auto& data = GetDataUnsafe(base);

  // Read extent
  deserializer.ReadObject(300, "extent", [&](Deserializer& extent) {
    extent.ReadProperty<double>(101, "x_min", data.extent.x_min);
    extent.ReadProperty<double>(102, "x_max", data.extent.x_max);
    extent.ReadProperty<double>(103, "y_min", data.extent.y_min);
    extent.ReadProperty<double>(104, "y_max", data.extent.y_max);
    extent.ReadProperty<double>(105, "z_min", data.extent.z_min);
    extent.ReadProperty<double>(106, "z_max", data.extent.z_max);
    extent.ReadProperty<double>(107, "m_min", data.extent.m_min);
    extent.ReadProperty<double>(108, "m_max", data.extent.m_max);
  });

  // Read types
  deserializer.ReadObject(301, "types", [&](Deserializer& types) {
    types.ReadProperty<uint8_t>(101, "types_xy", data.types.sets[0]);
    types.ReadProperty<uint8_t>(102, "types_xyz", data.types.sets[1]);
    types.ReadProperty<uint8_t>(103, "types_xym", data.types.sets[2]);
    types.ReadProperty<uint8_t>(104, "types_xyzm", data.types.sets[3]);
  });

  // Read flags
  deserializer.ReadPropertyWithDefault<uint8_t>(302, "flags", data.flags.flags);
}

child_list_t<Value> GeometryStats::ToStruct(const BaseStatistics& stats) {
  const auto& data = GetDataUnsafe(stats);
  child_list_t<Value> result;
  child_list_t<Value> extent;

  extent.emplace_back("x_min", Value::DOUBLE(data.extent.x_min));
  extent.emplace_back("x_max", Value::DOUBLE(data.extent.x_max));
  extent.emplace_back("y_min", Value::DOUBLE(data.extent.y_min));
  extent.emplace_back("y_max", Value::DOUBLE(data.extent.y_max));
  if (data.extent.z_min <= data.extent.z_max) {
    extent.emplace_back("z_min", Value::DOUBLE(data.extent.z_min));
    extent.emplace_back("z_max", Value::DOUBLE(data.extent.z_max));
  }
  if (data.extent.m_min <= data.extent.m_max) {
    extent.emplace_back("m_min", Value::DOUBLE(data.extent.m_min));
    extent.emplace_back("m_max", Value::DOUBLE(data.extent.m_max));
  }

  result.emplace_back("extent", Value::STRUCT(std::move(extent)));

  result.emplace_back("has_empty_geom",
                      Value::BOOLEAN(data.flags.HasEmptyGeometry()));
  result.emplace_back("has_non_empty_geom",
                      Value::BOOLEAN(data.flags.HasNonEmptyGeometry()));
  result.emplace_back("has_empty_part",
                      Value::BOOLEAN(data.flags.HasEmptyPart()));
  result.emplace_back("has_non_empty_part",
                      Value::BOOLEAN(data.flags.HasNonEmptyPart()));
  return result;
}

void GeometryStatsData::Update(const string_t& geom_blob, GeometryModel model) {
  const auto [type, vertex] = Geometry::GetType(geom_blob);
  types.Add(type, vertex);
  bool has_any_empty = false;
  const auto vertices =
    model == GeometryModel::SPHERE
      ? irs::geo::ExtendOnSphere(geom_blob, extent, has_any_empty)
      : Geometry::GetExtent(geom_blob, extent, has_any_empty);
  if (has_any_empty) {
    flags.SetHasEmptyPart();
  } else {
    flags.SetHasNonEmptyPart();
  }
  if (vertices == 0) {
    flags.SetHasEmptyGeometry();
  } else {
    flags.SetHasNonEmptyGeometry();
  }
}

void GeometryStats::Update(BaseStatistics& stats, const string_t& value) {
  GetDataUnsafe(stats).Update(value, ModelOf(stats.GetType()));
}

void GeometryStats::Merge(BaseStatistics& stats, const BaseStatistics& other) {
  if (other.GetType().id() == LogicalTypeId::VALIDITY) {
    return;
  }
  if (other.GetType().id() == LogicalTypeId::SQLNULL) {
    return;
  }

  auto& target = GetDataUnsafe(stats);
  auto& source = GetDataUnsafe(other);
  target.Merge(source, ModelOf(stats.GetType()));
}

void GeometryStats::Verify(const BaseStatistics& stats, const Vector& vector,
                           const SelectionVector& sel, idx_t count) {
  // TODO: Verify stats
}

const GeometryStatsData& GeometryStats::GetDataUnsafe(
  const BaseStatistics& stats) {
  D_ASSERT(stats.GetStatsType() == StatisticsType::GEOMETRY_STATS);
  return stats.stats_union.geometry_data;
}

GeometryStatsData& GeometryStats::GetDataUnsafe(BaseStatistics& stats) {
  D_ASSERT(stats.GetStatsType() == StatisticsType::GEOMETRY_STATS);
  return stats.stats_union.geometry_data;
}

GeometryExtent& GeometryStats::GetExtent(BaseStatistics& stats) {
  return GetDataUnsafe(stats).extent;
}

GeometryTypeSet& GeometryStats::GetTypes(BaseStatistics& stats) {
  return GetDataUnsafe(stats).types;
}

const GeometryExtent& GeometryStats::GetExtent(const BaseStatistics& stats) {
  return GetDataUnsafe(stats).extent;
}

const GeometryTypeSet& GeometryStats::GetTypes(const BaseStatistics& stats) {
  return GetDataUnsafe(stats).types;
}

const GeometryStatsFlags& GeometryStats::GetFlags(const BaseStatistics& stats) {
  return GetDataUnsafe(stats).flags;
}

}  // namespace duckdb
