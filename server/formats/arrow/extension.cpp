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

#include "server/formats/arrow/extension.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/formats/arrow/geoarrow.hpp"
#include "server/formats/arrow/schema_util.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kNameKey = "ARROW:extension:name";
constexpr std::string_view kDetailsKey = "ARROW:extension:metadata";
//! The name of all types whose vendor has to be named in the metadata
constexpr std::string_view kOpaque = "arrow.opaque";
constexpr std::string_view kVendor = "DuckDB";

constexpr ArrowExtension kExtensions[] = {
  {.type = LogicalTypeId::UUID, .name = "arrow.uuid", .format = "w:16"},
  {.type = LogicalTypeId::BOOLEAN, .name = "arrow.bool8", .format = "c"},
  {.type = LogicalTypeId::VARCHAR, .name = "arrow.json"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.wkb"},
  {.type = LogicalTypeId::GEOGRAPHY, .name = "geoarrow.wkb"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.wkt"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.point"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.linestring"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.polygon"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.multipoint"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.multilinestring"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.multipolygon"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.geometry"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.geometrycollection"},
  {.type = LogicalTypeId::GEOMETRY, .name = "geoarrow.box"},
  {.type = LogicalTypeId::GEOMETRY, .name = "ogc.wkb"},
  {.type = LogicalTypeId::GEOMETRY, .name = "ogc.wkt"},
  {.type = LogicalTypeId::VARIANT, .name = "arrow.parquet.variant"},
  {
    .type = LogicalTypeId::HUGEINT,
    .name = "hugeint",
    .format = "w:16",
    .ours = true,
  },
  {
    .type = LogicalTypeId::UHUGEINT,
    .name = "uhugeint",
    .format = "w:16",
    .ours = true,
  },
  {
    .type = LogicalTypeId::TIME_TZ,
    .name = "time_tz",
    .format = "w:8",
    .ours = true,
  },
  {.type = LogicalTypeId::BIT, .name = "bit", .ours = true},
  {.type = LogicalTypeId::BIGNUM, .name = "bignum", .ours = true},
};

bool IsWrittenAsExtension(const LogicalType& type, bool lossless) {
  switch (type.id()) {
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
    case LogicalTypeId::VARIANT:
    case LogicalTypeId::BIGNUM:
      return true;
    case LogicalTypeId::VARCHAR:
      return lossless && type.IsJSONType();
    default:
      return lossless;
  }
}

}  // namespace

const ArrowExtension* ArrowExtension::Of(const LogicalType& type,
                                         const ClientProperties& options) {
  const auto* extension =
    irs::FindBy(kExtensions, &ArrowExtension::type, type.id());
  return extension &&
             IsWrittenAsExtension(type, options.arrow_lossless_conversion)
           ? extension
           : nullptr;
}

const ArrowExtension* ArrowExtension::Read(const char* metadata,
                                           std::string_view& details) {
  if (!metadata) {
    return nullptr;
  }
  std::string_view name;
  ArrowMetadataWalk(
    metadata, [](idx_t) {},
    [&](std::string_view key, std::string_view value) {
      if (key == kNameKey) {
        name = value;
      } else if (key == kDetailsKey) {
        details = value;
      }
    });
  const auto find = [](std::string_view name, bool ours) {
    return irs::FindIf(kExtensions, [&](const ArrowExtension& extension) {
      return extension.name == name && extension.ours == ours;
    });
  };
  if (name != kOpaque) {
    return find(name, false);
  }
  const auto fields = StringUtil::ParseJSONMap(details);
  const auto* vendor = irs::FindIn(fields, "vendor_name");
  const auto* type = irs::FindIn(fields, "type_name");
  return vendor && *vendor == kVendor && type ? find(*type, true) : nullptr;
}

std::string ArrowExtension::Metadata(const LogicalType& type) const {
  const auto details = [&] {
    if (ours) {
      return absl::StrCat(R"({"vendor_name":")", kVendor, R"(","type_name":")",
                          name, R"("})");
    }
    return GeoType::IsGeo(type) ? GeoArrowMetadata(type) : std::string{};
  }();
  return ArrowMetadataEncode(ArrowMetadataPairs{
    {std::string{kNameKey}, std::string{ours ? kOpaque : name}},
    {std::string{kDetailsKey}, details},
  });
}

}  // namespace duckdb
