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

#include "iresearch/utils/geo/geojson_writer.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <cstdint>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"

namespace irs::geo {

void ThrowNotJson(double value) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("GeoJSON has no number for the coordinate ", value));
}

void AppendCrs(uint32_t srid, duckdb::CoordinateReferenceSystem::NameForm form,
               std::string& out) {
  absl::StrAppend(&out, R"("crs":{"type":"name","properties":{"name":")",
                  duckdb::CoordinateReferenceSystem::NameOf(srid, form),
                  R"("}})");
}

bool AppendBox(const GeometryRow& row, int decimals, std::string& out) {
  const auto sink = RangesOf<3>(row);
  if (sink.empty) {
    return false;
  }
  using duckdb::NumberText;
  const size_t axes = HasAxis(sink.vertex, 2) ? 3 : 2;
  out.append(R"("bbox":[)");
  for (const auto corner : {&Range::min, &Range::max}) {
    for (size_t axis = 0; axis != axes; ++axis) {
      const auto value = sink.ranges[axis].*corner;
      if (!std::isfinite(value)) {
        ThrowNotJson(value);
      }
      if (decimals == NumberText::ALL_DECIMALS) {
        std::array<char, NumberText::SLACK> text;
        out.append(text.data(),
                   NumberText::WriteRounded(value, decimals, text.data()));
      } else {
        absl::StrAppendFormat(&out, "%.*f", decimals, value);
      }
      out.push_back(',');
    }
  }
  out.back() = ']';
  return true;
}

}  // namespace irs::geo
