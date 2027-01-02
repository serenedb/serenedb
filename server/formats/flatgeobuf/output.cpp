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

#include "server/formats/flatgeobuf/output.hpp"

#include <bit>
#include <limits>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::flatgeobuf {

void SetSystem(duckdb::ClientContext& context, const duckdb::LogicalType& type,
               Header& header) {
  const auto* crs = duckdb::GeoType::GetCRS(type);
  if (!crs) {
    return;
  }
  header.srid = crs->GetSrid();
  if (crs->GetType() == duckdb::CoordinateReferenceSystemType::WKT2_2019) {
    header.wkt = crs->GetDefinition();
  } else if (header.srid == 0) {
    context.WarnUser(
      "the coordinate system is left out of the file: FlatGeobuf takes an SRID "
      "or a definition in WKT 2");
  }
}

uint16_t CountColumns(size_t columns) {
  constexpr size_t kMost = std::numeric_limits<uint16_t>::max();
  if (columns > kMost) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("a FlatGeobuf file has at most ", kMost,
                            " columns, not ", columns));
  }
  return static_cast<uint16_t>(columns);
}

void WriteStart(Header header, const Output& output, bool with_index,
                absl::FunctionRef<void(std::string_view)> write) {
  const auto& summary = output.summary;
  if (std::popcount(summary.axes) > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("a FlatGeobuf file holds shapes with the same axes, not both "
              "with and without Z or M"),
      ERR_HINT("ST_Force2D or ST_Force3D gives all of them the same."));
  }
  if (summary.axes != 0) {
    const auto axes =
      static_cast<duckdb::VertexType>(std::countr_zero(summary.axes));
    header.has_z = duckdb::HasZ(axes);
    header.has_m = duckdb::HasM(axes);
  }
  header.type = summary.Type();
  header.count = summary.count;
  if (summary.box.low[0] <= summary.box.high[0] &&
      summary.box.low[1] <= summary.box.high[1]) {
    header.bounds = {summary.box.low[0], summary.box.low[1],
                     summary.box.high[0], summary.box.high[1]};
  }
  const bool has_tree = with_index && summary.count != 0;
  header.node_size = has_tree ? kNodeSize : 0;
  write({reinterpret_cast<const char*>(kMagic.data()), kMagic.size()});
  write(WriteHeader(header));
  if (has_tree) {
    WriteTree(TreeLayout{summary.count, kNodeSize}, output.leaves, write);
  }
}

}  // namespace irs::flatgeobuf
