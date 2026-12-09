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

#include "iresearch/formats/index/index_meta.hpp"

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

template<typename Enum>
Enum Known(uint8_t value, std::string_view tag, std::string_view index,
           field_id id) {
  if (!magic_enum::enum_contains<Enum>(value)) [[unlikely]] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(index, " of field ", id, " has ", tag, " ", uint32_t{value},
              ", which this release of SereneDB does not have; it was written "
              "by a newer release"));
  }
  return static_cast<Enum>(value);
}

}  // namespace

VectorMetric KnownMetric(uint8_t value, std::string_view index, field_id id) {
  return Known<VectorMetric>(value, "metric", index, id);
}

VectorQuantization KnownQuant(uint8_t value, std::string_view index,
                              field_id id) {
  return Known<VectorQuantization>(value, "quant", index, id);
}

void WriteHnswHeader(duckdb::WriteStream& out, const HnswHeader& header) {
  out.Write<uint32_t>(header.d);
  out.Write<uint8_t>(static_cast<uint8_t>(header.quant));
  out.Write<uint32_t>(header.record_size);
  out.Write<uint8_t>(header.rotated ? 1 : 0);
}

HnswHeader ReadHnswHeader(duckdb::InputFileReader& in, field_id field) {
  HnswHeader header;
  header.d = in.Read<uint32_t>();
  header.quant = KnownQuant(in.Read<uint8_t>(), "HNSW index", field);
  header.record_size = in.Read<uint32_t>();
  header.rotated = in.Read<uint8_t>() != 0;
  return header;
}

}  // namespace irs
