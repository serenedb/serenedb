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

#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"

namespace irs {
namespace {

void SerializeColumnBlockMeta(duckdb::BinarySerializer& s,
                              const ColumnBlockMeta& m) {
  s.WriteProperty(0, "compression_type", static_cast<uint8_t>(m.codec->type));
  s.WriteProperty(1, "tuple_count", m.tuple_count);
  s.WriteProperty(2, "file_offset", m.file_offset);
  s.WriteProperty(3, "byte_size", m.byte_size);
  s.WriteProperty(4, "statistics", m.statistics);
  s.WritePropertyWithDefault<uint64_t>(5, "shared_offset", m.shared_offset, 0);
  s.WritePropertyWithDefault<uint64_t>(6, "shared_size", m.shared_size, 0);
}

ColumnBlockMeta DeserializeColumnBlockMeta(duckdb::BinaryDeserializer& d,
                                           duckdb::PhysicalType physical) {
  const auto compression_type = d.ReadProperty<uint8_t>(0, "compression_type");
  const auto tuple_count = d.ReadProperty<uint64_t>(1, "tuple_count");
  const auto file_offset = d.ReadProperty<uint64_t>(2, "file_offset");
  const auto byte_size = d.ReadProperty<uint64_t>(3, "byte_size");
  auto stats = d.ReadProperty<duckdb::BaseStatistics>(4, "statistics");
  const auto shared_offset =
    d.ReadPropertyWithExplicitDefault<uint64_t>(5, "shared_offset", 0);
  const auto shared_size =
    d.ReadPropertyWithExplicitDefault<uint64_t>(6, "shared_size", 0);
  const auto* codec =
    codecs::GetCodec(duckdb::CompressionType{compression_type}, physical);
  if (!codec) [[unlikely]] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Column block uses compression ",
              static_cast<uint32_t>(compression_type),
              ", which this release of SereneDB does not have; it was written "
              "by a newer release"));
  }
  return ColumnBlockMeta{std::move(stats), tuple_count, file_offset,
                         byte_size,        codec,       shared_offset,
                         shared_size};
}

template<typename T, typename Write>
void WriteObjects(duckdb::BinarySerializer& s, duckdb::field_id_t id,
                  const char* tag, const std::vector<T>& items, Write&& write) {
  s.WriteOptionalList(
    id, tag, items.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject(
        [&](duckdb::BinarySerializer& obj) { write(obj, items[i]); });
    });
}

void ReadBlockMetas(duckdb::BinaryDeserializer& d, duckdb::field_id_t id,
                    const char* tag, const duckdb::LogicalType& type,
                    std::vector<ColumnBlockMeta>& out) {
  d.Set<const duckdb::LogicalType&>(type);
  d.ReadOptionalObjects(id, tag, out, [&](duckdb::BinaryDeserializer& obj) {
    return DeserializeColumnBlockMeta(obj, type.InternalType());
  });
  d.Unset<const duckdb::LogicalType>();
}

void WritePart(duckdb::BinarySerializer& s, duckdb::field_id_t id,
               const char* tag, const std::unique_ptr<ColumnMeta>& part) {
  s.WriteOptionalObject(
    id, tag, part != nullptr,
    [&](duckdb::BinarySerializer& obj) { SerializeColumnMeta(obj, *part); });
}

void ReadPart(duckdb::BinaryDeserializer& d, duckdb::field_id_t id,
              const char* tag, std::unique_ptr<ColumnMeta>& part) {
  d.ReadOptionalObject(id, tag, [&](duckdb::BinaryDeserializer& obj) {
    part = std::make_unique<ColumnMeta>(DeserializeColumnMeta(obj));
  });
}

}  // namespace

void SerializeColumnMeta(duckdb::BinarySerializer& s, const ColumnMeta& meta) {
  s.WriteProperty(0, "id", meta.id);
  s.WriteProperty(1, "type", meta.type);
  WriteObjects(s, 2, "data", meta.data, SerializeColumnBlockMeta);
  WriteObjects(s, 3, "validity", meta.validity, SerializeColumnBlockMeta);
  WriteObjects(s, 4, "children", meta.children, SerializeColumnMeta);
  WriteObjects(s, 5, "row_groups", meta.row_groups,
               [](duckdb::BinarySerializer& obj, const RowGroupMeta& rg) {
                 obj.WriteProperty(0, "row_count", rg.row_count);
                 WritePart(obj, 1, "unshredded", rg.unshredded);
                 WritePart(obj, 2, "shredded", rg.shredded);
                 WritePart(obj, 3, "kinds", rg.kinds);
                 obj.WritePropertyWithDefault<uint8_t>(4, "kind", rg.kind, 0);
                 WriteObjects(
                   obj, 5, "zones", rg.zones,
                   [](duckdb::BinarySerializer& z, const RowGroupZone& zone) {
                     z.WriteProperty(0, "row_count", zone.row_count);
                     z.WriteObject(1, "statistics",
                                   [&](duckdb::BinarySerializer& statistics) {
                                     zone.statistics.Serialize(statistics);
                                   });
                   });
               });
  s.WritePropertyWithDefault(7, "distinct", meta.distinct);
  s.WritePropertyWithDefault<uint8_t>(8, "compression_level",
                                      meta.compression_level, 0);
  WriteObjects(s, 9, "list_parts", meta.list_parts,
               [](duckdb::BinarySerializer& obj, const ListPart& part) {
                 obj.WriteProperty(0, "row", part.row);
                 obj.WriteProperty(1, "code", part.code);
                 obj.WriteProperty(2, "elem", part.elem);
               });
}

ColumnMeta DeserializeColumnMeta(duckdb::BinaryDeserializer& d) {
  ColumnMeta meta;
  d.ReadProperty(0, "id", meta.id);
  d.ReadProperty(1, "type", meta.type);
  ReadBlockMetas(d, 2, "data", meta.type, meta.data);
  ReadBlockMetas(d, 3, "validity", duckdb::LogicalTypeId::VALIDITY,
                 meta.validity);
  d.ReadOptionalObjects(4, "children", meta.children, DeserializeColumnMeta);
  d.ReadOptionalObjects(
    5, "row_groups", meta.row_groups, [&](duckdb::BinaryDeserializer& obj) {
      RowGroupMeta rg;
      obj.ReadProperty(0, "row_count", rg.row_count);
      ReadPart(obj, 1, "unshredded", rg.unshredded);
      ReadPart(obj, 2, "shredded", rg.shredded);
      ReadPart(obj, 3, "kinds", rg.kinds);
      rg.kind = obj.ReadPropertyWithExplicitDefault<uint8_t>(4, "kind", 0);
      obj.Set<const duckdb::LogicalType&>(meta.type);
      obj.ReadOptionalObjects(
        5, "zones", rg.zones, [](duckdb::BinaryDeserializer& z) {
          const auto row_count = z.ReadProperty<uint64_t>(0, "row_count");
          std::optional<duckdb::BaseStatistics> stats;
          z.ReadObject(1, "statistics", [&](duckdb::BinaryDeserializer& in) {
            stats = duckdb::BaseStatistics::Deserialize(in);
          });
          return RowGroupZone{std::move(*stats), row_count};
        });
      obj.Unset<const duckdb::LogicalType>();
      return rg;
    });
  d.ReadPropertyWithDefault(7, "distinct", meta.distinct);
  meta.compression_level =
    d.ReadPropertyWithExplicitDefault<uint8_t>(8, "compression_level", 0);
  d.ReadOptionalObjects(9, "list_parts", meta.list_parts,
                        [](duckdb::BinaryDeserializer& obj) {
                          ListPart part;
                          obj.ReadProperty(0, "row", part.row);
                          obj.ReadProperty(1, "code", part.code);
                          obj.ReadProperty(2, "elem", part.elem);
                          return part;
                        });
  return meta;
}

}  // namespace irs
