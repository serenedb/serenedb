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
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"

namespace irs {
namespace {

void SerializeColumnBlockMeta(duckdb::BinarySerializer& s,
                              const ColumnBlockMeta& m) {
  s.WriteProperty(0, "kind", static_cast<uint8_t>(m.codec->kind));
  s.WriteProperty(1, "tuple_count", m.tuple_count);
  s.WriteProperty(2, "file_offset", m.file_offset);
  s.WriteProperty(3, "byte_size", m.byte_size);
  s.WriteProperty(4, "statistics", m.statistics);
  s.WritePropertyWithDefault<uint64_t>(5, "shared_offset", m.shared_offset, 0);
  s.WritePropertyWithDefault<uint64_t>(6, "shared_size", m.shared_size, 0);
  s.WritePropertyWithDefault<uint64_t>(7, "source_offset", m.source_offset, 0);
  s.WritePropertyWithDefault<uint64_t>(8, "source_size", m.source_size, 0);
  s.WritePropertyWithDefault<uint64_t>(9, "front_size", m.front_size, 0);
  s.WritePropertyWithDefault<uint64_t>(10, "list_size", m.list.size, 0);
  s.WritePropertyWithDefault<uint64_t>(11, "list_begin", m.list.begin, 0);
  s.WritePropertyWithDefault<uint64_t>(12, "list_end", m.list.end, 0);
  s.WritePropertyWithDefault<uint64_t>(13, "runs", m.runs, 0);
}

ColumnBlockMeta DeserializeColumnBlockMeta(duckdb::BinaryDeserializer& d,
                                           duckdb::PhysicalType physical) {
  const auto kind = d.ReadProperty<uint8_t>(0, "kind");
  const auto tuple_count = d.ReadProperty<uint64_t>(1, "tuple_count");
  const auto file_offset = d.ReadProperty<uint64_t>(2, "file_offset");
  const auto byte_size = d.ReadProperty<uint64_t>(3, "byte_size");
  auto stats = d.ReadProperty<duckdb::BaseStatistics>(4, "statistics");
  const auto shared_offset =
    d.ReadPropertyWithExplicitDefault<uint64_t>(5, "shared_offset", 0);
  const auto shared_size =
    d.ReadPropertyWithExplicitDefault<uint64_t>(6, "shared_size", 0);
  const auto source_offset =
    d.ReadPropertyWithExplicitDefault<uint64_t>(7, "source_offset", 0);
  const auto source_size =
    d.ReadPropertyWithExplicitDefault<uint64_t>(8, "source_size", 0);
  const auto front_size =
    d.ReadPropertyWithExplicitDefault<uint64_t>(9, "front_size", 0);
  const encoding::ValueList list{
    .size = d.ReadPropertyWithExplicitDefault<uint64_t>(10, "list_size", 0),
    .begin = d.ReadPropertyWithExplicitDefault<uint64_t>(11, "list_begin", 0),
    .end = d.ReadPropertyWithExplicitDefault<uint64_t>(12, "list_end", 0),
  };
  const auto runs = d.ReadPropertyWithExplicitDefault<uint64_t>(13, "runs", 0);
  const auto* codec = codecs::GetCodec(codecs::Kind{kind}, physical);
  if (!codec) [[unlikely]] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Column block is of kind ", static_cast<uint32_t>(kind),
              ", which this release of SereneDB does not have; it was written "
              "by a newer release"));
  }
  return ColumnBlockMeta{
    .statistics = std::move(stats),
    .tuple_count = tuple_count,
    .file_offset = file_offset,
    .byte_size = byte_size,
    .front_size = front_size,
    .list = list,
    .codec = codec,
    .shared_offset = shared_offset,
    .shared_size = shared_size,
    .source_offset = source_offset,
    .source_size = source_size,
    .runs = runs,
  };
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

}  // namespace

void SerializeColumnMeta(duckdb::BinarySerializer& s, const ColumnMeta& meta) {
  s.WriteProperty(0, "id", meta.id);
  s.WriteProperty(1, "type", meta.type);
  WriteObjects(s, 2, "data", meta.data, SerializeColumnBlockMeta);
  WriteObjects(s, 3, "validity", meta.validity, SerializeColumnBlockMeta);
  WriteObjects(s, 4, "children", meta.children, SerializeColumnMeta);
  WriteObjects(s, 5, "variant_rgs", meta.variant_rgs,
               [](duckdb::BinarySerializer& obj, const VariantRgMeta& rg) {
                 obj.WriteProperty(0, "row_count", rg.row_count);
                 obj.WriteObject(
                   1, "unshredded", [&](duckdb::BinarySerializer& unshredded) {
                     SerializeColumnMeta(unshredded, *rg.unshredded);
                   });
                 obj.WriteOptionalObject(
                   2, "shredded", rg.shredded != nullptr,
                   [&](duckdb::BinarySerializer& shredded) {
                     SerializeColumnMeta(shredded, *rg.shredded);
                   });
               });
  s.WritePropertyWithDefault(7, "distinct", meta.distinct);
  s.WritePropertyWithDefault<uint8_t>(
    8, "compression", std::to_underlying(meta.compression.kind), 0);
  s.WritePropertyWithDefault<float>(
    9, "ns_per_bit", meta.compression.ns_per_bit, Compression::kOfStorage);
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
    5, "variant_rgs", meta.variant_rgs, [](duckdb::BinaryDeserializer& obj) {
      VariantRgMeta rg;
      obj.ReadProperty(0, "row_count", rg.row_count);
      obj.ReadObject(1, "unshredded", [&](duckdb::BinaryDeserializer& in) {
        rg.unshredded = std::make_unique<ColumnMeta>(DeserializeColumnMeta(in));
      });
      obj.ReadOptionalObject(
        2, "shredded", [&](duckdb::BinaryDeserializer& in) {
          rg.shredded = std::make_unique<ColumnMeta>(DeserializeColumnMeta(in));
        });
      return rg;
    });
  d.ReadPropertyWithDefault(7, "distinct", meta.distinct);
  meta.compression = {
    .kind = CompressionKind{
      d.ReadPropertyWithExplicitDefault<uint8_t>(8, "compression", 0)},
    .ns_per_bit =
      d.ReadPropertyWithExplicitDefault<float>(9, "ns_per_bit",
                                               Compression::kOfStorage)};
  return meta;
}

}  // namespace irs
