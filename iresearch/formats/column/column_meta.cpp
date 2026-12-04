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

#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/types.hpp>
#include <span>
#include <utility>

#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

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
                  const char* tag, std::span<T> items, Write&& write) {
  s.WriteOptionalList(
    id, tag, items.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject(
        [&](duckdb::BinarySerializer& obj) { write(obj, items[i]); });
    });
}

template<typename T, typename Read>
std::span<T> ReadObjects(duckdb::BinaryDeserializer& d, duckdb::field_id_t id,
                         const char* tag, MemoryArena& arena, Read&& read) {
  if (!d.OnOptionalPropertyBegin(id, tag)) {
    d.OnOptionalPropertyEnd(false);
    return {};
  }
  const auto items = MakeArray<T>(arena, d.OnListBegin(), [&](size_t) {
    d.OnObjectBegin();
    auto item = read(d);
    d.OnObjectEnd();
    return item;
  });
  d.OnListEnd();
  d.OnOptionalPropertyEnd(true);
  return items;
}

std::span<ColumnBlockMeta> ReadBlockMetas(duckdb::BinaryDeserializer& d,
                                          duckdb::field_id_t id,
                                          const char* tag,
                                          const duckdb::LogicalType& type,
                                          MemoryArena& arena) {
  d.Set<const duckdb::LogicalType&>(type);
  const auto blocks = ReadObjects<ColumnBlockMeta>(
    d, id, tag, arena, [&](duckdb::BinaryDeserializer& obj) {
      return DeserializeColumnBlockMeta(obj, type.InternalType());
    });
  d.Unset<const duckdb::LogicalType>();
  return blocks;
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
  s.WritePropertyWithDefault<uint8_t>(8, "compression_level",
                                      meta.compression_level, 0);
}

ColumnMeta DeserializeColumnMeta(duckdb::BinaryDeserializer& d,
                                 MemoryArena& arena, MemoryArena& data_arena) {
  ColumnMeta meta;
  d.ReadProperty(0, "id", meta.id);
  d.ReadProperty(1, "type", meta.type);
  meta.data = ReadBlockMetas(d, 2, "data", meta.type, data_arena);
  meta.validity =
    ReadBlockMetas(d, 3, "validity", duckdb::LogicalTypeId::VALIDITY, arena);
  meta.children = DeserializeColumnMetas(d, 4, "children", arena, data_arena,
                                         [](const ColumnMeta&) {});
  meta.variant_rgs = ReadObjects<VariantRgMeta>(
    d, 5, "variant_rgs", arena, [&](duckdb::BinaryDeserializer& obj) {
      VariantRgMeta rg;
      obj.ReadProperty(0, "row_count", rg.row_count);
      obj.ReadObject(1, "unshredded", [&](duckdb::BinaryDeserializer& in) {
        rg.unshredded =
          arena.Make<ColumnMeta>(DeserializeColumnMeta(in, arena, data_arena));
      });
      obj.ReadOptionalObject(2, "shredded",
                             [&](duckdb::BinaryDeserializer& in) {
                               rg.shredded = arena.Make<ColumnMeta>(
                                 DeserializeColumnMeta(in, arena, data_arena));
                             });
      return rg;
    });
  d.ReadPropertyWithDefault(7, "distinct", meta.distinct);
  meta.compression_level =
    d.ReadPropertyWithExplicitDefault<uint8_t>(8, "compression_level", 0);
  return meta;
}

std::span<ColumnMeta> DeserializeColumnMetas(
  duckdb::BinaryDeserializer& d, duckdb::field_id_t id, const char* tag,
  MemoryArena& arena, MemoryArena& data_arena,
  absl::FunctionRef<void(const ColumnMeta&)> check) {
  return ReadObjects<ColumnMeta>(
    d, id, tag, arena, [&](duckdb::BinaryDeserializer& obj) {
      auto meta = DeserializeColumnMeta(obj, arena, data_arena);
      check(meta);
      return meta;
    });
}

}  // namespace irs
