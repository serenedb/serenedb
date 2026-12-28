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

#include "server/catalog/log/definition_io.hpp"

#include <type_traits>
#include <utility>

#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/storage/index_form.hpp"

namespace duckdb {

template<typename T>
concept Tree =
  std::is_same_v<T, ParsedExpression> || std::is_same_v<T, QueryNode>;

template<typename Context, Tree T>
void SerdeWrite(Context ctx, const std::shared_ptr<const T>& tree) {
  auto& sink = ctx.io();
  sink.OnNullableBegin(static_cast<bool>(tree));
  if (tree) {
    sink.OnObjectBegin();
    tree->Serialize(sink);
    sink.OnObjectEnd();
  }
  sink.OnNullableEnd();
}

template<typename Context, Tree T>
void SerdeRead(Context ctx, std::shared_ptr<const T>& tree) {
  auto& source = ctx.io();
  tree.reset();
  if (source.OnNullableBegin()) {
    source.OnObjectBegin();
    tree = T::Deserialize(source);
    source.OnObjectEnd();
  }
  source.OnNullableEnd();
}

template<typename Context>
void SerdeWrite(Context ctx, const timestamp_tz_t& time) {
  ctx.io().WriteValue(time.value);
}

template<typename Context>
void SerdeRead(Context ctx, timestamp_tz_t& time) {
  time.value = ctx.io().ReadSignedInt64();
}

}  // namespace duckdb
namespace sdb::catalog {

template<typename Context>
void SerdeWrite(Context ctx, const ViewQuery& query) {
  duckdb::SerdeWrite(ctx, query.Get());
}

template<typename Context>
void SerdeRead(Context ctx, ViewQuery& query) {
  ViewQuery::Tree tree;
  duckdb::SerdeRead(ctx, tree);
  query = std::move(tree);
}

void WriteObject(duckdb::BinarySerializer& sink, const Object& object) {
  irs::utils::WriteTuple(sink, object.header);
  irs::Resolve<StoredDefinition>(object.header.kind, [&]<typename D> {
    irs::utils::WriteTuple(sink, object.As<D>());
  });
}

std::shared_ptr<Object> ReadObject(duckdb::BinaryDeserializer& source) {
  auto object = std::make_shared<Object>();
  irs::utils::ReadTuple(source, object->header);
  if (!IsLogged(object->header.kind)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATA_CORRUPTED),
      ERR_MSG("invalid kind ", static_cast<uint32_t>(object->header.kind),
              " of a stored object"));
  }
  irs::Resolve<StoredDefinition>(object->header.kind, [&]<typename D> {
    auto definition = std::make_shared<D>();
    irs::utils::ReadTuple(source, *definition);
    object->definition = std::move(definition);
  });
  return object;
}

void WriteChange(duckdb::BinarySerializer& sink, const Object& before,
                 const Object& after) {
  SDB_ASSERT(before.header.kind == after.header.kind);
  irs::utils::WriteTupleChange(sink, after.header, before.header);
  const bool changed = after.definition != before.definition;
  sink.WriteValue(changed);
  if (changed) {
    irs::Resolve<StoredDefinition>(after.header.kind, [&]<typename D> {
      irs::utils::WriteTupleChange(sink, after.As<D>(), before.As<D>());
    });
  }
}

void ReadChange(duckdb::BinaryDeserializer& source, Object& object) {
  irs::utils::ReadTupleChange(source, object.header);
  if (source.ReadBool()) {
    irs::Resolve<StoredDefinition>(object.header.kind, [&]<typename D> {
      auto definition = std::make_shared<D>(object.As<D>());
      irs::utils::ReadTupleChange(source, *definition);
      object.definition = std::move(definition);
    });
  }
}

}  // namespace sdb::catalog
