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

#include "iresearch/common/arrow/arrow_schema_util.hpp"

#include <cstring>

#include "iresearch/common/exception.hpp"

namespace duckdb {
namespace {

struct OwnedSchemaData {
  std::string format;
  std::string name;
  std::string metadata;
  std::vector<ArrowSchema*> children;
};

void ReleaseOwnedSchema(ArrowSchema* schema) {
  if (!schema || !schema->release) {
    return;
  }
  auto data = static_cast<OwnedSchemaData*>(schema->private_data);
  for (auto child : data->children) {
    if (child->release) {
      child->release(child);
    }
    delete child;
  }
  if (schema->dictionary) {
    if (schema->dictionary->release) {
      schema->dictionary->release(schema->dictionary);
    }
    delete schema->dictionary;
  }
  delete data;
  schema->release = nullptr;
}

void PointAtData(ArrowSchema& schema, OwnedSchemaData& data) {
  schema.format = data.format.c_str();
  schema.name = data.name.c_str();
  schema.metadata = data.metadata.empty() ? nullptr : data.metadata.c_str();
  schema.n_children = NumericCast<int64_t>(data.children.size());
  schema.children = data.children.empty() ? nullptr : data.children.data();
}

}  // namespace

void ArrowSchemaInitOwned(ArrowSchema& out, std::string format,
                          std::string name, idx_t n_children, int64_t flags,
                          std::string metadata) {
  auto data = new OwnedSchemaData();
  data->format = std::move(format);
  data->name = std::move(name);
  data->metadata = std::move(metadata);
  data->children.reserve(n_children);
  for (idx_t i = 0; i < n_children; i++) {
    auto child = new ArrowSchema();
    child->release = nullptr;
    data->children.push_back(child);
  }
  out.flags = flags;
  out.dictionary = nullptr;
  out.private_data = data;
  out.release = ReleaseOwnedSchema;
  PointAtData(out, *data);
}

ArrowSchema& ArrowSchemaAddDictionary(ArrowSchema& owned) {
  D_ASSERT(owned.release == ReleaseOwnedSchema && !owned.dictionary);
  owned.dictionary = new ArrowSchema();
  owned.dictionary->release = nullptr;
  return *owned.dictionary;
}

void ArrowSchemaSetMetadata(ArrowSchema& owned, std::string metadata) {
  D_ASSERT(owned.release == ReleaseOwnedSchema);
  auto& data = *static_cast<OwnedSchemaData*>(owned.private_data);
  data.metadata = std::move(metadata);
  PointAtData(owned, data);
}

void ArrowSchemaSetName(ArrowSchema& owned, std::string name) {
  D_ASSERT(owned.release == ReleaseOwnedSchema);
  auto& data = *static_cast<OwnedSchemaData*>(owned.private_data);
  data.name = std::move(name);
  PointAtData(owned, data);
}

void ArrowSchemaSetFormat(ArrowSchema& owned, std::string format) {
  D_ASSERT(owned.release == ReleaseOwnedSchema);
  auto& data = *static_cast<OwnedSchemaData*>(owned.private_data);
  data.format = std::move(format);
  PointAtData(owned, data);
}

void ArrowSchemaCopy(const ArrowSchema& source, ArrowSchema& out) {
  std::string metadata;
  if (source.metadata) {
    const auto end = ArrowMetadataWalk(
      source.metadata, [](idx_t) {}, [](std::string_view, std::string_view) {});
    metadata.assign(source.metadata, NumericCast<idx_t>(end - source.metadata));
  }
  ArrowSchemaInitOwned(
    out, source.format ? source.format : "", source.name ? source.name : "",
    NumericCast<idx_t>(source.n_children), source.flags, std::move(metadata));
  for (int64_t i = 0; i < source.n_children; i++) {
    ArrowSchemaCopy(*source.children[i], *out.children[i]);
  }
  if (source.dictionary) {
    ArrowSchemaCopy(*source.dictionary, ArrowSchemaAddDictionary(out));
  }
}

ArrowMetadataPairs ArrowMetadataRead(const char* metadata) {
  ArrowMetadataPairs pairs;
  if (!metadata) {
    return pairs;
  }
  ArrowMetadataWalk(
    metadata, [&](idx_t count) { pairs.reserve(count); },
    [&](std::string_view key, std::string_view value) {
      pairs.emplace_back(key, value);
    });
  return pairs;
}

}  // namespace duckdb
