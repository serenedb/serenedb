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

#include "network/http/es/update.h"

#include <simdjson.h>

#include <iresearch/common/json_document.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "network/http/result_texts.h"

namespace sdb::network::http::es {
namespace {

using duckdb::JSONNode;
using duckdb::JSONStringWriter;
using duckdb::JSONTreeParser;
using duckdb::JSONValueType;

const JSONNode& ReadObject(JSONTreeParser& parser, std::string_view input) {
  duckdb::JSONParseError error;
  auto* node = parser.Parse(input.data(), input.size(), error);
  if (!node || node->type != JSONValueType::OBJECT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("update requires a JSON object"));
  }
  return *node;
}

bool Merge(const JSONNode& doc, const JSONNode& changes, JSONStringWriter& out,
           size_t depth) {
  if (depth > 20) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("update exceeds the maximum object depth"));
  }
  irs::containers::FlatHashMap<std::string_view, const JSONNode*> fields;
  fields.reserve(changes.size);
  for (const auto& key : changes.Keys()) {
    fields.emplace(key.GetString(), key.Next());
  }
  bool modified = false;
  out.StartObject();
  for (const auto& key : doc.Keys()) {
    const auto name = key.GetString();
    const auto& value = *key.Next();
    auto it = fields.find(name);
    out.Key(name);
    if (it == fields.end()) {
      out.Value(value);
      continue;
    }
    const auto* change = it->second;
    fields.erase(it);
    if (value.type == JSONValueType::OBJECT &&
        change->type == JSONValueType::OBJECT) {
      modified |= Merge(value, *change, out, depth + 1);
    } else {
      modified |= !duckdb::JSONEquals(value, *change);
      out.Value(*change);
    }
  }
  for (const auto& key : changes.Keys()) {
    if (fields.contains(key.GetString())) {
      out.Key(key.GetString());
      out.Value(*key.Next());
      modified = true;
    }
  }
  out.EndObject();
  return modified;
}

bool Flag(const JSONNode& request, std::string_view key, bool fallback) {
  const auto* value = request.Get(key);
  if (!value) {
    return fallback;
  }
  if (value->type != JSONValueType::BOOLEAN) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("[", key, "] must be a boolean"));
  }
  return value->boolean;
}

connector::EsResult Update(const JSONNode& request, const JSONNode* source,
                           std::string_view id, JSONStringWriter& writer) {
  for (const auto& key : request.Keys()) {
    const auto name = key.GetString();
    if (name != "doc" && name != "upsert" && name != "doc_as_upsert" &&
        name != "detect_noop") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("unsupported update field [", name, "]"));
    }
  }
  const auto* doc = request.Get("doc");
  const auto* upsert = request.Get("upsert");
  if (!doc || doc->type != JSONValueType::OBJECT ||
      (upsert && upsert->type != JSONValueType::OBJECT)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("update requires an object in [doc] and, if set, [upsert]"));
  }
  const bool use_doc = Flag(request, "doc_as_upsert", false);
  const bool detect = Flag(request, "detect_noop", true);
  if (!source) {
    if (!use_doc && !upsert) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_DATA_FOUND),
                      ERR_MSG("[", id, "]: document missing"));
    }
    writer.Value(use_doc ? *doc : *upsert);
    return connector::EsResult::Created;
  }
  return Merge(*source, *doc, writer, 0) || !detect
           ? connector::EsResult::Updated
           : connector::EsResult::Noop;
}

}  // namespace

UpdateBatch::UpdateBatch(duckdb::QueryResult& existing,
                         std::span<connector::EsBulkItem*> items) {
  const ColumnTexts ids{existing, 0, CellText::kSqlText};
  const ColumnTexts sources{existing, 1, CellText::kSqlText};
  irs::containers::FlatHashMap<std::string_view, std::string_view> found;
  found.reserve(ids.size());
  for (size_t i = 0; i < ids.size(); ++i) {
    found.emplace(ids[i], sources[i]);
  }
  JSONTreeParser request;
  JSONTreeParser previous;
  JSONStringWriter writer;
  std::vector<size_t> sizes;
  sizes.reserve(items.size());
  _original.reserve(items.size());
  _items.reserve(items.size());
  for (auto* item : items) {
    if (item->error) {
      continue;
    }
    writer.Clear();
    try {
      const auto it = found.find(item->id);
      item->result =
        Update(ReadObject(request, item->source),
               it == found.end() ? nullptr : &ReadObject(previous, it->second),
               item->id, writer);
    } catch (const irs::SqlException& ex) {
      item->error = std::make_shared<duckdb::ErrorData>(ex);
      continue;
    }
    if (item->result != connector::EsResult::Noop) {
      _body.append(writer.View());
      sizes.emplace_back(writer.View().size());
      _original.emplace_back(item->source);
      _items.emplace_back(item);
    }
  }
  _body.resize(_body.size() + simdjson::SIMDJSON_PADDING);
  size_t offset = 0;
  for (size_t i = 0; i < _items.size(); ++i) {
    _items[i]->source = std::string_view{_body}.substr(offset, sizes[i]);
    offset += sizes[i];
  }
}

UpdateBatch::~UpdateBatch() {
  for (size_t i = 0; i < _items.size(); ++i) {
    _items[i]->source = _original[i];
  }
}

connector::EsBulkInput UpdateBatch::Input() {
  return {_items, _body.data() + _body.size(),
          _body.size() - simdjson::SIMDJSON_PADDING};
}

}  // namespace sdb::network::http::es
