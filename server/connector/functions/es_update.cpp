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

#include "connector/functions/es_update.h"

#include <simdjson.h>

#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

namespace sdb::connector {
namespace {

using duckdb::JSONNode;
using duckdb::JSONStringWriter;
using duckdb::JSONTreeParser;
using duckdb::JSONValueType;

constexpr size_t kMaxMergeDepth = 20;
constexpr size_t kSmallPatch = 8;

const JSONNode& ReadObject(JSONTreeParser& parser, std::string_view input) {
  duckdb::JSONParseError error;
  auto* node = parser.ParseBorrowed(input.data(), input.size(), error);
  if (!node || node->type != JSONValueType::OBJECT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("update requires a JSON object"));
  }
  return *node;
}

bool Unchanged(const JSONNode& doc, const JSONNode& changes, size_t depth) {
  if (changes.size > kSmallPatch || depth > kMaxMergeDepth) {
    return false;
  }
  for (const auto& key : changes.Keys()) {
    const auto* old = doc.Get(key.GetString());
    if (!old) {
      return false;
    }
    const auto& value = *key.Next();
    if (old->type == JSONValueType::OBJECT &&
        value.type == JSONValueType::OBJECT) {
      if (!Unchanged(*old, value, depth + 1)) {
        return false;
      }
    } else if (!duckdb::JSONEquals(*old, value)) {
      return false;
    }
  }
  return true;
}

bool Merge(const JSONNode& doc, const JSONNode& changes, JSONStringWriter& out,
           size_t depth) {
  if (depth > kMaxMergeDepth) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("update exceeds the maximum object depth"));
  }
  irs::containers::FlatHashMap<std::string_view, const JSONNode*> fields;
  const bool small = changes.size <= kSmallPatch;
  if (!small) {
    fields.reserve(changes.size);
    for (const auto& key : changes.Keys()) {
      fields.emplace(key.GetString(), key.Next());
    }
  }
  bool modified = false;
  size_t matched = 0;
  out.StartObject();
  for (const auto& key : doc.Keys()) {
    const auto name = key.GetString();
    const auto& value = *key.Next();
    const JSONNode* change = nullptr;
    if (small) {
      change = changes.Get(name);
    } else if (auto it = fields.find(name); it != fields.end()) {
      change = it->second;
      fields.erase(it);
    }
    out.Key(name);
    if (!change) {
      out.Value(value);
      continue;
    }
    ++matched;
    if (value.type == JSONValueType::OBJECT &&
        change->type == JSONValueType::OBJECT) {
      modified |= Merge(value, *change, out, depth + 1);
    } else {
      modified = modified || !duckdb::JSONEquals(value, *change);
      out.Value(*change);
    }
  }
  if (matched < changes.size) {
    for (const auto& key : changes.Keys()) {
      const auto name = key.GetString();
      if (small ? !doc.Get(name) : fields.contains(name)) {
        out.Key(name);
        out.Value(*key.Next());
        modified = true;
      }
    }
  }
  out.EndObject();
  return modified;
}

bool Flag(const JSONNode& value, std::string_view key) {
  if (value.type != JSONValueType::BOOLEAN) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("[", key, "] must be a boolean"));
  }
  return value.boolean;
}

EsResult Update(const JSONNode& request, const JSONNode* source,
                std::string_view id, JSONStringWriter& writer) {
  const JSONNode* doc = nullptr;
  const JSONNode* upsert = nullptr;
  bool use_doc = false;
  bool detect = true;
  for (const auto& key : request.Keys()) {
    const auto name = key.GetString();
    if (name == "doc") {
      doc = key.Next();
    } else if (name == "upsert") {
      upsert = key.Next();
    } else if (name == "doc_as_upsert") {
      use_doc = Flag(*key.Next(), name);
    } else if (name == "detect_noop") {
      detect = Flag(*key.Next(), name);
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("unsupported update field [", name, "]"));
    }
  }
  if (!doc || doc->type != JSONValueType::OBJECT ||
      (upsert && upsert->type != JSONValueType::OBJECT)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("update requires an object in [doc] and, if set, [upsert]"));
  }
  if (!source) {
    if (!use_doc && !upsert) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_DATA_FOUND),
                      ERR_MSG("[", id, "]: document missing"));
    }
    writer.Value(use_doc ? *doc : *upsert);
    return EsResult::Created;
  }
  if (detect && Unchanged(*source, *doc, 0)) {
    return EsResult::Noop;
  }
  return Merge(*source, *doc, writer, 0) || !detect ? EsResult::Updated
                                                    : EsResult::Noop;
}

}  // namespace

EsUpdateBatch::EsUpdateBatch(size_t count) {
  _items.reserve(count);
  _sources.reserve(count);
}

EsUpdateBatch::~EsUpdateBatch() {
  for (size_t i = 0; i < _items.size(); ++i) {
    _items[i]->source = _sources[i].original;
  }
}

void EsUpdateBatch::Add(EsWriteItem& item,
                        std::optional<std::string_view> source) {
  const auto start = _body.Size();
  try {
    const auto& request = ReadObject(_request, item.source);
    const auto* previous = source ? &ReadObject(_previous, *source) : nullptr;
    item.result = Update(request, previous, item.id, _body);
  } catch (const irs::SqlException& ex) {
    item.error = std::make_shared<duckdb::ErrorData>(ex);
  }
  if (item.error || item.result == EsResult::Noop) {
    _body.Rewind(start);
    return;
  }
  _sources.push_back({item.source, _body.Size()});
  _items.push_back(&item);
}

EsBulkInput EsUpdateBatch::Input() {
  const auto* limit =
    _body.Reserve(simdjson::SIMDJSON_PADDING) + simdjson::SIMDJSON_PADDING;
  const auto body = _body.View();
  size_t offset = 0;
  for (size_t i = 0; i < _items.size(); ++i) {
    _items[i]->source = body.substr(offset, _sources[i].end - offset);
    offset = _sources[i].end;
  }
  return {.limit = limit, .group = _items, .bytes = body.size()};
}

}  // namespace sdb::connector
