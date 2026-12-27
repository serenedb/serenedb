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

#include <absl/strings/ascii.h>
#include <simdjson.h>

#include <deque>
#include <iresearch/common/json_document.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <optional>
#include <utility>

#include "connector/functions/es_common.hpp"
#include "connector/functions/es_doc.hpp"
#include "connector/functions/es_write.hpp"

namespace sdb::connector {
namespace {

namespace ondemand = simdjson::ondemand;

[[noreturn]] IRS_NO_INLINE void ThrowNoObject() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("update requires a JSON object in the request and "
                          "in the stored document"));
}

[[noreturn]] IRS_NO_INLINE void ThrowInvalidUpdate(std::string_view index) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("failed to parse update for index [", index, "]"));
}

template<typename Json>
std::string_view TextOf(Json& json) {
  std::string_view text;
  if (json.raw_json().get(text) != simdjson::SUCCESS) {
    ThrowNoObject();
  }
  return absl::StripTrailingAsciiWhitespace(text);
}

template<typename Json>
ondemand::object ObjectOf(Json& json) {
  ondemand::object object;
  if (json.get_object().get(object) != simdjson::SUCCESS) {
    ThrowNoObject();
  }
  return object;
}

ondemand::object ParseObject(utils::JsonParser& json, std::string_view text,
                             const char* limit) {
  if (json.Parse(text, limit - text.data()) != simdjson::SUCCESS) {
    ThrowNoObject();
  }
  return ObjectOf(json.Document());
}

template<typename Visit>
void VisitFields(ondemand::object& object, Visit&& visit) {
  for (auto member : object) {
    ondemand::field field;
    if (std::move(member).get(field) != simdjson::SUCCESS) {
      ThrowNoObject();
    }
    const auto* start = field.key_raw_json_token().data();
    std::string_view name;
    if (field.unescaped_key().get(name) != simdjson::SUCCESS) {
      ThrowNoObject();
    }
    visit(name, start, field.value());
  }
}

class JsonCheck {
 public:
  bool Valid(std::string_view text, const char* limit) {
    duckdb::JSONParseError error;
    return _left.Validate(text.data(), text.size(), limit - text.data(), error);
  }

  bool Same(std::string_view left, std::string_view right) {
    if (left == right) {
      return true;
    }
    const auto one_spelling = [](std::string_view text) {
      return text.front() == '"'
               ? !text.contains('\\')
               : text.front() != '[' &&
                   text.find_first_of(".eE") == std::string_view::npos;
    };
    if (one_spelling(left) && one_spelling(right)) {
      return false;
    }
    duckdb::JSONParseError error;
    const auto* l = _left.ParseBorrowed(left.data(), left.size(), error);
    const auto* r = _right.ParseBorrowed(right.data(), right.size(), error);
    return l && r && duckdb::JSONEquals(*l, *r);
  }

 private:
  duckdb::JSONTreeParser _left{duckdb::JSONReadFlags::BIGNUM_AS_RAW};
  duckdb::JSONTreeParser _right{duckdb::JSONReadFlags::BIGNUM_AS_RAW};
};

class DocMerge {
 public:
  explicit DocMerge(JsonCheck& check) : _check{check} {}

  void Take(ondemand::object& changes) { Collect(LevelAt(0), changes); }

  std::string_view Apply(std::string_view doc, bool detect_noop,
                         const char* limit) {
    doc = absl::StripTrailingAsciiWhitespace(doc);
    if (const auto* readable =
          duckdb::JSONPaddingReadable(doc.data(), doc.size())) {
      doc = {readable, doc.size()};
    } else {
      _copy.assign(doc);
      _copy.append(simdjson::SIMDJSON_PADDING, ' ');
      doc = {_copy.data(), doc.size()};
    }
    _limit = limit;
    _doc_limit = doc.data() + doc.size() + simdjson::SIMDJSON_PADDING;
    _merged.clear();
    _kept = doc.data();
    Merge(doc, LevelAt(0), 0);
    if (_merged.empty() && detect_noop) {
      return {};
    }
    _merged.append(_kept, doc.data() + doc.size());
    const auto size = _merged.size();
    _merged.append(simdjson::SIMDJSON_PADDING, ' ');
    return {_merged.data(), size};
  }

  const char* Limit() const { return _merged.data() + _merged.size(); }

 private:
  struct Change {
    std::string_view value;
    std::string_view text;
    bool found = false;
  };
  struct Level {
    utils::JsonParser doc;
    utils::JsonParser request;
    std::vector<Change> changes;
    irs::containers::FlatHashMap<std::string_view, size_t> names;
  };

  Level& LevelAt(size_t depth) {
    constexpr size_t kMaxDepth = 20;
    if (depth > kMaxDepth) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                      ERR_MSG("update exceeds the maximum object depth"));
    }
    return depth == _levels.size() ? _levels.emplace_back() : _levels[depth];
  }

  static void Collect(Level& level, ondemand::object& changes) {
    level.changes.clear();
    level.names.clear();
    VisitFields(changes, [&](std::string_view name, const char* start,
                             ondemand::value& value) {
      const auto text = TextOf(value);
      const auto [it, added] =
        level.names.try_emplace(name, level.changes.size());
      if (!added) {
        ThrowDuplicateField(name);
      }
      level.changes.push_back(
        {.value = text, .text = {start, text.data() + text.size()}});
    });
  }

  void Merge(std::string_view doc, Level& level, size_t depth) {
    bool empty = true;
    auto fields = ParseObject(level.doc, doc, _doc_limit);
    VisitFields(
      fields, [&](std::string_view name, const char*, ondemand::value& value) {
        empty = false;
        const auto it = level.names.find(name);
        if (it == level.names.end()) {
          return;
        }
        auto& change = level.changes[it->second];
        change.found = true;
        const auto old = TextOf(value);
        if (old.starts_with('{') && change.value.starts_with('{')) {
          if (old != change.value) {
            auto& next = LevelAt(depth + 1);
            auto changes = ParseObject(next.request, change.value, _limit);
            Collect(next, changes);
            Merge(old, next, depth + 1);
          }
        } else if (!_check.Same(old, change.value)) {
          Replace(old, change.value);
        }
      });
    const std::string_view end{&doc.back(), 0};
    for (const auto& change : level.changes) {
      if (!change.found) {
        if (!std::exchange(empty, false)) {
          Replace(end, ",");
        }
        Replace(end, change.text);
      }
    }
  }

  void Replace(std::string_view old, std::string_view text) {
    _merged.append(_kept, old.data());
    _merged.append(text);
    _kept = old.data() + old.size();
  }

  JsonCheck& _check;
  std::deque<Level> _levels;
  std::string _copy;
  std::string _merged;
  const char* _limit = nullptr;
  const char* _doc_limit = nullptr;
  const char* _kept = nullptr;
};

struct UpdateRequest {
  std::string_view doc;
  std::string_view upsert;
  std::string_view source;
  bool doc_as_upsert = false;
  bool detect_noop = true;
};

UpdateRequest ReadRequest(utils::JsonParser& json, std::string_view text,
                          const char* limit, DocMerge* merge) {
  UpdateRequest out;
  auto fields = ParseObject(json, text, limit);
  VisitFields(
    fields, [&](std::string_view name, const char*, ondemand::value& value) {
      if (name == "doc" || name == "upsert") {
        if (!(name == "doc" ? out.doc : out.upsert).empty()) {
          ThrowDuplicateField(name);
        }
        ondemand::object object;
        if (value.get_object().get(object) != simdjson::SUCCESS) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("[", name, "] must be an object"));
        }
        if (name == "upsert") {
          out.upsert = TextOf(object);
        } else {
          if (merge) {
            merge->Take(object);
          }
          out.doc = TextOf(object);
        }
      } else if (name == "_source") {
        out.source = ReadEsSourceFilter(value);
      } else if (name == "doc_as_upsert" || name == "detect_noop") {
        auto& flag =
          name == "doc_as_upsert" ? out.doc_as_upsert : out.detect_noop;
        if (value.get_bool().get(flag) != simdjson::SUCCESS) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("[", name, "] must be a boolean"));
        }
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("unsupported update field [", name, "]"));
      }
    });
  if (out.doc.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("update requires [doc]"));
  }
  return out;
}

struct EsUpdateState final : duckdb::GlobalTableFunctionState {
  EsUpdateState(const EsWriteBindData& bind, const EsBulkInput& request)
    : bind{bind}, request{request}, items{request.group, *request.ids} {
    for (auto* item : request.group) {
      item->error = nullptr;
      item->result = EsResult::NotFound;
    }
  }

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
    const auto& bind = irs::utils::downCast<EsWriteBindData>(*input.bind_data);
    return std::make_unique<EsUpdateState>(
      bind, EsRequest(context, bind, "es_update_source"));
  }

  bool Write(EsWriteItem& item, std::optional<std::string_view> stored,
             duckdb::DataChunk& output, duckdb::idx_t row) {
    std::string_view written;
    try {
      if (!check.Valid(item.source, request.limit)) {
        ThrowInvalidUpdate(bind.index);
      }
      const auto update = ReadRequest(writer.json, item.source, request.limit,
                                      stored ? &merge : nullptr);
      if (stored) {
        const auto source =
          merge.Apply(*stored, update.detect_noop, request.limit);
        if (source.empty()) {
          item.result = EsResult::Noop;
          Return(item, update.source,
                 absl::StripTrailingAsciiWhitespace(*stored));
          return false;
        }
        item.result = EsResult::Updated;
        written = source;
        Return(item, update.source, source);
        writer.Write(bind, item.id, source, merge.Limit(), {}, output, row);
        return true;
      }
      const auto source = update.doc_as_upsert ? update.doc : update.upsert;
      if (source.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_DATA_FOUND),
                        ERR_MSG("[", item.id, "]: document missing"));
      }
      item.result = EsResult::Created;
      written = source;
      Return(item, update.source, source);
      writer.Write(bind, item.id, source, request.limit, request.body, output,
                   row);
      return true;
    } catch (const irs::SqlException& error) {
      FailEsDocRow(bind, item, error, output, row);
      if (error.error().errcode == ERRCODE_UNDEFINED_COLUMN) {
        request.unmapped->Add(item);
        std::string padded{written};
        padded.append(simdjson::SIMDJSON_PADDING, ' ');
        request.unmapped->updated.insert_or_assign(
          &item, EsUnmapped::Document{std::move(padded), written.size()});
      }
      return false;
    }
  }

  void Return(const EsWriteItem& item, std::string_view body,
              std::string_view source) {
    if (request.sources && request.sources->Wanted(body)) [[unlikely]] {
      request.sources->Keep(item, body, source);
    }
  }

  const EsWriteBindData& bind;
  const EsBulkInput& request;
  EsItemFinder items;
  JsonCheck check;
  DocMerge merge{check};
  EsRowWriter writer;
  size_t next = 0;
};

duckdb::OperatorResultType EsUpdateExecute(duckdb::ExecutionContext&,
                                           duckdb::TableFunctionInput& input,
                                           duckdb::DataChunk& stored,
                                           duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<EsUpdateState>(*input.global_state);
  duckdb::UnifiedVectorFormat ids;
  stored.data[0].ToUnifiedFormat(ids);
  duckdb::UnifiedVectorFormat sources;
  stored.data[1].ToUnifiedFormat(sources);
  duckdb::idx_t row = 0;
  for (duckdb::idx_t i = 0; i < stored.size(); ++i) {
    const auto id =
      ids.GetData<duckdb::string_t>()[ids.sel->get_index(i)].AsView();
    if (auto* item = state.items.Find(id)) {
      const auto at = sources.sel->get_index(i);
      row += state.Write(*item,
                         sources.validity.RowIsValid(at)
                           ? sources.GetData<duckdb::string_t>()[at].AsView()
                           : std::string_view{},
                         output, row);
    }
  }
  output.SetChildCardinality(row);
  return duckdb::OperatorResultType::NEED_MORE_INPUT;
}

duckdb::OperatorFinalizeResultType EsUpdateFinish(
  duckdb::ExecutionContext&, duckdb::TableFunctionInput& input,
  duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<EsUpdateState>(*input.global_state);
  const auto items = state.request.group;
  duckdb::idx_t row = 0;
  for (; state.next != items.size() && row != STANDARD_VECTOR_SIZE;
       ++state.next) {
    auto& item = *items[state.next];
    if (item.result == EsResult::NotFound && !item.error) {
      row += state.Write(item, std::nullopt, output, row);
    }
  }
  output.SetChildCardinality(row);
  return state.next == items.size()
           ? duckdb::OperatorFinalizeResultType::FINISHED
           : duckdb::OperatorFinalizeResultType::HAVE_MORE_OUTPUT;
}

std::unique_ptr<duckdb::FunctionData> EsUpdateBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  return BindEsWriteTarget(context, input, return_types, names);
}

}  // namespace

std::string_view EsUpsertSource(std::string_view index, std::string_view source,
                                const char* limit) {
  JsonCheck check;
  if (!check.Valid(source, limit)) {
    ThrowInvalidUpdate(index);
  }
  utils::JsonParser json;
  const auto update = ReadRequest(json, source, limit, nullptr);
  return update.doc_as_upsert ? update.doc : update.upsert;
}

void RegisterEsUpdate(duckdb::BuiltinFunctions& loader) {
  duckdb::TableFunction update{
    "es_update_source",
    {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::TABLE},
    nullptr,
    EsUpdateBind,
    EsUpdateState::Init};
  update.in_out_function = EsUpdateExecute;
  update.in_out_function_final = EsUpdateFinish;
  loader.AddFunction(std::move(update));
}

}  // namespace sdb::connector
