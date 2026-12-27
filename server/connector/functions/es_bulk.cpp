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

#include "connector/functions/es_bulk.hpp"

#include <absl/algorithm/container.h>
#include <absl/random/random.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <simdjson.h>
#include <simdutf.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <exception>
#include <iresearch/common/types/uuid.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/blocking_once.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

#include "connector/common.hpp"
#include "connector/functions/es_common.hpp"
#include "connector/functions/es_doc.hpp"
#include "pg/connection_context.hpp"
#include "server/utils/simdjson_sink.hpp"

namespace sdb::connector {
namespace {

inline constexpr size_t kBulkChunkBytes = 256 << 10;
inline constexpr size_t kMaxActionLookahead = 64;

std::string_view NextBulkLine(std::string_view body, size_t& pos) {
  const size_t start = pos;
  const size_t nl = body.find('\n', start);
  size_t end = body.size();
  if (nl == std::string_view::npos) {
    pos = body.size();
  } else {
    end = nl;
    pos = nl + 1;
  }
  auto out = body.substr(start, end - start);
  if (!out.empty() && out.back() == '\r') {
    out.remove_suffix(1);
  }
  return out;
}

size_t NextLineStart(std::string_view body, size_t pos) {
  const size_t nl = body.find('\n', pos);
  return nl == std::string_view::npos ? body.size() : nl + 1;
}

size_t LineNumber(std::string_view body, size_t pos) {
  return 1 + static_cast<size_t>(
               std::count(body.begin(), body.begin() + pos, '\n'));
}

bool HasPadding(std::string_view line, const char* limit) {
  return static_cast<size_t>(limit - line.data()) >=
         line.size() + simdjson::SIMDJSON_PADDING;
}

bool ParseInPlace(utils::JsonParser& json, std::string_view line,
                  const char* limit) {
  if (!HasPadding(line, limit)) {
    return json.Parse(line) == simdjson::SUCCESS;
  }
  return json.Parse(line, limit - line.data()) == simdjson::SUCCESS;
}

bool LooksLikeAction(utils::JsonParser& json, std::string_view line,
                     const char* limit) {
  simdjson::ondemand::object object;
  if (!ParseInPlace(json, line, limit) ||
      json.Document().get_object().get(object) != simdjson::SUCCESS) {
    return false;
  }
  for (auto field : object) {
    std::string_view key;
    if (field.unescaped_key().get(key) != simdjson::SUCCESS ||
        (key != "index" && key != "create" && key != "update" &&
         key != "delete")) {
      return false;
    }
    simdjson::ondemand::object params;
    return field.value().get_object().get(params) == simdjson::SUCCESS;
  }
  return false;
}

class EarliestFailure {
 public:
  void Resize(size_t chunks) { _errors.resize(chunks); }

  void Join() noexcept { _workers.fetch_add(1, std::memory_order_acquire); }

  bool Before(size_t chunk) const noexcept {
    return chunk < _earliest.load(std::memory_order_relaxed);
  }

  void Record(size_t chunk, std::exception_ptr error) noexcept {
    _errors[chunk] = std::move(error);
    auto earliest = _earliest.load(std::memory_order_relaxed);
    while (chunk < earliest && !_earliest.compare_exchange_weak(
                                 earliest, chunk, std::memory_order_relaxed)) {
    }
  }

  bool Leave() noexcept {
    return _workers.fetch_sub(1, std::memory_order_acq_rel) == 1;
  }

  size_t Earliest() const noexcept {
    return _earliest.load(std::memory_order_relaxed);
  }

  void Rethrow() {
    const auto earliest = Earliest();
    if (earliest < _errors.size() &&
        !_rethrown.exchange(true, std::memory_order_relaxed)) {
      std::rethrow_exception(_errors[earliest]);
    }
  }

 private:
  std::vector<std::exception_ptr> _errors;
  std::atomic<size_t> _workers{0};
  std::atomic<size_t> _earliest{std::numeric_limits<size_t>::max()};
  std::atomic<bool> _rethrown{false};
};

struct EsBulkState final : duckdb::GlobalTableFunctionState {
  std::shared_ptr<const std::string> storage;
  std::string_view body;
  const char* limit = nullptr;
  std::vector<std::vector<EsBulkItem>>* items = nullptr;
  const EsBulkInput* grouped = nullptr;
  std::string_view alias;
  size_t chunks = 0;
  std::atomic<size_t> next{0};
  std::vector<size_t> starts;
  std::vector<size_t> ends;
  EarliestFailure failure;
  irs::BlockingOnce entries_once;
  std::vector<size_t> entries;
  bool require_index = false;

  duckdb::idx_t MaxThreads() const final {
    if (grouped) {
      return std::max<size_t>(1, grouped->bytes / kInsertBytesPerWorker);
    }
    return std::clamp<size_t>(body.size() / kInsertBytesPerWorker, 1, chunks);
  }

  size_t FindEntry(size_t chunk) {
    entries_once.Call([&] {
      entries.resize(chunks);
      size_t pos = 0;
      for (size_t i = 1; i < chunks; ++i) {
        while (pos < i * kBulkChunkBytes) {
          if (!NextBulkLine(body, pos).empty()) {
            pos = NextLineStart(body, pos);
          }
        }
        entries[i] = pos;
      }
    });
    return entries[chunk];
  }

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
    const auto& data = irs::utils::downCast<EsWriteBindData>(*input.bind_data);
    auto state = std::make_unique<EsBulkState>();
    if (!data.sql_body) {
      const auto& request = EsRequest(context, data, "es_bulk_source");
      if (!request.group.empty()) {
        state->grouped = &request;
        return state;
      }
      state->require_index = request.require_index;
      state->storage = request.body;
      state->alias = request.alias;
      state->body = {state->storage->data(), request.bytes};
      state->limit = request.limit;
      state->items = request.items;
      SDB_ASSERT(state->limit >= state->body.data() + state->body.size() +
                                   simdjson::SIMDJSON_PADDING);
    } else {
      state->body = duckdb::StringValue::Get(*data.sql_body);
      state->limit = state->body.data() + state->body.size();
    }
    if (state->body.find_first_not_of("\r\n") == std::string_view::npos) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("no requests added"));
    }
    state->chunks =
      (state->body.size() + kBulkChunkBytes - 1) / kBulkChunkBytes;
    state->starts.resize(state->chunks);
    state->ends.resize(state->chunks);
    state->failure.Resize(state->chunks);
    if (state->items) {
      state->items->assign(state->chunks, {});
    }
    return state;
  }
};

size_t FirstEntryStart(EsBulkState& state, size_t lo, utils::JsonParser& json) {
  const auto body = state.body;
  if (lo == 0) {
    return 0;
  }
  const size_t first = body[lo - 1] == '\n' ? lo : NextLineStart(body, lo);
  if (first >= body.size()) {
    return body.size();
  }
  size_t pos = first;
  for (size_t line = 0; line < kMaxActionLookahead; ++line) {
    if (pos >= body.size()) {
      return (line - 1) % 2 == 1 ? first : NextLineStart(body, first);
    }
    const auto current = NextBulkLine(body, pos);
    if (current.empty()) {
      return line % 2 == 0 ? first : NextLineStart(body, first);
    }
    if (!LooksLikeAction(json, current, state.limit)) {
      return line % 2 == 1 ? first : NextLineStart(body, first);
    }
  }
  return state.FindEntry(lo / kBulkChunkBytes);
}

struct BulkIds {
  static constexpr size_t kCount = 16;
  std::array<char, kCount * kEsDocIdSize> ids{};
  size_t count = 0;
  uint64_t prefix = 0;
  std::optional<absl::InsecureBitGen> generator;

  std::string_view Next() {
    const size_t slot = count % kCount;
    if (slot == 0) {
      auto& random = generator ? *generator : generator.emplace();
      if (count == 0) {
        prefix = random();
      }
      std::array<char, 15 * kCount> bytes;
      for (size_t i = 0; i < bytes.size(); i += 15) {
        const std::array suffix{random(), random()};
        std::memcpy(bytes.data() + i, &prefix, 3);
        std::memcpy(bytes.data() + i + 3, suffix.data(), 12);
      }
      const auto size = simdutf::binary_to_base64(
        bytes.data(), bytes.size(), ids.data(), simdutf::base64_url);
      SDB_ASSERT(size == ids.size());
    }
    ++count;
    return {ids.data() + slot * kEsDocIdSize, kEsDocIdSize};
  }
};

struct CachedBulkAction {
  std::string_view prefix;
  std::string_view suffix;
  EsAction kind = EsAction::Index;

  void Remember(std::string_view line, const EsWriteItem& item,
                std::string_view id_token, const char* limit) {
    *this = {.kind = item.action};
    if (item.error) {
      return;
    }
    if (item.id.empty()) {
      prefix = line;
    } else if (!id_token.empty() && HasPadding(line, limit)) {
      const size_t offset = id_token.data() - line.data();
      prefix = line.substr(0, offset);
      suffix = line.substr(offset + id_token.size());
    }
  }

  IRS_FORCE_INLINE bool Match(std::string_view line, std::string_view& id,
                              bool validate_id = true) const {
    if (suffix.empty()) {
      return line == prefix;
    }
    if (!absl::ConsumePrefix(&line, prefix) ||
        !absl::ConsumeSuffix(&line, suffix) || line.empty() ||
        !absl::c_all_of(line, [](unsigned char ch) {
          return absl::ascii_isprint(ch) && ch != '"' && ch != '\\';
        })) {
      return false;
    }
    if (validate_id) {
      ValidateEsDocId(line);
    }
    id = line;
    return true;
  }
};

struct EsBulkLocalState final : duckdb::LocalTableFunctionState {
  size_t chunk = 0;
  size_t pos = 0;
  size_t end = 0;
  std::vector<EsBulkItem>* items = nullptr;
  utils::JsonParser action_json;
  EsRowWriter doc;
  BulkIds generated;
  CachedBulkAction action;
  CachedBulkAction alternate;
  bool active = false;
  bool joined = false;

  static std::unique_ptr<duckdb::LocalTableFunctionState> Init(
    duckdb::ExecutionContext&, duckdb::TableFunctionInitInput&,
    duckdb::GlobalTableFunctionState*) {
    return std::make_unique<EsBulkLocalState>();
  }
};

duckdb::OperatorPartitionData EsBulkPartitionData(
  duckdb::ClientContext&, duckdb::TableFunctionGetPartitionInput& input) {
  if (input.partition_info.RequiresPartitionColumns()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("es_bulk: partition columns are not supported"));
  }
  return duckdb::OperatorPartitionData{
    irs::utils::downCast<EsBulkLocalState>(*input.local_state).chunk};
}

[[noreturn]] IRS_NO_INLINE void ThrowMalformedAction(size_t line,
                                                     std::string_view detail) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Malformed action/metadata line [", line, "]: ", detail));
}

std::unique_ptr<duckdb::FunctionData> EsBulkBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindEsWriteTarget(context, input, return_types, names);
  if (input.inputs[1].IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("es_bulk body cannot be NULL"));
  }
  const auto& value = data->SetSqlBody(input.inputs[1]);
  const auto& body = duckdb::StringValue::Get(value);
  if (body.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("no requests added"));
  }
  if (EsBulkIsParallel(body.size())) {
    input.table_function.get_partition_data = EsBulkPartitionData;
  }
  return data;
}

std::unique_ptr<duckdb::FunctionData> EsBulkSourceBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindEsWriteTarget(context, input, return_types, names);
  if (input.inputs.size() > 1 && input.inputs[1].GetValue<bool>()) {
    input.table_function.get_partition_data = EsBulkPartitionData;
  }
  return data;
}

[[noreturn]] IRS_NO_INLINE void ThrowMalformedAction(std::string_view before,
                                                     std::string_view detail) {
  ThrowMalformedAction(LineNumber(before, before.size()), detail);
}

std::string_view ReadActionString(duckdb::ArenaAllocator* arena,
                                  simdjson::ondemand::value value,
                                  std::string_view before, bool id) {
  const auto token = value.raw_json_token();
  if (id && !token.empty() && token.front() != '"') {
    using JsonType = simdjson::ondemand::json_type;
    JsonType type;
    if (value.type().get(type) == simdjson::SUCCESS &&
        (type == JsonType::number || type == JsonType::boolean) &&
        IsJson(value)) {
      return token.substr(0, token.find_first_of(" \t\r"));
    }
  }
  std::string_view decoded;
  if (value.get_string().get(decoded) != simdjson::SUCCESS) {
    ThrowMalformedAction(
      before, id ? "_id must be a scalar" : "_index must be a string");
  }
  if (!arena) {
    return decoded;
  }
  if (token.size() >= decoded.size() + 2 && token[decoded.size() + 1] == '"' &&
      token.substr(1, decoded.size()) == decoded) {
    return token.substr(1, decoded.size());
  }
  auto* bytes = duckdb::char_ptr_cast(arena->Allocate(decoded.size()));
  std::memcpy(bytes, decoded.data(), decoded.size());
  return {bytes, decoded.size()};
}

std::string_view ParseAction(duckdb::ArenaAllocator* arena, EsWriteItem& item,
                             utils::JsonParser& json, std::string_view before,
                             bool mutations, std::string_view* filter) {
  std::string_view id_token;
  simdjson::ondemand::object object;
  if (json.Document().get_object().get(object) != simdjson::SUCCESS) {
    ThrowMalformedAction(before, "expected a JSON object");
  }
  bool seen = false;
  for (auto action : object) {
    std::string_view key;
    if (seen || action.unescaped_key().get(key) != simdjson::SUCCESS) {
      ThrowMalformedAction(before, "expected a single action");
    }
    seen = true;
    if (key == "create") {
      item.action = EsAction::Create;
    } else if (mutations && key == "delete") {
      item.action = EsAction::Delete;
    } else if (mutations && key == "update") {
      item.action = EsAction::Update;
    } else if (key != "index") {
      ThrowMalformedAction(
        before,
        absl::StrCat(
          mutations
            ? "expected one of [create, delete, index, update] but found ["
            : "expected one of [create, index] but found [",
          key, "]"));
    }
    simdjson::ondemand::object params;
    if (action.value().get_object().get(params) != simdjson::SUCCESS) {
      ThrowMalformedAction(before, "expected an object value");
    }
    for (auto param : params) {
      std::string_view name;
      simdjson::ondemand::value value;
      if (param.unescaped_key().get(name) != simdjson::SUCCESS ||
          param.value().get(value) != simdjson::SUCCESS) {
        ThrowMalformedAction(before, "malformed parameters");
      }
      if (mutations && IsJsonNull(value)) {
        continue;
      }
      if (name == "_id") {
        id_token = value.raw_json_token();
        item.id = ReadActionString(arena, value, before, true);
        if (item.action == EsAction::Delete) {
          continue;
        }
        try {
          ValidateEsDocId(item.id);
        } catch (const irs::SqlException& ex) {
          if (!mutations || !item.id.empty()) {
            throw;
          }
          item.error = std::make_shared<duckdb::ErrorData>(ex);
        }
      } else if (name == "_index") {
        const auto index = ReadActionString(arena, value, before, false);
        if (!mutations && index != item.index) {
          ThrowMalformedAction(
            before, absl::StrCat("_index must match the request index [",
                                 item.index, "]"));
        }
        item.index = index;
      } else if (mutations && name == "require_alias") {
        if (value.get_bool().get(item.require_alias) != simdjson::SUCCESS) {
          ThrowMalformedAction(before, "require_alias must be a boolean");
        }
      } else if (mutations &&
                 (name == "if_seq_no" || name == "if_primary_term")) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_EXCEPTION),
                        ERR_MSG("conditional writes are not supported"));
      } else if (mutations && name == "_source") {
        const auto given = ReadEsSourceFilter(value);
        if (given.starts_with('[')) {
          ThrowMalformedAction(before,
                               "expected a simple value for field [_source] "
                               "but found [START_ARRAY]");
        }
        if (filter && item.action == EsAction::Update) {
          *filter = given;
        }
      } else if (mutations && name != "routing" && name != "_type" &&
                 name != "retry_on_conflict") {
        ThrowMalformedAction(before,
                             absl::StrCat("unknown parameter [", name, "]"));
      }
    }
  }
  if (!seen || !json.Document().at_end()) {
    ThrowMalformedAction(before, "expected a single action");
  }
  if (item.index.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_EXCEPTION),
                    ERR_MSG("index is missing"));
  }
  if (!id_token.empty() && id_token.front() == '"') {
    return id_token.substr(1, id_token.rfind('"') - 1);
  }
  return {};
}

void WriteGroupedRows(EsBulkState& state, EsBulkLocalState& local,
                      const EsWriteBindData& data, duckdb::DataChunk& output) {
  const auto count = state.grouped->group.size();
  duckdb::idx_t row = 0;
  while (row == 0) {
    const auto start =
      state.next.fetch_add(STANDARD_VECTOR_SIZE, std::memory_order_relaxed);
    if (start >= count) {
      break;
    }
    local.chunk = start / STANDARD_VECTOR_SIZE;
    const auto end = std::min(count, start + STANDARD_VECTOR_SIZE);
    for (size_t i = start; i < end; ++i) {
      auto& item = *state.grouped->group[i];
      if (item.error) {
        continue;
      }
      try {
        local.doc.Write(data, item.id, item.source, state.grouped->limit,
                        state.grouped->body, output, row);
        ++row;
      } catch (const irs::SqlException& error) {
        const auto code = error.error().errcode;
        if (code != ERRCODE_INVALID_TEXT_REPRESENTATION &&
            code != ERRCODE_INVALID_COLUMN_DEFINITION &&
            code != ERRCODE_UNDEFINED_COLUMN) {
          throw;
        }
        FailEsDocRow(data, item, error, output, row);
        if (code == ERRCODE_UNDEFINED_COLUMN) {
          state.grouped->unmapped->Add(item);
        }
      }
    }
  }
  output.SetChildCardinality(row);
}

bool WriteBulkPair(EsBulkLocalState& local, const EsWriteBindData& data,
                   const EsBulkState& state, duckdb::DataChunk& output,
                   duckdb::idx_t row) {
  const auto body = state.body;
  const size_t action_pos = local.pos;
  const auto action_line = NextBulkLine(body, local.pos);
  if (action_line.empty()) {
    return false;
  }
  std::string_view id;
  std::string_view id_token;
  auto* action = &local.action;
  if (!action->Match(action_line, id)) {
    if (local.alternate.Match(action_line, id)) {
      action = &local.alternate;
    } else {
      if (!ParseInPlace(local.action_json, action_line, state.limit)) {
        ThrowMalformedAction(LineNumber(body, action_pos),
                             "expected a JSON object");
      }
      EsWriteItem item{.index = state.require_index
                                  ? std::string_view{}
                                  : std::string_view{data.index}};
      id_token =
        ParseAction(nullptr, item, local.action_json,
                    body.substr(0, action_pos), !!state.items, nullptr);
      if (state.items &&
          (item.error || item.action == EsAction::Delete ||
           item.action == EsAction::Update || item.require_alias ||
           (item.index != data.index && item.index != state.alias))) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_EXCEPTION),
                        ERR_MSG("bulk request requires multiple write groups"));
      }
      id = item.id;
      local.alternate = *action;
      action->Remember(action_line, item, id_token, state.limit);
    }
  }

  if (local.pos >= body.size()) {
    ThrowMalformedAction(LineNumber(body, action_pos) + 1,
                         "document is missing");
  }
  const size_t doc_pos = local.pos;
  const auto doc_line = NextBulkLine(body, local.pos);
  if (!ParseInPlace(local.doc.json, doc_line, state.limit)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("failed to parse document on line [", LineNumber(body, doc_pos),
              "] for index [", data.index, "]"));
  }
  const bool generated = id.empty();
  if (generated) {
    id = local.generated.Next();
  }
  WriteEsDocRow(data, local.doc.fields, local.doc.json.Document(), id, doc_line,
                output, row, state.storage);

  if (auto* items = local.items) {
    if (items->empty()) {
      const auto bytes = local.pos - action_pos;
      const auto rows = 1 + (local.end - action_pos - 1) / bytes;
      items->reserve(std::min<size_t>(rows, STANDARD_VECTOR_SIZE));
    }
    auto& item = items->emplace_back();
    item.create = action->kind == EsAction::Create;
    if (generated) {
      std::memcpy(item.generated.data(), id.data(), item.generated.size());
    } else {
      item.id = id_token.empty() ? id : id_token;
    }
  }
  return true;
}

[[noreturn]] IRS_NO_INLINE void ThrowFirstError(EsBulkLocalState& local,
                                                const EsWriteBindData& data,
                                                const EsBulkState& state,
                                                size_t pos,
                                                duckdb::DataChunk& output) {
  local.items = nullptr;
  local.pos = pos;
  while (local.pos < state.body.size()) {
    output.Reset();
    WriteBulkPair(local, data, state, output, 0);
  }
  ThrowMalformedAction(LineNumber(state.body, pos), "expected an action");
}

bool Claim(EsBulkState& state, EsBulkLocalState& local,
           const EsWriteBindData& data, duckdb::DataChunk& output) {
  if (!local.joined) {
    state.failure.Join();
    local.joined = true;
  }
  for (;;) {
    const size_t chunk = state.next.fetch_add(1, std::memory_order_relaxed);
    if (chunk >= state.chunks || !state.failure.Before(chunk)) {
      break;
    }
    const size_t lo = chunk * kBulkChunkBytes;
    local.chunk = chunk;
    local.end = std::min(state.body.size(), lo + kBulkChunkBytes);
    local.pos = FirstEntryStart(state, lo, local.action_json);
    state.starts[chunk] = local.pos;
    if (local.pos >= local.end) {
      state.ends[chunk] = local.pos;
      continue;
    }
    local.items = state.items ? &(*state.items)[chunk] : nullptr;
    local.active = true;
    return true;
  }
  local.joined = false;
  if (state.failure.Leave()) {
    const size_t earliest = std::min(state.failure.Earliest(), state.chunks);
    for (size_t chunk = 1; chunk < earliest; ++chunk) {
      if (state.ends[chunk - 1] != state.starts[chunk]) {
        ThrowFirstError(local, data, state, state.ends[chunk - 1], output);
      }
    }
    state.failure.Rethrow();
  }
  return false;
}

void EsBulkExecute(duckdb::ClientContext&, duckdb::TableFunctionInput& input,
                   duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<EsBulkState>(*input.global_state);
  auto& local = irs::utils::downCast<EsBulkLocalState>(*input.local_state);
  const auto& data = irs::utils::downCast<EsWriteBindData>(*input.bind_data);

  if (state.grouped) {
    WriteGroupedRows(state, local, data, output);
    return;
  }
  if (local.active && !state.failure.Before(local.chunk)) {
    local.pos = local.end;
  }
  duckdb::idx_t row = 0;
  while (row < STANDARD_VECTOR_SIZE) {
    if (local.pos >= local.end) {
      if (local.active) {
        state.ends[local.chunk] = local.pos;
        local.active = false;
      }
      if (row != 0 || !Claim(state, local, data, output)) {
        break;
      }
      continue;
    }
    try {
      row += WriteBulkPair(local, data, state, output, row);
    } catch (...) {
      state.failure.Record(local.chunk, std::current_exception());
      local.pos = local.end;
    }
  }
  output.SetChildCardinality(row);
}

}  // namespace

const std::shared_ptr<const duckdb::ErrorData>& EsUnmapped::Error() {
  static const std::shared_ptr<const duckdb::ErrorData> kError =
    std::make_shared<duckdb::ErrorData>(irs::SqlException{
      SQL_ERROR_DATA(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
                     ERR_MSG("the mapping is being changed by other writes")),
      std::source_location::current()});
  return kError;
}

void EsBatch::Parse(duckdb::ClientContext& context, std::string_view index,
                    std::string_view body, size_t capacity,
                    bool require_alias) {
  if (!body.empty() && body.back() != '\n') {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The bulk request must be terminated by a newline"));
  }
  const auto lines = static_cast<size_t>(absl::c_count(body, '\n'));
  items.reserve(body.starts_with(R"({"delete":)") ? lines : (lines + 1) / 2);
  auto& arena = storage.emplace(duckdb::BufferAllocator::Get(context));
  utils::JsonParser json;
  struct Entry {
    CachedBulkAction action;
    std::string_view index;
    bool require_alias;
  };
  std::array<Entry, magic_enum::enum_count<EsAction>()> cached;
  std::vector<std::pair<size_t, std::string>> filters;
  BulkIds generated;
  size_t line = 0;
  size_t pos = 0;
  while (pos < body.size()) {
    ++line;
    const auto start = pos;
    const auto action = NextBulkLine(body, pos);
    if (action.empty()) {
      continue;
    }
    auto& item = items.emplace_back();
    const auto found = absl::c_find_if(cached, [&](const auto& entry) {
      return entry.action.Match(action, item.id,
                                entry.action.kind != EsAction::Delete);
    });
    if (found != cached.end()) {
      item.action = found->action.kind;
      item.index = found->index;
      item.require_alias = found->require_alias;
    } else {
      if (json.Parse(action, capacity - start) != simdjson::SUCCESS) {
        ThrowMalformedAction(line, "expected a JSON object");
      }
      item.index = index;
      item.require_alias = require_alias;
      std::string_view filter;
      const auto token =
        ParseAction(&arena, item, json, body.substr(0, start), true, &filter);
      item.require_alias &= item.action != EsAction::Delete;
      needs_resolving |=
        item.require_alias || item.index != items.front().index;
      if (filter.empty()) {
        auto& entry = cached[std::to_underlying(item.action)];
        entry.action.Remember(action, item, token, body.data() + capacity);
        entry.index = item.index;
        entry.require_alias = item.require_alias;
      } else {
        filters.emplace_back(items.size() - 1, filter);
      }
    }
    if (item.id.empty() && !item.error) {
      if (item.action == EsAction::Delete || item.action == EsAction::Update) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_EXCEPTION),
                        ERR_MSG("id is missing"));
      }
      const auto id = generated.Next();
      auto* bytes = duckdb::char_ptr_cast(arena.Allocate(id.size()));
      std::memcpy(bytes, id.data(), id.size());
      item.id = {bytes, id.size()};
      item.generated = true;
    }
    if (item.action != EsAction::Delete) {
      if (pos == body.size()) {
        ThrowMalformedAction(line + 1, "document is missing");
      }
      item.source = NextBulkLine(body, pos);
      ++line;
    }
    item.wire_bytes = static_cast<uint32_t>(pos - start);
  }
  if (items.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_EXCEPTION),
                    ERR_MSG("no requests added"));
  }
  for (auto& [position, filter] : filters) {
    sources.items[&items[position]].filter = std::move(filter);
  }
}

std::string_view ReadEsSourceFilter(simdjson::ondemand::value value) {
  using JsonType = simdjson::ondemand::json_type;
  const auto refuse = [](std::string_view what) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("[_source] ", what));
  };
  const auto are_strings = [](simdjson::ondemand::array array) {
    for (auto element : array) {
      if (element.get_string().error() != simdjson::SUCCESS) {
        return false;
      }
    }
    return true;
  };
  try {
    switch (value.type()) {
      case JsonType::boolean:
      case JsonType::string:
        return absl::StripTrailingAsciiWhitespace(value.raw_json_token());
      case JsonType::array: {
        simdjson::ondemand::array array = value.get_array();
        if (!are_strings(array)) {
          refuse("must name fields");
        }
        array.reset();
        return array.raw_json();
      }
      case JsonType::object: {
        simdjson::ondemand::object object = value.get_object();
        for (auto entry : object) {
          const std::string_view key = entry.unescaped_key();
          simdjson::ondemand::value paths = entry.value();
          if (key != "includes" && key != "include" && key != "excludes" &&
              key != "exclude") {
            refuse(absl::StrCat("parameter [", key, "] is not supported yet"));
          }
          if (paths.type() == JsonType::array
                ? !are_strings(paths.get_array())
                : paths.get_string().error() != simdjson::SUCCESS) {
            refuse("must name fields");
          }
        }
        object.reset();
        return object.raw_json();
      }
      default:
        refuse("must be a boolean, a string, an array or an object");
    }
  } catch (const simdjson::simdjson_error&) {
    refuse("is malformed");
  }
  return {};
}

void EsUpdatedSources::Keep(const EsWriteItem& item, std::string_view body,
                            std::string_view source) {
  auto it = items.find(&item);
  const bool own = it != items.end() && !it->second.filter.empty();
  if (!body.empty() && (body_wins || (!all && !own))) {
    it = items.try_emplace(&item).first;
    it->second.filter = body;
  } else if (all) {
    it = items.try_emplace(&item).first;
  }
  if (it != items.end()) {
    it->second.source = source;
  }
}

std::string_view GenerateEsDocId(std::array<char, kEsDocIdSize>& out) {
  // ES-style ids: 20 chars of unpadded base64url. 15 bytes from a v4 UUID
  // (the few fixed version bits are an acceptable entropy loss).
  const auto uuid = duckdb::UUID::GenerateRandomUUID();
  char bytes[15];
  std::memcpy(bytes, &uuid.lower, 8);
  std::memcpy(bytes + 8, &uuid.upper, 7);
  const size_t size = simdutf::binary_to_base64(bytes, sizeof bytes, out.data(),
                                                simdutf::base64_url);
  SDB_ASSERT(size == out.size());
  return {out.data(), size};
}

bool EsBulkIsParallel(size_t body_size) noexcept {
  return body_size / kInsertBytesPerWorker >= 2;
}

void RegisterEsBulk(duckdb::BuiltinFunctions& loader) {
  const auto kVarchar = duckdb::LogicalType::VARCHAR;

  duckdb::TableFunction bulk{"es_bulk",         {kVarchar, kVarchar},
                             EsBulkExecute,     EsBulkBind,
                             EsBulkState::Init, EsBulkLocalState::Init};
  loader.AddFunction(std::move(bulk));
  for (auto arguments : {std::vector<duckdb::LogicalType>{kVarchar},
                         std::vector<duckdb::LogicalType>{
                           kVarchar, duckdb::LogicalType::BOOLEAN}}) {
    loader.AddFunction(duckdb::TableFunction{
      "es_bulk_source", std::move(arguments), EsBulkExecute, EsBulkSourceBind,
      EsBulkState::Init, EsBulkLocalState::Init});
  }
}

}  // namespace sdb::connector
