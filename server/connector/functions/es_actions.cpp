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

#include <simdjson.h>

#include <algorithm>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/enum_name.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <string_view>
#include <utility>

#include "connector/common.hpp"
#include "connector/functions/es_bulk.hpp"
#include "connector/functions/es_common.hpp"
#include "connector/functions/es_write.hpp"

namespace sdb::connector {
namespace {

struct EsActionsState final : duckdb::GlobalTableFunctionState {
  EsBatch batch;
  std::vector<int64_t> starts;
  size_t position = 0;

  template<bool Apply>
  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
    const auto& data = irs::utils::downCast<EsIndexBindData>(*input.bind_data);
    auto state = std::make_unique<EsActionsState>();
    const std::string_view padded{data.body};
    state->batch.Parse(
      context, data.index,
      padded.substr(0, padded.size() - simdjson::SIMDJSON_PADDING),
      padded.size());
    if constexpr (Apply) {
      return state;
    }
    auto& items = state->batch.items;
    state->starts.resize(items.size());
    EsWriteGroups groups{items};
    while (auto* group = groups.Next()) {
      const auto parts = {&group->inserts.items, &group->creates.items,
                          &group->deletes};
      const auto* first = items.data() + items.size();
      for (const auto* part : parts) {
        if (!part->empty() && part->front() < first) {
          first = part->front();
        }
      }
      for (const auto* part : parts) {
        for (const auto* item : *part) {
          state->starts[item - items.data()] = first - items.data() + 1;
        }
      }
    }
    return state;
  }
};

template<bool Apply>
std::unique_ptr<duckdb::FunctionData> EsActionsBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindEsIndexArgs(context, input);
  if (input.inputs[1].IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("bulk body cannot be NULL"));
  }
  irs::utils::downCast<EsIndexBindData>(*data).body.append(
    simdjson::SIMDJSON_PADDING, ' ');
  if constexpr (!Apply) {
    names = {"ordinal", "action",      "_index", "_id",
             "_source", "batch_start", "error"};
    return_types = {duckdb::LogicalType::BIGINT,  duckdb::LogicalType::VARCHAR,
                    duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR,
                    duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BIGINT,
                    duckdb::LogicalType::VARCHAR};
    return data;
  }
  if (input.binder) {
    auto& properties = input.binder->GetStatementProperties();
    properties.parallel_unsafe = true;
    properties.Writes(0);
  }
  names = {"ordinal", "action", "_index", "_id", "result", "error"};
  return_types = {duckdb::LogicalType::BIGINT,  duckdb::LogicalType::VARCHAR,
                  duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR,
                  duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR};
  return data;
}

template<bool Apply>
void EsActionsExecute(duckdb::ClientContext& context,
                      duckdb::TableFunctionInput& input,
                      duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<EsActionsState>(*input.global_state);
  if (Apply && state.position == 0) {
    const auto& data = irs::utils::downCast<EsIndexBindData>(*input.bind_data);
    ApplyEsWrites(context, data.scope.get(), state.batch.items,
                  data.body.data() + data.body.size());
  }
  const auto& items = state.batch.items;
  const auto count =
    std::min<size_t>(items.size() - state.position, STANDARD_VECTOR_SIZE);
  auto* ordinal = duckdb::FlatVector::GetDataMutable<int64_t>(output.data[0]);
  auto& errors = output.data.back();
  for (size_t row = 0; row < count; ++row, ++state.position) {
    const auto& item = items[state.position];
    ordinal[row] = static_cast<int64_t>(state.position + 1);
    SetString(output.data[1], row, irs::SnakeCaseName(item.action));
    SetString(output.data[2], row, item.index);
    SetString(output.data[3], row, item.id);
    if constexpr (Apply) {
      if (item.error) {
        duckdb::FlatVector::ValidityMutable(output.data[4]).SetInvalid(row);
      } else {
        SetString(output.data[4], row, irs::SnakeCaseName(item.result));
      }
    } else if (item.action == EsAction::Delete) {
      duckdb::FlatVector::ValidityMutable(output.data[4]).SetInvalid(row);
    } else {
      SetString(output.data[4], row, item.source);
    }
    if (item.error) {
      if constexpr (!Apply) {
        duckdb::FlatVector::ValidityMutable(output.data[5]).SetInvalid(row);
      }
      SetString(errors, row, irs::pg::ToSqlError(*item.error).errmsg);
    } else {
      if constexpr (!Apply) {
        duckdb::FlatVector::GetDataMutable<int64_t>(output.data[5])[row] =
          state.starts[state.position];
      }
      duckdb::FlatVector::ValidityMutable(errors).SetInvalid(row);
    }
  }
  output.SetChildCardinality(count);
}

}  // namespace

bool EsWriteGroup::AddId(EsWriteItem& item, size_t capacity) {
  if (ids.empty()) {
    const auto order =
      std::pair{item.id.size(), item.id} <=> std::pair{last_id.size(), last_id};
    if (order > 0) {
      last_id = item.id;
      return true;
    }
    if (order == 0) {
      return false;
    }
    ids.reserve(std::max(capacity, inserts.items.size() + creates.items.size() +
                                     deletes.size() + 1));
    for (const auto* part : {&inserts.items, &creates.items, &deletes}) {
      for (auto* previous : *part) {
        if (!previous->generated) {
          ids.emplace(previous->id, previous);
        }
      }
    }
  }
  return ids.emplace(item.id, &item).second;
}

EsWriteGroup* EsWriteGroups::Next() {
  if (_next) {
    return *_next == _other.end() ? nullptr : (*_next)++->second.get();
  }
  if (_full) {
    for (auto* part : {&_full->inserts, &_full->creates}) {
      part->items.clear();
      part->bytes = 0;
    }
    _full->deletes.clear();
    _full->ids.clear();
    _full->last_id = {};
  }
  for (; _position < _items.size(); ++_position) {
    auto& item = _items[_position];
    if (item.error) {
      continue;
    }
    auto& group = [&]() -> EsWriteGroup& {
      if (item.index == _items.front().index) {
        return _first;
      }
      auto& slot = _other[item.index];
      if (!slot) {
        slot = std::make_unique<EsWriteGroup>();
      }
      return *slot;
    }();
    const auto capacity =
      &group == &_first ? std::min<size_t>(_items.size(), STANDARD_VECTOR_SIZE)
                        : 0;
    if (!item.generated && !group.AddId(item, capacity)) {
      _full = &group;
      return _full;
    }
    if (item.action == EsAction::Delete) {
      group.deletes.push_back(&item);
    } else {
      auto& part =
        item.action == EsAction::Create ? group.creates : group.inserts;
      part.items.push_back(&item);
      part.bytes += item.wire_bytes;
    }
  }
  _next = _other.begin();
  return &_first;
}

void RegisterEsActions(duckdb::BuiltinFunctions& loader) {
  const auto kVarchar = duckdb::LogicalType::VARCHAR;

  loader.AddFunction(duckdb::TableFunction{"sdb_es_bulk_actions",
                                           {kVarchar, kVarchar},
                                           EsActionsExecute<false>,
                                           EsActionsBind<false>,
                                           EsActionsState::Init<false>});
  loader.AddFunction(duckdb::TableFunction{"sdb_es_apply_bulk",
                                           {kVarchar, kVarchar},
                                           EsActionsExecute<true>,
                                           EsActionsBind<true>,
                                           EsActionsState::Init<true>});
}

}  // namespace sdb::connector
