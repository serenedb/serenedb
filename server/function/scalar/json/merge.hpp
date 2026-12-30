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

#pragma once

#include "iresearch/utils/json/path.hpp"
#include "server/function/scalar/json/functions.hpp"

namespace duckdb {

struct JSONMergeFrame {
  const JSONNode* orig;
  uint32_t remaining;
  const JSONNode* next;
};

template<bool DEEP>
void StartJSONMerge(JSONStringWriter& writer, const JSONNode* orig,
                    const JSONNode& patch,
                    irs::TrackedVector<JSONMergeFrame>& frames) {
  if (orig && orig->type != JSONValueType::OBJECT) {
    orig = nullptr;
  }
  writer.StartObject();
  if (orig) {
    for (auto& key : orig->Keys()) {
      auto patch_val = patch.Get(key.GetString());
      if (!patch_val || (DEEP && patch_val->type == JSONValueType::JSON_NULL)) {
        writer.Key(key.GetString());
        writer.Value(*(&key + 1));
      }
    }
  }
  frames.push_back({orig, patch.size, patch.First()});
}

template<bool DEEP>
void WriteJSONMerge(JSONStringWriter& writer, const JSONNode& orig,
                    const JSONNode& patch,
                    irs::TrackedVector<JSONMergeFrame>& frames) {
  StartJSONMerge<DEEP>(writer, &orig, patch, frames);
  while (!frames.empty()) {
    auto& frame = frames.back();
    if (frame.remaining == 0) {
      writer.EndObject();
      frames.pop_back();
      continue;
    }
    frame.remaining--;
    auto& key = *frame.next;
    auto& patch_val = *(&key + 1);
    frame.next = patch_val.Next();
    if (patch_val.type == JSONValueType::JSON_NULL) {
      continue;
    }
    writer.Key(key.GetString());
    if (patch_val.type == JSONValueType::OBJECT) {
      auto orig_val = frame.orig ? frame.orig->Get(key.GetString()) : nullptr;
      if (!DEEP || (orig_val && orig_val->type == JSONValueType::OBJECT)) {
        StartJSONMerge<DEEP>(writer, orig_val, patch_val, frames);
        continue;
      }
    }
    writer.Value(patch_val);
  }
}

inline void ReadJSONMergeObjects(JSONTreeParser& parser, const Vector& input,
                                 optional_idx roots[]) {
  auto entries = input.Values<string_t>();
  JSONParseError error;
  for (idx_t i = 0; i < input.size(); i++) {
    auto entry = entries[i];
    if (!entry.IsValid()) {
      roots[i] = optional_idx();
      continue;
    }
    const auto& str = entry.GetValue();
    roots[i] = parser.ParseAppend(str.GetData(), str.GetSize(), error);
    if (!roots[i].IsValid()) {
      JSONCommon::ThrowParseError(str.GetData(), str.GetSize(), error);
    }
  }
}

template<bool DEEP>
void JSONMergeFunction(DataChunk& args, ExpressionState& state,
                       Vector& result) {
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  const auto count = args.size();
  const auto arg_count = args.data.size();

  auto roots = reinterpret_cast<optional_idx*>(
    lstate.arena.AllocateAligned(sizeof(optional_idx) * count * arg_count));
  lstate.parser.Clear();
  for (idx_t arg_idx = 0; arg_idx < arg_count; arg_idx++) {
    ReadJSONMergeObjects(lstate.parser, args.data[arg_idx],
                         roots + arg_idx * count);
  }

  auto& writer = lstate.writer;
  irs::TrackedVector<JSONMergeFrame> frames;
  auto result_data = FlatVector::Writer<string_t>(result, count);
  for (idx_t i = 0; i < count; i++) {
    idx_t first = 0;
    for (idx_t arg_idx = 0; arg_idx < arg_count; arg_idx++) {
      if (!roots[arg_idx * count + i].IsValid()) {
        first = arg_idx + 1;
      }
    }
    if (first == arg_count) {
      result_data.WriteNull();
      continue;
    }

    auto orig = lstate.parser.Node(roots[first * count + i].GetIndex());
    const JSONNode* pending = nullptr;
    for (idx_t arg_idx = first + 1; arg_idx < arg_count; arg_idx++) {
      auto patch = lstate.parser.Node(roots[arg_idx * count + i].GetIndex());
      if (DEEP && patch->type == JSONValueType::JSON_NULL) {
        continue;
      }
      if (patch->type != JSONValueType::OBJECT) {
        orig = patch;
        pending = nullptr;
        continue;
      }
      if (pending) {
        writer.Clear();
        WriteJSONMerge<DEEP>(writer, *orig, *pending, frames);
        orig = &JSONCommon::ReadDocument(
          lstate.second_parser, writer.View().data(), writer.View().size());
        pending = nullptr;
      }
      if (DEEP && orig->type != JSONValueType::OBJECT) {
        orig = patch;
        continue;
      }
      pending = patch;
    }
    if (pending) {
      result_data.WriteStringRef(JSONCommon::WriteTo(result, 0, writer, [&] {
        WriteJSONMerge<DEEP>(writer, *orig, *pending, frames);
      }));
    } else {
      result_data.WriteStringRef(JSONCommon::WriteVal(*orig, writer, result));
    }
  }
}

}  // namespace duckdb
