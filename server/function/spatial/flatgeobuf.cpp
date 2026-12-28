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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/geo/hilbert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/formats/flatgeobuf/feature.hpp"
#include "server/formats/flatgeobuf/output.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/spatial/features.hpp"
#include "server/function/spatial/functions.hpp"

namespace duckdb {
namespace {

namespace fgb = irs::flatgeobuf;

struct FlatGeobufData final : FunctionData {
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<FlatGeobufData>(*this);
  }

  bool Equals(const FunctionData& other_data) const final {
    const auto& other = downCast<FlatGeobufData>(other_data);
    return names == other.names && fields == other.fields &&
           geometry == other.geometry && with_index == other.with_index;
  }

  fgb::Header header;
  std::vector<std::string> names;
  std::vector<uint16_t> fields;
  uint16_t geometry = 0;
  bool with_index = false;
};

std::unique_ptr<FunctionData> BindFlatGeobuf(
  BindAggregateFunctionInput& input) {
  auto data = std::make_unique<FlatGeobufData>();
  const auto constant = [&](idx_t at) {
    return at < input.GetArguments().size() ? input.GetConstant(at) : Value{};
  };
  if (const auto index = constant(1); !index.IsNull()) {
    data->with_index = BooleanValue::Get(index);
  }
  auto columns = BindFeatures(input, "ST_AsFlatGeobuf", constant(2), Value{},
                              fgb::WrittenAs);
  const auto fields =
    StructType::GetChildTypes(input.GetArguments()[0]->GetReturnType());
  for (uint16_t at = 0; at != fields.size(); ++at) {
    const auto& type = fields[at].second;
    if (columns.kinds[at] == PropertyKind::Geometry) {
      data->geometry = at;
      fgb::SetSystem(type, data->header);
      continue;
    }
    data->fields.push_back(at);
    data->header.columns.push_back(
      {.name = columns.names[at], .type = fgb::ColumnTypeOf(type)});
  }
  data->names = std::move(columns.names);
  return data;
}

struct Features {
  fgb::Output output;
  irs::ScratchVector<std::byte> bytes;
};

struct State {
  Features* features;
};

idx_t StateSize(AggregateStateInput&) { return sizeof(State); }

void StartStates(AggregateStateInput&, data_ptr_t* states, idx_t count) {
  for (idx_t at = 0; at != count; ++at) {
    new (states[at]) State{.features = nullptr};
  }
}

void DestroyStates(Vector& states_vector, AggregateInputData&, idx_t count) {
  const auto states = states_vector.Values<State*>();
  for (idx_t at = 0; at != count; ++at) {
    delete std::exchange(states[at].GetValue()->features, nullptr);
  }
}

void AddFeatures(Vector inputs[], AggregateInputData& input, idx_t,
                 Vector& states_vector, idx_t count) {
  const auto& data = downCast<FlatGeobufData>(*input.bind_data);
  UnifiedVectorFormat rows;
  inputs[0].ToUnifiedFormat(rows);
  const auto& fields = StructVector::GetEntries(inputs[0]);
  const irs::geo::GeometryRows shapes{fields[data.geometry]};
  fgb::FeatureEncoder encoder;
  encoder.SetColumns(fields, data.fields);
  const auto states = states_vector.Values<State*>();
  for (idx_t row = 0; row != count; ++row) {
    const auto at = rows.sel->get_index(row);
    if (!rows.validity.RowIsValid(at)) {
      continue;
    }
    auto& state = *states[row].GetValue();
    if (!state.features) {
      state.features = new Features;
    }
    const irs::geo::GeometryRow shape{shapes, at};
    state.features->output.AddRow(encoder,
                                  shapes.IsValid(at) ? &shape : nullptr, at,
                                  state.features->bytes);
  }
}

void CombineStates(Vector& from_vector, Vector& to_vector,
                   AggregateInputData& input, idx_t count) {
  const auto from = from_vector.Values<State*>();
  const auto to = to_vector.Values<State*>();
  const bool may_take =
    input.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE;
  for (idx_t at = 0; at != count; ++at) {
    auto& source = *from[at].GetValue();
    auto& target = *to[at].GetValue();
    if (!source.features) {
      continue;
    }
    if (!target.features && may_take) {
      target.features = std::exchange(source.features, nullptr);
      continue;
    }
    if (!target.features) {
      target.features = new Features;
    }
    target.features->output.Add(source.features->output);
    auto& bytes = target.features->bytes;
    bytes.insert(bytes.end(), source.features->bytes.begin(),
                 source.features->bytes.end());
  }
}

struct Place {
  uint32_t code;
  uint32_t leaf;
};

std::vector<Place> AlongTheCurve(const fgb::Output& output) {
  const auto& [offset, low, high] = output.summary.box;
  const auto cell = [&](const fgb::Node& leaf, size_t axis) {
    const auto center = (leaf.low[axis] + leaf.high[axis]) / 2;
    const auto place =
      (center - low[axis]) * irs::geo::HilbertScale(low[axis], high[axis]);
    return place >= 0 ? static_cast<uint16_t>(std::min(place, 65535.0))
                      : uint16_t{0};
  };
  std::vector<Place> places;
  places.reserve(output.leaves.size());
  for (uint32_t at = 0; at != output.leaves.size(); ++at) {
    const auto& leaf = output.leaves[at];
    places.push_back(
      {.code = irs::geo::HilbertCode(cell(leaf, 0), cell(leaf, 1)),
       .leaf = at});
  }
  absl::c_stable_sort(places, [](const Place& left, const Place& right) {
    return left.code < right.code;
  });
  return places;
}

void Write(const FlatGeobufData& data, const Features& features,
           std::string& out) {
  const auto append = [&](std::string_view bytes) { out.append(bytes); };
  const std::string_view bytes{
    reinterpret_cast<const char*>(features.bytes.data()),
    features.bytes.size()};
  if (!data.with_index) {
    WriteStart(data.header, features.output, /*with_index=*/false, append);
    append(bytes);
    return;
  }
  const auto& unsorted = features.output.leaves;
  const auto places = AlongTheCurve(features.output);
  auto sorted = features.output;
  uint64_t offset = 0;
  const auto size_of = [&](uint32_t leaf) {
    const auto end = leaf + 1 == unsorted.size() ? features.output.size
                                                 : unsorted[leaf + 1].offset;
    return end - unsorted[leaf].offset;
  };
  for (size_t at = 0; at != places.size(); ++at) {
    auto& leaf = sorted.leaves[at];
    leaf = unsorted[places[at].leaf];
    leaf.offset = offset;
    offset += size_of(places[at].leaf);
  }
  WriteStart(data.header, sorted, /*with_index=*/true, append);
  for (const auto& place : places) {
    append(bytes.substr(unsorted[place.leaf].offset, size_of(place.leaf)));
  }
}

void FinishStates(Vector& states_vector, AggregateFinalizeInputData& input,
                  Vector& result, idx_t count, idx_t offset) {
  const auto& data = downCast<FlatGeobufData>(*input.bind_data);
  const auto states = states_vector.Values<State*>();
  auto* out = FlatVector::GetDataMutable<string_t>(result);
  std::string bytes;
  for (idx_t at = 0; at != count; ++at) {
    const auto* features = states[at].GetValue()->features;
    if (!features) {
      FlatVector::SetNull(result, offset + at, true);
      continue;
    }
    bytes.clear();
    Write(data, *features, bytes);
    out[offset + at] =
      StringVector::AddStringOrBlob(result, bytes.data(), bytes.size());
  }
}

}  // namespace

AggregateFunctionSet StAsflatgeobufFun::GetFunctions() {
  AggregateFunction function{{},           LogicalType::BLOB, StateSize,
                             StartStates,  AddFeatures,       CombineStates,
                             FinishStates, nullptr,           BindFlatGeobuf};
  function.SetStateDestructorCallback(DestroyStates);
  function.SetFallible();
  function.GetSignature().AddParameter("row", LogicalType::ANY);
  AggregateFunctionSet set;
  set.AddFunction(function);
  function.GetSignature().AddParameter("index", LogicalType::BOOLEAN);
  set.AddFunction(function);
  function.GetSignature().AddParameter("geom_name", LogicalType::VARCHAR);
  set.AddFunction(function);
  return set;
}

}  // namespace duckdb
