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

#include <cstddef>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/geo/hilbert_order.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/formats/flatgeobuf/feature.hpp"
#include "server/formats/flatgeobuf/output.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/spatial/features.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/owned_state.hpp"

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
  const auto& fields =
    StructType::GetChildTypes(input.GetArguments()[0]->GetReturnType());
  const auto count = fgb::CountColumns(fields.size());
  for (uint16_t at = 0; at != count; ++at) {
    const auto& type = fields[at].second;
    if (columns.kinds[at] == PropertyKind::Geometry) {
      data->geometry = at;
      fgb::SetSystem(input.GetClientContext(), type, data->header);
      continue;
    }
    data->fields.push_back(at);
    data->header.columns.push_back(
      {.name = columns.names[at], .type = *fgb::ColumnTypeOf(type)});
  }
  data->names = std::move(columns.names);
  return data;
}

struct Features {
  void Append(const Features& other) {
    output.Add(other.output);
    bytes.append_range(other.bytes);
  }

  fgb::Output output;
  irs::ScratchVector<std::byte> bytes;
};

using State = OwnedState<Features>;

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
    auto& features = states[row].GetValue()->Get();
    const irs::geo::GeometryRow shape{shapes, at};
    features.output.AddRow(encoder, shapes.IsValid(at) ? &shape : nullptr, at,
                           features.bytes);
  }
}

std::vector<uint32_t> AlongTheCurve(const fgb::Output& output) {
  const auto& [offset, low, high] = output.summary.box;
  std::vector<uint32_t> order;
  irs::geo::OrderAlongHilbertCurve(
    static_cast<uint32_t>(output.leaves.size()),
    {{low[0], low[1]}, {high[0], high[1]}},
    [&](uint32_t at) {
      const auto& leaf = output.leaves[at];
      return irs::geo::Point{(leaf.low[0] + leaf.high[0]) / 2,
                             (leaf.low[1] + leaf.high[1]) / 2};
    },
    order);
  return order;
}

string_t Write(const FlatGeobufData& data, const Features& features,
               StringHeap& heap) {
  const auto& unsorted = features.output.leaves;
  const auto size_of = [&](uint32_t leaf) {
    const auto end = leaf + 1 == unsorted.size() ? features.output.size
                                                 : unsorted[leaf + 1].offset;
    return end - unsorted[leaf].offset;
  };
  std::vector<uint32_t> places;
  auto sorted = features.output;
  if (data.with_index) {
    places = AlongTheCurve(features.output);
    uint64_t offset = 0;
    for (size_t at = 0; at != places.size(); ++at) {
      auto& leaf = sorted.leaves[at];
      leaf = unsorted[places[at]];
      leaf.offset = offset;
      offset += size_of(places[at]);
    }
  }
  std::string start;
  WriteStart(data.header, sorted, data.with_index,
             [&](std::string_view bytes) { start.append(bytes); });
  auto file = heap.EmptyString(start.size() + features.bytes.size());
  auto* out = file.GetDataWriteable();
  const auto append = [&](const void* from, size_t size) {
    std::memcpy(out, from, size);
    out += size;
  };
  append(start.data(), start.size());
  if (data.with_index) {
    for (const auto leaf : places) {
      append(features.bytes.data() + unsorted[leaf].offset, size_of(leaf));
    }
  } else {
    append(features.bytes.data(), features.bytes.size());
  }
  file.Finalize();
  return file;
}

void FinishStates(Vector& states, AggregateFinalizeInputData& input,
                  Vector& result, idx_t count, idx_t offset) {
  const auto& data = downCast<FlatGeobufData>(*input.bind_data);
  State::Finish(
    states, result, count, offset,
    [&](const Features* features, StringHeap& heap) -> std::optional<string_t> {
      return features ? std::optional{Write(data, *features, heap)}
                      : std::nullopt;
    });
}

}  // namespace

AggregateFunctionSet StAsflatgeobufFun::GetFunctions() {
  return State::OfRows(AddFeatures, FinishStates, BindFlatGeobuf,
                       {Flag("index"), Text("geom_name")});
}

}  // namespace duckdb
