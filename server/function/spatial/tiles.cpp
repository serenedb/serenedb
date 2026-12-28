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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/tile.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/formats/protobuf.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/types/geometric.hpp"
#include "server/planner/expression/cast.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::PartOrder;
using irs::geo::PlaneResult;
using irs::geo::ShapeWriter;
using irs::geo::Tile;
using irs::geo::TileCommands;
using irs::geo::TileShaper;

constexpr int32_t kExtent = 4096;

int32_t RequireExtent(int32_t extent) {
  if (extent <= 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("the extent of a vector tile must be positive"));
  }
  return extent;
}

void ShapeForTile(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  TileShaper shaper;
  PlaneResult shaped;
  Evaluate<string_t, GeometryRow, irs::geo::Box2d, int32_t, int32_t, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const irs::geo::Box2d& bounds, int32_t extent,
        int32_t buffer, bool clips) -> std::optional<string_t> {
      const auto& [low, high] = bounds;
      const Tile tile{.bounds = {{low[0], low[1]}, {high[0], high[1]}},
                      .extent = RequireExtent(extent),
                      .buffer = buffer,
                      .clips = clips};
      if (!(high[0] > low[0] && high[1] > low[1])) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("the bounds of a vector tile have no area"));
      }
      shaper.Compute(row, tile, shaped);
      if (shaped.IsEmpty()) {
        return std::nullopt;
      }
      shaped.Write(writer, PartOrder::AreasLinesPoints);
      return writer.Finish();
    });
}

enum class TileField : uint32_t {
  Layers = 3,
};

enum class LayerField : uint32_t {
  Name = 1,
  Features = 2,
  Keys = 3,
  Values = 4,
  Extent = 5,
  Version = 15,
};

enum class FeatureField : uint32_t {
  Id = 1,
  Tags = 2,
  Type = 3,
  Geometry = 4,
};

enum class ValueField : uint32_t {
  String = 1,
  Float = 2,
  Double = 3,
  Unsigned = 5,
  Signed = 6,
  Boolean = 7,
};

using Bytes = std::string;
using Message = ProtobufWriter<Bytes>;

class Dictionary {
 public:
  uint32_t Add(std::string_view text) {
    const auto [at, is_new] =
      _places.try_emplace(text, static_cast<uint32_t>(_places.size()));
    if (is_new) {
      _ends.push_back(_ends.empty() ? text.size() : _ends.back() + text.size());
      _bytes.append(text);
    }
    return at->second;
  }

  uint32_t size() const noexcept { return static_cast<uint32_t>(_ends.size()); }

  std::string_view operator[](uint32_t at) const noexcept {
    const auto first = at == 0 ? 0 : _ends[at - 1];
    return std::string_view{_bytes}.substr(first, _ends[at] - first);
  }

 private:
  irs::containers::FlatHashMap<std::string, uint32_t> _places;
  std::string _bytes;
  std::vector<size_t> _ends;
};

struct Tag {
  uint32_t key;
  uint32_t value;
};

struct Feature {
  std::optional<uint64_t> id;
  uint32_t tags;
  uint32_t commands;
  TileCommands::Type type;
};

struct TileLayer {
  void Append(const TileLayer& other) {
    std::vector<uint32_t> values(other.values.size());
    for (uint32_t at = 0; at != values.size(); ++at) {
      values[at] = this->values.Add(other.values[at]);
    }
    std::vector<uint32_t> names(other.more_keys.size());
    for (uint32_t at = 0; at != names.size(); ++at) {
      names[at] = more_keys.Add(other.more_keys[at]);
    }
    features.insert(features.end(), other.features.begin(),
                    other.features.end());
    commands.insert(commands.end(), other.commands.begin(),
                    other.commands.end());
    tags.reserve(tags.size() + other.tags.size());
    for (const auto& [key, value] : other.tags) {
      tags.push_back(
        {key < kMoreKeys ? key : kMoreKeys + names[key - kMoreKeys],
         values[value]});
    }
  }

  static constexpr uint32_t kMoreKeys = 1U << 31;

  std::vector<Feature> features;
  std::vector<Tag> tags;
  std::vector<uint32_t> commands;
  Dictionary values;
  Dictionary more_keys;
};

enum class PropertyKind : uint8_t {
  Geometry,
  Id,
  Boolean,
  Int8,
  Int16,
  Int32,
  Int64,
  Float,
  Double,
  Text,
  Json,
};

struct TileData final : FunctionData {
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<TileData>(*this);
  }

  bool Equals(const FunctionData& other_data) const final {
    const auto& other = downCast<TileData>(other_data);
    return name == other.name && extent == other.extent &&
           kinds == other.kinds && keys == other.keys;
  }

  std::string name = "default";
  int32_t extent = kExtent;
  std::vector<PropertyKind> kinds;
  std::vector<std::string> keys;
};

std::optional<PropertyKind> KindOf(const LogicalType& type) {
  if (type.IsJSONType()) {
    return PropertyKind::Json;
  }
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return PropertyKind::Boolean;
    case LogicalTypeId::TINYINT:
      return PropertyKind::Int8;
    case LogicalTypeId::SMALLINT:
      return PropertyKind::Int16;
    case LogicalTypeId::INTEGER:
      return PropertyKind::Int32;
    case LogicalTypeId::BIGINT:
      return PropertyKind::Int64;
    case LogicalTypeId::FLOAT:
      return PropertyKind::Float;
    case LogicalTypeId::DOUBLE:
      return PropertyKind::Double;
    case LogicalTypeId::VARCHAR:
      return PropertyKind::Text;
    default:
      return std::nullopt;
  }
}

bool IsInteger(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
      return true;
    default:
      return false;
  }
}

idx_t FindGeometry(const child_list_t<LogicalType>& fields,
                   const LogicalType& row, const Value& name) {
  if (name.IsNull()) {
    for (idx_t at = 0; at != fields.size(); ++at) {
      if (fields[at].second.id() == LogicalTypeId::GEOMETRY) {
        return at;
      }
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("the rows of ST_AsMVT have no geometry column"));
  }
  const auto& written = StringValue::Get(name);
  const auto match = FindField(row, written);
  if (!match || fields[match.position].second.id() != LogicalTypeId::GEOMETRY) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("the rows of ST_AsMVT have no geometry column \"",
                            written, "\""));
  }
  return match.position;
}

std::optional<idx_t> FindId(const child_list_t<LogicalType>& fields,
                            const LogicalType& row, const Value& name) {
  if (name.IsNull()) {
    return std::nullopt;
  }
  const auto& written = StringValue::Get(name);
  const auto match = FindField(row, written);
  if (!match || !IsInteger(fields[match.position].second)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("the rows of ST_AsMVT have no integer column \"", written, "\""));
  }
  return match.position;
}

std::unique_ptr<FunctionData> BindTile(BindAggregateFunctionInput& input) {
  auto& arguments = input.GetArguments();
  const auto row = arguments[0]->GetReturnType();
  if (row.id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("ST_AsMVT takes whole rows, not ", row.ToString()),
                    ERR_HINT("Write ST_AsMVT(q) FROM (SELECT ...) AS q."));
  }
  auto data = std::make_unique<TileData>();
  const auto constant = [&](idx_t at) {
    return at < arguments.size() ? input.GetConstant(at) : Value{};
  };
  if (const auto name = constant(1); !name.IsNull()) {
    data->name = StringValue::Get(name);
  }
  if (const auto extent = constant(2); !extent.IsNull()) {
    data->extent = RequireExtent(IntegerValue::Get(extent));
  }
  auto fields = StructType::GetChildTypes(row);
  const auto geometry = FindGeometry(fields, row, constant(3));
  const auto id = FindId(fields, row, constant(4));
  bool casts = false;
  for (idx_t at = 0; at != fields.size(); ++at) {
    auto& [name, type] = fields[at];
    if (at == geometry) {
      data->kinds.push_back(PropertyKind::Geometry);
      continue;
    }
    auto kind = KindOf(type);
    if (!kind) {
      casts = true;
      type = LogicalType::VARCHAR;
      kind = PropertyKind::Text;
    }
    if (at == id) {
      data->kinds.push_back(PropertyKind::Id);
      type = LogicalType::BIGINT;
      casts = true;
      continue;
    }
    data->kinds.push_back(*kind);
    if (kind != PropertyKind::Json) {
      data->keys.push_back(name.GetIdentifierName());
    }
  }
  if (casts) {
    const auto type = LogicalType::STRUCT(std::move(fields));
    arguments[0] = BoundCastExpression::AddCastToType(
      input.GetClientContext(), std::move(arguments[0]), type);
    input.GetBoundFunction().GetArguments()[0] = type;
  }
  return data;
}

struct TileState {
  TileLayer* layer;
};

idx_t TileStateSize(AggregateStateInput&) { return sizeof(TileState); }

void StartTiles(AggregateStateInput&, data_ptr_t* states, idx_t count) {
  for (idx_t at = 0; at != count; ++at) {
    new (states[at]) TileState{.layer = nullptr};
  }
}

void DestroyTiles(Vector& states_vector, AggregateInputData&, idx_t count) {
  const auto states = states_vector.Values<TileState*>();
  for (idx_t at = 0; at != count; ++at) {
    delete std::exchange(states[at].GetValue()->layer, nullptr);
  }
}

class PropertyWriter {
 public:
  uint32_t Add(TileLayer& layer, std::string_view text) {
    return Add(layer, [&](Message& value) {
      value.AddString(std::to_underlying(ValueField::String), text);
    });
  }

  uint32_t Add(TileLayer& layer, bool boolean) {
    return Add(layer, [&](Message& value) {
      value.AddBool(std::to_underlying(ValueField::Boolean), boolean);
    });
  }

  uint32_t Add(TileLayer& layer, float number) {
    return Add(layer, [&](Message& value) {
      value.AddFloat(std::to_underlying(ValueField::Float), number);
    });
  }

  uint32_t Add(TileLayer& layer, double number) {
    return Add(layer, [&](Message& value) {
      value.AddDouble(std::to_underlying(ValueField::Double), number);
    });
  }

  uint32_t Add(TileLayer& layer, uint64_t number) {
    return Add(layer, [&](Message& value) {
      value.AddUint64(std::to_underlying(ValueField::Unsigned), number);
    });
  }

  uint32_t Add(TileLayer& layer, int64_t number) {
    if (number >= 0) {
      return Add(layer, static_cast<uint64_t>(number));
    }
    return Add(layer, [&](Message& value) {
      value.AddSint64(std::to_underlying(ValueField::Signed), number);
    });
  }

  void AddObject(TileLayer& layer, std::string_view text) {
    JSONParseError error;
    const auto* root = _parser.Parse(text.data(), text.size(), error);
    if (error.HasError() || !root || root->type != JSONValueType::OBJECT) {
      return;
    }
    for (const auto& key : root->Keys()) {
      if (const auto added = AddScalar(layer, *key.Next())) {
        layer.tags.push_back(
          {TileLayer::kMoreKeys + layer.more_keys.Add(key.GetString()),
           *added});
      }
    }
  }

 private:
  template<typename Write>
  uint32_t Add(TileLayer& layer, Write&& write) {
    _bytes.clear();
    Message value{_bytes};
    write(value);
    return layer.values.Add(_bytes);
  }

  std::optional<uint32_t> AddScalar(TileLayer& layer, const JSONNode& value) {
    switch (value.type) {
      case JSONValueType::BOOLEAN:
        return Add(layer, value.boolean);
      case JSONValueType::UNSIGNED_INTEGER:
        return Add(layer, value.unsigned_integer);
      case JSONValueType::SIGNED_INTEGER:
        return Add(layer, value.signed_integer);
      case JSONValueType::DOUBLE:
      case JSONValueType::RAW:
        return Add(layer, value.GetNumber());
      case JSONValueType::STRING:
        return Add(layer, value.GetString());
      default:
        return std::nullopt;
    }
  }

  Bytes _bytes;
  JSONTreeParser _parser{JSON_TYPE_READ_FLAGS};
};

struct PropertyColumn {
  PropertyColumn(const Vector& vector, PropertyKind kind, uint32_t key)
    : kind{kind}, key{key} {
    vector.ToUnifiedFormat(format);
  }

  template<typename T>
  const T& Get(idx_t at) const {
    return UnifiedVectorFormat::GetData<T>(format)[at];
  }

  uint32_t Add(PropertyWriter& writer, TileLayer& layer, idx_t at) const {
    switch (kind) {
      case PropertyKind::Boolean:
        return writer.Add(layer, Get<bool>(at));
      case PropertyKind::Int8:
        return writer.Add(layer, int64_t{Get<int8_t>(at)});
      case PropertyKind::Int16:
        return writer.Add(layer, int64_t{Get<int16_t>(at)});
      case PropertyKind::Int32:
        return writer.Add(layer, int64_t{Get<int32_t>(at)});
      case PropertyKind::Int64:
        return writer.Add(layer, Get<int64_t>(at));
      case PropertyKind::Float:
        return writer.Add(layer, Get<float>(at));
      case PropertyKind::Double:
        return writer.Add(layer, Get<double>(at));
      default:
        return writer.Add(layer, Get<string_t>(at).AsView());
    }
  }

  UnifiedVectorFormat format;
  PropertyKind kind;
  uint32_t key;
};

void AddFeatures(Vector inputs[], AggregateInputData& input, idx_t,
                 Vector& states_vector, idx_t count) {
  const auto& data = downCast<TileData>(*input.bind_data);
  UnifiedVectorFormat rows;
  inputs[0].ToUnifiedFormat(rows);
  const auto& fields = StructVector::GetEntries(inputs[0]);
  std::optional<GeometryRows> geometries;
  std::optional<PropertyColumn> ids;
  std::vector<PropertyColumn> properties;
  properties.reserve(fields.size());
  uint32_t key = 0;
  for (idx_t at = 0; at != fields.size(); ++at) {
    const auto kind = data.kinds[at];
    if (kind == PropertyKind::Geometry) {
      geometries.emplace(fields[at]);
    } else if (kind == PropertyKind::Id) {
      ids.emplace(fields[at], PropertyKind::Int64, 0);
    } else {
      properties.emplace_back(fields[at], kind, key);
      key += kind != PropertyKind::Json;
    }
  }
  const auto states = states_vector.Values<TileState*>();
  PropertyWriter writer;
  TileCommands shape;
  for (idx_t row = 0; row != count; ++row) {
    const auto at = rows.sel->get_index(row);
    if (!rows.validity.RowIsValid(at) || !geometries->IsValid(at)) {
      continue;
    }
    shape.Clear();
    GeometryRow{*geometries, at}.Read(shape);
    if (shape.commands.empty()) {
      continue;
    }
    auto& state = *states[row].GetValue();
    if (!state.layer) {
      state.layer = new TileLayer;
    }
    auto& layer = *state.layer;
    const auto first_tag = layer.tags.size();
    for (const auto& property : properties) {
      const auto place = property.format.sel->get_index(at);
      if (!property.format.validity.RowIsValid(place)) {
        continue;
      }
      if (property.kind == PropertyKind::Json) {
        writer.AddObject(layer, property.Get<string_t>(place).AsView());
        continue;
      }
      layer.tags.push_back({property.key, property.Add(writer, layer, place)});
    }
    std::optional<uint64_t> id;
    if (ids) {
      const auto place = ids->format.sel->get_index(at);
      if (ids->format.validity.RowIsValid(place)) {
        if (const auto value = ids->Get<int64_t>(place); value >= 0) {
          id = static_cast<uint64_t>(value);
        }
      }
    }
    layer.commands.insert(layer.commands.end(), shape.commands.begin(),
                          shape.commands.end());
    layer.features.push_back(
      {.id = id,
       .tags = static_cast<uint32_t>(layer.tags.size() - first_tag),
       .commands = static_cast<uint32_t>(shape.commands.size()),
       .type = shape.type});
  }
}

void CombineTiles(Vector& from_vector, Vector& to_vector,
                  AggregateInputData& input, idx_t count) {
  const auto from = from_vector.Values<TileState*>();
  const auto to = to_vector.Values<TileState*>();
  const bool may_take =
    input.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE;
  for (idx_t at = 0; at != count; ++at) {
    auto& source = *from[at].GetValue();
    auto& target = *to[at].GetValue();
    if (!source.layer) {
      continue;
    }
    if (!target.layer && may_take) {
      target.layer = std::exchange(source.layer, nullptr);
      continue;
    }
    if (!target.layer) {
      target.layer = new TileLayer;
    }
    target.layer->Append(*source.layer);
  }
}

void WriteLayer(const TileLayer& layer, const TileData& data, Bytes& bytes) {
  Message tile{bytes};
  Message out{tile, std::to_underlying(TileField::Layers)};
  out.AddString(std::to_underlying(LayerField::Name), data.name);
  const auto keys = static_cast<uint32_t>(data.keys.size());
  auto tag = layer.tags.begin();
  auto command = layer.commands.begin();
  for (const auto& each : layer.features) {
    Message feature{out, std::to_underlying(LayerField::Features)};
    if (each.id) {
      feature.AddUint64(std::to_underlying(FeatureField::Id), *each.id);
    }
    {
      Message tags{feature, std::to_underlying(FeatureField::Tags)};
      for (const auto end = tag + each.tags; tag != end; ++tag) {
        tags.AddElement(tag->key < TileLayer::kMoreKeys
                          ? tag->key
                          : keys + (tag->key - TileLayer::kMoreKeys));
        tags.AddElement(tag->value);
      }
    }
    feature.AddUint32(std::to_underlying(FeatureField::Type),
                      std::to_underlying(each.type));
    const auto end = command + each.commands;
    feature.AddPackedUint32(std::to_underlying(FeatureField::Geometry), command,
                            end);
    command = end;
  }
  for (const auto& key : data.keys) {
    out.AddString(std::to_underlying(LayerField::Keys), key);
  }
  for (uint32_t at = 0; at != layer.more_keys.size(); ++at) {
    out.AddString(std::to_underlying(LayerField::Keys), layer.more_keys[at]);
  }
  for (uint32_t at = 0; at != layer.values.size(); ++at) {
    out.AddString(std::to_underlying(LayerField::Values), layer.values[at]);
  }
  out.AddUint32(std::to_underlying(LayerField::Extent),
                static_cast<uint32_t>(data.extent));
  out.AddUint32(std::to_underlying(LayerField::Version), 2);
}

void FinishTiles(Vector& states_vector, AggregateFinalizeInputData& input,
                 Vector& result, idx_t count, idx_t offset) {
  const auto& data = downCast<TileData>(*input.bind_data);
  const auto states = states_vector.Values<TileState*>();
  auto* out = FlatVector::GetDataMutable<string_t>(result);
  Bytes bytes;
  for (idx_t at = 0; at != count; ++at) {
    bytes.clear();
    if (const auto* layer = states[at].GetValue()->layer) {
      WriteLayer(*layer, data, bytes);
    }
    out[offset + at] =
      StringVector::AddStringOrBlob(result, bytes.data(), bytes.size());
  }
}

}  // namespace

ScalarFunction StAsmvtgeomFun::GetFunction() {
  return MakeGeoFunction(
    std::array{
      GeoParameter{"geom", LogicalType::GEOMETRY()},
      GeoParameter{"bounds", irs::pg::BOX2D()},
      GeoParameter{"extent", LogicalType::INTEGER, Value::INTEGER(kExtent)},
      GeoParameter{"buffer", LogicalType::INTEGER, Value::INTEGER(256)},
      GeoParameter{"clip_geom", LogicalType::BOOLEAN, Value::BOOLEAN(true)}},
    LogicalType::GEOMETRY(), ShapeForTile, GeoTypes::PropagateCRS);
}

AggregateFunctionSet StAsmvtFun::GetFunctions() {
  AggregateFunction function{{},          LogicalType::BLOB, TileStateSize,
                             StartTiles,  AddFeatures,       CombineTiles,
                             FinishTiles, nullptr,           BindTile};
  function.SetStateDestructorCallback(DestroyTiles);
  function.SetFallible();
  function.GetSignature().AddParameter("row", LogicalType::ANY);
  AggregateFunctionSet set;
  set.AddFunction(function);
  for (const auto& [name, type] :
       {std::pair{"name", LogicalType::VARCHAR},
        std::pair{"extent", LogicalType::INTEGER},
        std::pair{"geom_name", LogicalType::VARCHAR},
        std::pair{"feature_id_name", LogicalType::VARCHAR}}) {
    function.GetSignature().AddParameter(name, type);
    set.AddFunction(function);
  }
  return set;
}

}  // namespace duckdb
