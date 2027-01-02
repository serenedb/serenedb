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

#include "server/formats/osm/block.hpp"

#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/formats/osm/file.hpp"

namespace irs::osm {
namespace {

using duckdb::ProtobufReader;

Info ParseInfo(std::string_view message) {
  Info info;
  ProtobufReader reader{message};
  while (reader.Next()) {
    const auto field = reader.Tag() - 1;
    if (field < kInfoFields) {
      info[field] = reader.ReadInt64();
    } else {
      reader.Skip();
    }
  }
  return info;
}

}  // namespace

DenseNodes::DenseNodes(std::string_view message, std::string_view path)
  : _path{path} {
  ProtobufReader reader{message};
  while (reader.Next()) {
    switch (reader.Tag()) {
      case 1:
        _packed_ids = reader.ReadPackedSint64();
        break;
      case 5:
        _info = reader.ReadView();
        break;
      case 8:
        _packed_latitudes = reader.ReadPackedSint64();
        break;
      case 9:
        _packed_longitudes = reader.ReadPackedSint64();
        break;
      case 10:
        _packed_tags = reader.ReadPackedUint32();
        break;
      default:
        reader.Skip();
    }
  }
  _count = static_cast<uint32_t>(_packed_ids.size());
}

std::span<const int64_t> DenseNodes::Deltas(
  std::vector<int64_t>& values, const ProtobufReader::PackedSint64& packed,
  const char* what) {
  if (!values.empty() || _count == 0) {
    return values;
  }
  values.reserve(_count);
  uint64_t value = 0;
  for (const auto delta : packed) {
    value += static_cast<uint64_t>(delta);
    values.push_back(static_cast<int64_t>(value));
  }
  if (values.size() != _count) {
    const auto size = values.size();
    values.clear();
    ThrowCorrupt(_path, "a block has ", _count, " dense nodes and ", size, " ",
                 what);
  }
  return values;
}

std::span<const TagRange> DenseNodes::TagRanges() {
  if (!_ranges.empty() || _packed_tags.empty()) {
    return _ranges;
  }
  _ranges.reserve(_count);
  uint32_t first = 0;
  for (const auto text : _packed_tags) {
    if (text != 0) {
      _tags.push_back(text);
      continue;
    }
    const auto end = static_cast<uint32_t>(_tags.size());
    if ((end - first) % 2 != 0) {
      ThrowCorrupt(_path, "a node has a tag without a value");
    }
    _ranges.push_back({.first = first, .count = (end - first) / 2});
    first = end;
  }
  if (_ranges.size() != _count) {
    const auto size = _ranges.size();
    _ranges.clear();
    ThrowCorrupt(_path, "a block has ", _count, " dense nodes and the tags of ",
                 size);
  }
  return _ranges;
}

std::span<const int64_t> DenseNodes::Infos(InfoField field) {
  if (!_info.empty()) {
    ProtobufReader reader{std::exchange(_info, {})};
    while (reader.Next()) {
      const auto at = reader.Tag() - 1;
      if (at < kInfoFields) {
        _infos[at].packed = reader.ReadView();
      } else {
        reader.Skip();
      }
    }
  }
  auto& [packed, values] = _infos[std::to_underlying(field)];
  if (packed.empty()) {
    return values;
  }
  values.reserve(_count);
  const auto* const end = packed.data() + packed.size();
  const auto fill = [&](const auto& numbers, bool are_deltas) {
    uint64_t value = 0;
    for (const auto number : numbers) {
      if (values.size() == _count) {
        break;
      }
      value = (are_deltas ? value : 0) + static_cast<uint64_t>(number);
      values.push_back(static_cast<int64_t>(value));
    }
  };
  if (field == InfoField::Version) {
    fill(ProtobufReader::PackedInt32{packed.data(), end}, false);
  } else {
    fill(ProtobufReader::PackedSint64{packed.data(), end}, true);
  }
  packed = {};
  return values;
}

Block::Block(std::shared_ptr<duckdb::AllocatedData> bytes,
             std::string_view path)
  : _bytes{std::move(bytes)}, _path{path} {
  const auto add = [&](Kind kind, bool is_dense, std::string_view element) {
    const bool goes_on = !_groups.empty() && !is_dense &&
                         !_groups.back().is_dense &&
                         _groups.back().kind == kind;
    if (!goes_on) {
      _groups.push_back({.kind = kind,
                         .is_dense = is_dense,
                         .first = static_cast<uint32_t>(_elements.size()),
                         .count = 0});
    }
    _elements.push_back(element);
    ++_groups.back().count;
  };
  ProtobufReader reader{duckdb::const_char_ptr_cast(_bytes->get()),
                        _bytes->GetSize()};
  while (reader.Next()) {
    switch (reader.Tag()) {
      case 1:
        _string_table = reader.ReadView();
        break;
      case 2: {
        auto group = reader.ReadMessage();
        while (group.Next()) {
          switch (group.Tag()) {
            case 1:
              add(Kind::Node, false, group.ReadView());
              break;
            case 2:
              add(Kind::Node, true, group.ReadView());
              break;
            case 3:
              add(Kind::Way, false, group.ReadView());
              break;
            case 4:
              add(Kind::Relation, false, group.ReadView());
              break;
            default:
              group.Skip();
          }
        }
        break;
      }
      case 17:
        _granularity = reader.ReadInt32();
        break;
      case 18:
        _date_granularity = reader.ReadInt32();
        break;
      case 19:
        _latitude_offset = reader.ReadInt64();
        break;
      case 20:
        _longitude_offset = reader.ReadInt64();
        break;
      default:
        reader.Skip();
    }
  }
}

Element Block::Parse(Kind kind, std::string_view message) const {
  Element element;
  bool has_id = false;
  ProtobufReader reader{message};
  while (reader.Next()) {
    switch (reader.Tag()) {
      case 1:
        element.id =
          kind == Kind::Node ? reader.ReadSint64() : reader.ReadInt64();
        has_id = true;
        break;
      case 2:
        element.keys = reader.ReadPackedUint32();
        break;
      case 3:
        element.values = reader.ReadPackedUint32();
        break;
      case 4:
        element.info = ParseInfo(reader.ReadView());
        break;
      case 8:
        if (kind == Kind::Node) {
          element.latitude = reader.ReadSint64();
        } else if (kind == Kind::Way) {
          element.refs = reader.ReadPackedSint64();
        } else {
          element.roles = reader.ReadPackedInt32();
        }
        break;
      case 9:
        if (kind == Kind::Node) {
          element.longitude = reader.ReadSint64();
        } else if (kind == Kind::Relation) {
          element.refs = reader.ReadPackedSint64();
        } else {
          reader.Skip();
        }
        break;
      case 10:
        if (kind == Kind::Relation) {
          element.types = reader.ReadPackedInt32();
        } else {
          reader.Skip();
        }
        break;
      default:
        reader.Skip();
    }
  }
  if (!has_id) {
    ThrowCorrupt(_path, "an element has no id");
  }
  if (kind == Kind::Node && (!element.latitude || !element.longitude)) {
    ThrowCorrupt(_path, "a node has no coordinates");
  }
  if (element.keys.size() != element.values.size()) {
    ThrowCorrupt(_path, "an element has ", element.keys.size(),
                 " tag keys and ", element.values.size(), " tag values");
  }
  return element;
}

void Block::CollectStrings() {
  ProtobufReader strings{std::exchange(_string_table, {})};
  while (strings.Next(1)) {
    const auto text = strings.ReadView();
    if (!utf8_utils::IsValid(text.data(), text.size())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                      ERR_MSG("OSM file \"", _path,
                              "\" has a string that is not valid UTF-8"));
    }
    _strings.push_back(text);
  }
}

std::string_view Block::Text(uint32_t index) {
  if (!_string_table.empty()) {
    CollectStrings();
  }
  if (index >= _strings.size()) {
    ThrowCorrupt(_path, "a block uses string ", index, " of a table of ",
                 _strings.size());
  }
  return _strings[index];
}

double Block::Degrees(int64_t offset, int64_t value) const noexcept {
  return 0.000000001 *
         (static_cast<double>(offset) +
          static_cast<double>(_granularity) * static_cast<double>(value));
}

}  // namespace irs::osm
