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

#include "iresearch/types/cast/variant/text_writer.hpp"

#include <span>

#include "iresearch/types/cast/nested_text.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {
namespace {

constexpr std::string_view TRUE_TEXT = "true";
constexpr std::string_view FALSE_TEXT = "false";
constexpr std::string_view SEPARATOR = ", ";

char* WriteRaw(char* out, std::string_view text) {
  memcpy(out, text.data(), text.size());
  return out + text.size();
}

}  // namespace

uint32_t VariantTextWriter::LeavesOf(const VariantDecimalData& decimal) {
  const auto width = static_cast<uint8_t>(decimal.width);
  const auto scale = static_cast<uint8_t>(decimal.scale);
  for (uint32_t index = 0; index < leaves.size(); index++) {
    const auto& type = leaves[index].type;
    if (type.id() == LogicalTypeId::DECIMAL &&
        DecimalType::GetWidth(type) == width &&
        DecimalType::GetScale(type) == scale) {
      return index;
    }
  }
  return AddLeaves(LogicalType::DECIMAL(width, scale));
}

uint32_t VariantTextWriter::AddLeaves(LogicalType type) {
  leaves.push_back({.type = std::move(type)});
  return static_cast<uint32_t>(leaves.size() - 1);
}

void VariantTextWriter::CastLeaves() {
  for (auto& group : leaves) {
    Vector values(group.type, group.values.data(), group.count);
    auto& texts = group.cast.emplace(LogicalType::VARCHAR, group.count);
    if (client) {
      VectorOperations::Cast(*client, values, texts, group.count);
    } else {
      VectorOperations::DefaultCast(values, texts, group.count);
    }
    texts.Flatten();
    group.texts = FlatVector::GetData<string_t>(texts);
  }
}

const string_t& VariantTextWriter::TextOf(Piece piece) const {
  return piece.kind == TEXT
           ? strings[piece.index]
           : leaves[piece.kind - FIRST_LEAVES].texts[piece.index];
}

idx_t VariantTextWriter::MaxLength(std::span<const Piece> row) const {
  idx_t length = 0;
  for (const auto piece : row) {
    switch (piece.kind) {
      case NULL_VALUE:
      case TRUE_VALUE:
      case FALSE_VALUE:
        length += SEPARATOR.size() + FALSE_TEXT.size();
        break;
      case OBJECT:
      case ARRAY:
        length += SEPARATOR.size() + 2;
        break;
      case KEY:
        length += SEPARATOR.size() + 2 * strings[piece.index].GetSize() + 4;
        break;
      default:
        length += SEPARATOR.size() + 2 * TextOf(piece).GetSize() + 2;
        break;
    }
  }
  return length;
}

char* VariantTextWriter::WriteNested(std::span<const Piece> row, char* out) {
  containers.clear();
  bool is_first = true;
  for (const auto piece : row) {
    const bool is_key = piece.kind == KEY;
    if (!is_first && (is_key || !containers.back().is_object)) {
      out = WriteRaw(out, SEPARATOR);
    }
    switch (piece.kind) {
      case KEY: {
        const auto key = strings[piece.index].AsView();
        out = WriteQuotedText(out, key);
        if (key.empty() && containers.back().size == 1) {
          *out++ = '=';
        } else {
          *out++ = ':';
          *out++ = ' ';
        }
        continue;
      }
      case OBJECT:
      case ARRAY: {
        const bool is_object = piece.kind == OBJECT;
        *out++ = is_object ? '{' : '[';
        if (piece.index != 0) {
          containers.push_back({piece.index, piece.index, is_object});
          is_first = true;
          continue;
        }
        *out++ = is_object ? '}' : ']';
        break;
      }
      case NULL_VALUE:
        out = WriteNullText(out);
        break;
      case TRUE_VALUE:
        out = WriteRaw(out, TRUE_TEXT);
        break;
      case FALSE_VALUE:
        out = WriteRaw(out, FALSE_TEXT);
        break;
      default: {
        const auto text = TextOf(piece).AsView();
        const bool is_number =
          piece.kind != TEXT && leaves[piece.kind - FIRST_LEAVES].is_number;
        out =
          WriteString(out, text, !is_number && NeedsQuotes(text, QUOTE_BYTES));
        break;
      }
    }
    is_first = false;
    while (!containers.empty()) {
      auto& container = containers.back();
      if (--container.left != 0) {
        break;
      }
      *out++ = container.is_object ? '}' : ']';
      containers.pop_back();
    }
  }
  return out;
}

void VariantTextWriter::Write(Vector& result) {
  CastLeaves();
  auto& arena = StringVector::GetStringAllocator(result);
  auto* const texts = FlatVector::GetDataMutable<string_t>(result);
  rows.push_back({0, pieces.size()});
  for (size_t i = 0; i + 1 < rows.size(); i++) {
    const auto first = rows[i].first_piece;
    const std::span row{pieces.data() + first, rows[i + 1].first_piece - first};
    auto& text = texts[rows[i].row];
    switch (row.front().kind) {
      case NULL_VALUE:
        FlatVector::SetNull(result, rows[i].row, true);
        break;
      case TRUE_VALUE:
        text = string_t(TRUE_TEXT);
        break;
      case FALSE_VALUE:
        text = string_t(FALSE_TEXT);
        break;
      case OBJECT:
      case ARRAY:
        text = WriteTextUpTo(arena, long_text, MaxLength(row),
                             [&](char* out) { return WriteNested(row, out); });
        break;
      default:
        text = arena.CopyString(TextOf(row.front()));
        break;
    }
  }
}

}  // namespace duckdb
