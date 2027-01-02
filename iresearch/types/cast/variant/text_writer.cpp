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
#include "iresearch/vector/string.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kTrueText = "true";
constexpr std::string_view kFalseText = "false";
constexpr std::string_view kSeparator = ", ";

char* WriteRaw(char* out, std::string_view text) {
  memcpy(out, text.data(), text.size());
  return out + text.size();
}

}  // namespace

const string_t& VariantTextWriter::TextOf(Piece piece) const {
  return piece.kind == kText
           ? _strings[piece.index]
           : _leaf_texts[piece.kind - kFirstLeaves][piece.index];
}

idx_t VariantTextWriter::MaxLength(std::span<const Piece> row) const {
  idx_t length = 0;
  for (const auto piece : row) {
    switch (piece.kind) {
      case kNull:
      case kTrue:
      case kFalse:
        length += kSeparator.size() + kFalseText.size();
        break;
      case kObject:
      case kArray:
        length += kSeparator.size() + 2;
        break;
      case kKey:
        length += kSeparator.size() + 2 * _strings[piece.index].GetSize() + 4;
        break;
      default:
        length += kSeparator.size() + 2 * TextOf(piece).GetSize() + 2;
        break;
    }
  }
  return length;
}

char* VariantTextWriter::WriteNested(std::span<const Piece> row, char* out) {
  _containers.clear();
  bool is_first = true;
  for (const auto piece : row) {
    const bool is_key = piece.kind == kKey;
    if (!is_first && (is_key || !_containers.back().is_object)) {
      out = WriteRaw(out, kSeparator);
    }
    switch (piece.kind) {
      case kKey: {
        const auto key = _strings[piece.index].AsView();
        out = WriteQuotedText(out, key);
        if (key.empty() && _containers.back().size == 1) {
          *out++ = '=';
        } else {
          *out++ = ':';
          *out++ = ' ';
        }
        continue;
      }
      case kObject:
      case kArray: {
        const bool is_object = piece.kind == kObject;
        *out++ = is_object ? '{' : '[';
        if (piece.index != 0) {
          _containers.push_back({piece.index, piece.index, is_object});
          is_first = true;
          continue;
        }
        *out++ = is_object ? '}' : ']';
        break;
      }
      case kNull:
        out = WriteNullText(out);
        break;
      case kTrue:
        out = WriteRaw(out, kTrueText);
        break;
      case kFalse:
        out = WriteRaw(out, kFalseText);
        break;
      default: {
        const auto text = TextOf(piece).AsView();
        const bool is_number =
          piece.kind != kText &&
          _leaves.TypeOf(piece.kind - kFirstLeaves).IsNumeric();
        out =
          WriteString(out, text, !is_number && NeedsQuotes(text, QUOTE_BYTES));
        break;
      }
    }
    is_first = false;
    while (!_containers.empty()) {
      auto& container = _containers.back();
      if (--container.left != 0) {
        break;
      }
      *out++ = container.is_object ? '}' : ']';
      _containers.pop_back();
    }
  }
  return out;
}

void VariantTextWriter::Write(std::span<const string_t* const> texts_of_leaves,
                              Vector& result) {
  _leaf_texts = texts_of_leaves;
  auto& arena = StringVector::GetStringAllocator(result);
  auto* const texts = FlatVector::GetDataMutable<string_t>(result);
  _rows.push_back({0, _pieces.size()});
  for (size_t i = 0; i + 1 < _rows.size(); i++) {
    const auto first = _rows[i].first_piece;
    const std::span row{_pieces.data() + first,
                        _rows[i + 1].first_piece - first};
    texts[_rows[i].position] =
      WriteTextUpTo(arena, _long_text, MaxLength(row),
                    [&](char* out) { return WriteNested(row, out); });
  }
}

}  // namespace duckdb
