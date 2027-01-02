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

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"

namespace irs::encoding {

enum class FieldKind : uint8_t {
  Decimal,
  LowerHex,
  UpperHex,
  Base32,
};

struct TextField {
  bool operator==(const TextField&) const = default;

  bool Narrow() const noexcept;

  uint8_t begin = 0;
  uint8_t width = 0;
  FieldKind kind = FieldKind::Decimal;
};

struct TextShape {
  std::string frame;
  std::vector<TextField> fields;
};

std::optional<TextShape> ShapeOf(std::span<const std::string_view> texts);

struct FieldValues {
  std::vector<std::vector<uint64_t>> fields;
  std::vector<uint32_t> others;
};

bool ReadFields(const TextShape& shape, std::span<const std::string_view> texts,
                size_t most_others, FieldValues& values);

void WriteShape(const TextShape& shape, Buffer& out);

class FieldTexts {
 public:
  void Open(PartCursor& in, size_t texts);

  size_t TextSize() const noexcept { return _frame.size(); }

  size_t BeginningFor(size_t bytes) noexcept;

  void Read(size_t first, size_t count, size_t beginning, char* out);

  void ReadOne(size_t text, char* out);

  void Describe(std::string& out);

 private:
  template<typename U>
  struct Column {
    TextField field;
    NumberCursor<U> values;
  };

  template<typename F>
  void ForEachColumn(F&& f) {
    for (auto& column : _narrow) {
      f(column);
    }
    for (auto& column : _wide) {
      f(column);
    }
  }

  std::string_view _frame;
  std::vector<Column<uint32_t>> _narrow;
  std::vector<Column<uint64_t>> _wide;
  bool _framed = false;
};

}  // namespace irs::encoding
