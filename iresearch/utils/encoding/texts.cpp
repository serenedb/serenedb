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

#include "iresearch/utils/encoding/texts.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstring>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

void Texts::OpenSizes(PartCursor& in, size_t texts) {
  _size = texts;
  _form = static_cast<TextForm>(*in.at++);
  in.at = _bytes.Open(in.at, Pages() + 1);
  _sizes.emplace(OpenNumbers<uint32_t>(in, texts));
}

void Texts::OpenTexts(PartCursor& in, const PoolView& pool) {
  if (_form == TextForm::Raw) {
    _data = in.at;
    in.at += Bytes();
    return;
  }
  const size_t visible = vread<uint64_t>(in.at);
  _pool = &pool;
  _kinds = OpenNumbers<uint8_t>(in, visible);
  in.at = _codes.Open(in.at);
  in.at = _starts.Open(in.at, Pages() + 1);
  _data = in.at;
  in.at += _starts[Pages()];
}

const PieceTable& Texts::Table() {
  if (_kinds) {
    const size_t visible = _kinds->Size();
    ScratchVector<uint8_t> classes(BlocksOf(visible) * kBlockRows);
    for (size_t block = 0; block != BlocksOf(visible); ++block) {
      _kinds->Read(block, classes.data() + block * kBlockRows);
    }
    _table.Build(*_pool, {classes.data(), visible}, _codes);
    _kinds.reset();
  }
  return _table;
}

void Texts::Read(size_t page, char* out, uint32_t* ends) {
  const std::span sizes{Sizes(page), TextsIn(page)};
  if (_form == TextForm::Pieces) {
    _pages.Read(_data + _starts[page], sizes, Table(), out, ends);
    return;
  }
  std::memcpy(out, _data + _bytes[page], BytesIn(page));
  uint32_t end = 0;
  ends[0] = 0;
  for (size_t i = 0; i != sizes.size(); ++i) {
    end += sizes[i];
    ends[i + 1] = end;
  }
}

std::string_view Texts::ReadOne(size_t text) {
  const size_t page = text / kPageTexts;
  const size_t at = text % kPageTexts;
  const std::span sizes{Sizes(page), TextsIn(page)};
  if (_form == TextForm::Pieces) {
    return _pages.ReadOne(_data + _starts[page], sizes, at, Table());
  }
  size_t start = _bytes[page];
  for (size_t i = 0; i != at; ++i) {
    start += sizes[i];
  }
  return {reinterpret_cast<const char*>(_data) + start, sizes[at]};
}

void Texts::Describe(std::string& out) {
  if (_form == TextForm::Raw) {
    out += "raw(";
    (*_sizes)->Describe(out);
    out += ")";
    return;
  }
  absl::StrAppend(&out, "pieces", Table().Size());
  if (_codes.Binned()) {
    absl::StrAppend(&out, "coded", _codes.Bins());
  }
}

}  // namespace irs::encoding
