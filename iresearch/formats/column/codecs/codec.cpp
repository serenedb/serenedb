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

#include "iresearch/formats/column/codecs/codec.hpp"

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs::codecs {

duckdb::BufferHandle ColumnSegment::Pin() const {
  auto handle = block;
  return Runtime::Get().Buffers().Pin(handle);
}

PinnedPart ColumnSegment::PinPart() const {
  PinnedPart part{
    .own = Pin(),
    .own_size = size,
    .source_size = source_size,
  };
  if (auto handle = source) {
    part.source = Runtime::Get().Buffers().Pin(handle);
  }
  return part;
}

void PinnedPart::CheckEnd(const encoding::PartCursor& in) const {
  if (in.at != End(in)) [[unlikely]] {
    ThrowCorrupted("column", "its layout doesn't end where its bytes do");
  }
}

void PinnedPart::CheckInside(const encoding::PartCursor& in) const {
  if (in.at > End(in)) [[unlikely]] {
    ThrowCorrupted("column", "its layout doesn't end where its bytes do");
  }
}

const Codec* GetCodec(Kind kind, duckdb::PhysicalType physical) noexcept {
  switch (kind) {
    case Kind::Constant:
      return ConstantCodec(physical);
    case Kind::Plain:
      return PlainCodec(physical);
    case Kind::Numbers:
      return NumbersCodec(physical);
    case Kind::Texts:
      return TextsCodec(physical);
    case Kind::Nulls:
      return NullsCodec(physical);
  }
  return nullptr;
}

void ThrowCorrupted(std::string_view part, std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG("Corrupted ", part, " segment: ", what));
}

duckdb::idx_t FilterRows(duckdb::SelectionVector& sel, duckdb::Vector& values,
                         duckdb::TableFilterState& filter_state,
                         duckdb::idx_t count, duckdb::idx_t& sel_count) {
  if (values.GetVectorType() == duckdb::VectorType::FLAT_VECTOR) {
    duckdb::FlatVector::SetSize(values, count);
  }
  if (sel_count != count) {
    return filter_state.executor->FilterSelection(sel, values, count,
                                                  sel_count);
  }
  duckdb::SelectionVector every_row;
  filter_state.executor->FilterSelection(every_row, values, count, sel_count);
  if (sel_count != count) {
    sel.Initialize(every_row);
  }
  return sel_count;
}

}  // namespace irs::codecs
