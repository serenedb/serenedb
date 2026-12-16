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

#include "iresearch/pdf/podofo_stamp.hpp"

#include <podofo/podofo.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <memory>
#include <numbers>
#include <string>
#include <vector>

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/pdf/podofo_document.hpp"
#include "iresearch/pdf/podofo_write.hpp"

namespace duckdb::pdf {
namespace {

void Stamp(DataChunk& args, ExpressionState& state, Vector& output,
           bool watermark) {
  auto& context = state.GetContext();
  std::vector<UnifiedVectorFormat> inputs(args.ColumnCount());
  for (idx_t i = 0; i < args.ColumnCount(); ++i) {
    args.data[i].ToUnifiedFormat(inputs[i]);
  }
  output.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(output, args.size());
  for (idx_t row = 0; row < args.size(); ++row) {
    context.InterruptCheck();
    bool valid = true;
    for (const auto& input : inputs) {
      valid &= input.validity.RowIsValid(input.sel->get_index(row));
    }
    if (!valid) {
      FlatVector::SetNull(output, row, true);
      continue;
    }
    const auto text = [&](idx_t column) {
      const auto& value =
        inputs[column].GetData<string_t>()[inputs[column].sel->get_index(row)];
      return std::string_view(value.GetData(), value.GetSize());
    };
    const auto source = std::string(text(0));
    const auto path = std::string(text(1));
    const auto mark = text(2);
    CheckOutputPath(context, path, {source});
    double opacity = 0.30;
    int64_t start = 0;
    if (watermark && inputs.size() == 4) {
      opacity = inputs[3].GetData<double>()[inputs[3].sel->get_index(row)];
      if (!std::isfinite(opacity) || opacity <= 0 || opacity > 1) {
        throw InvalidInputException("pdf_watermark: opacity must be in (0, 1]");
      }
    } else if (!watermark) {
      start = inputs[3].GetData<int64_t>()[inputs[3].sel->get_index(row)];
      if (start < 0) {
        throw InvalidInputException("pdf_bates: start must not be negative");
      }
    }
    try {
      std::string bytes;
      auto document = OpenDocument(context, OpenFileInfo(source), {}, bytes,
                                   watermark ? "pdf_watermark" : "pdf_bates");
      auto& pages = document->GetPages();
      if (!watermark && pages.GetCount() &&
          start > std::numeric_limits<int64_t>::max() -
                    (static_cast<int64_t>(pages.GetCount()) - 1)) {
        throw InvalidInputException(
          "pdf_bates: page numbering overflows BIGINT");
      }
      auto& font = document->GetFonts().GetStandard14Font(
        PoDoFo::PdfStandard14FontType::Helvetica);
      auto alpha = std::make_shared<PoDoFo::PdfExtGStateDefinition>();
      alpha->NonStrokingAlpha = watermark ? opacity : 1.0;
      auto graphics = document->CreateExtGState(alpha);
      for (uint32_t index = 0; index < pages.GetCount(); ++index) {
        context.InterruptCheck();
        auto& page = pages.GetPageAt(index);
        const auto box = page.GetMediaBox();
        PoDoFo::PdfPainter painter;
        painter.SetCanvas(page);
        painter.GraphicsState.SetExtGState(*graphics);
        if (watermark) {
          painter.GraphicsState.SetNonStrokingColor(PoDoFo::PdfColor(0.5));
          auto size = std::min(72.0, std::min(box.Width, box.Height) / 5);
          painter.TextState.SetFont(font, size);
          auto width = font.GetStringLength(mark, painter.TextState);
          const auto diagonal =
            0.7 * std::min(box.Width, box.Height) * std::numbers::sqrt2;
          if (width > diagonal && width > 0) {
            size *= diagonal / width;
            painter.TextState.SetFont(font, size);
            width = diagonal;
          }
          const auto c = std::numbers::sqrt2 / 2;
          painter.GraphicsState.ConcatenateTransformationMatrix(PoDoFo::Matrix(
            c, c, -c, c, box.X + box.Width / 2, box.Y + box.Height / 2));
          painter.DrawText(mark, -width / 2, 0);
        } else {
          std::string label(mark);
          const auto number = std::to_string(start + index);
          if (number.size() < 6) {
            label.append(6 - number.size(), '0');
          }
          label += number;
          painter.TextState.SetFont(font, 10);
          painter.GraphicsState.SetNonStrokingColor(PoDoFo::PdfColor(0.0));
          painter.DrawTextAligned(label, box.X + 24, box.Y + 24,
                                  std::max(0.0, box.Width - 48),
                                  PoDoFo::PdfHorizontalAlignment::Right);
        }
        painter.FinishDrawing();
      }
      SaveDocument(context, *document, path);
    } catch (const PoDoFo::PdfError& error) {
      throw InvalidInputException("PDF: could not stamp document: %s",
                                  error.GetName());
    }
    FlatVector::GetDataMutable<string_t>(output)[row] =
      StringVector::AddString(output, path);
  }
}

}  // namespace

void LoadStampFunctions(ExtensionLoader& loader) {
  auto add = [&](const char* name, std::vector<LogicalType> types,
                 bool watermark) {
    ScalarFunction function(
      name, std::move(types), LogicalType::VARCHAR,
      [watermark](DataChunk& args, ExpressionState& state, Vector& output) {
        Stamp(args, state, output, watermark);
      });
    function.SetStability(FunctionStability::VOLATILE);
    function.SetFallible();
    loader.RegisterFunction(function);
  };
  const auto& text = LogicalType::VARCHAR;
  add("pdf_watermark", {text, text, text}, true);
  add("pdf_watermark", {text, text, text, LogicalType::DOUBLE}, true);
  add("pdf_bates", {text, text, text, LogicalType::BIGINT}, false);
}

}  // namespace duckdb::pdf
