////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/message_buffer.hpp"
#include "iresearch/common/serializer/write_stream.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_reader_options.hpp"
#include "iresearch/formats/csv_encoder.hpp"

namespace duckdb {

enum class CSVNewLineMode {
  //! Newlines are written before writing out a new csv line. Ensures we don't
  //! write an empty line at the end of
  //! a csv file. Uses CSVWriterState::written_anything to keep track of when to
  //! insert newlines
  WRITE_BEFORE = 0,
  //! Newlines are written after every line. This is cleanest in stdout, where
  //! lines are expected to end with a
  //! newline
  WRITE_AFTER = 1,
};

struct CSVWriterOptions {
  CSVWriterOptions(const std::string& delim, const char& quote,
                   const std::string& write_newline, char comment_char = '#');
  explicit CSVWriterOptions(CSVReaderOptions& options);

  //! The newline string to write
  std::string newline = "\n";
  ByteSet specials;
  //! How to write newlines
  CSVNewLineMode newline_writing_mode = CSVNewLineMode::WRITE_BEFORE;

  CsvEncoding Encoding(const CSVReaderOptions& options) const;
};

class CSVWriter {
 public:
  CSVWriter(WriteStream& stream, std::vector<Identifier> name_list);
  ~CSVWriter();

  //! Writes the prefix and the header unless HEADER false
  void Initialize();
  //! Writes a chunk of VARCHAR vectors (any casts are the responsibility of the
  //! caller)
  void WriteChunk(DataChunk& input);
  void Flush();

  void Reset() {
    buffer.Clear();
    written_anything = false;
  }
  void SetWrittenAnything(bool val) { written_anything = val; }

  CSVReaderOptions options;
  CSVWriterOptions writer_options;

 private:
  WriteStream& write_stream;
  bool written_anything = false;
  message::Buffer buffer;
  CsvEncodeScratch scratch;
};

}  // namespace duckdb
