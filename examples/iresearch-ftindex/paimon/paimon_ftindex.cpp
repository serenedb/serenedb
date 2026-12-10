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

#include <simdjson.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <duckdb/common/file_system.hpp>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/index_writer.hpp>
#include <iresearch/index/inverter/fields_inverter.hpp>
#include <iresearch/index/segment_list.hpp>
#include <iresearch/search/detail/doc_collector.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/cpu_features.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <memory>
#include <mutex>
#include <roaring/roaring64map.hh>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#pragma GCC visibility push(default)
#include "paimon_ftindex.h"
#pragma GCC visibility pop

namespace {

constexpr irs::field_id kTextField = 1;
constexpr irs::field_id kNormColumn = 2;
constexpr irs::field_id kNoField = 3;
constexpr std::string_view kMagic = "IRSFT001";
constexpr std::string_view kSegmentList = "segments";
constexpr std::string_view kRowIds = "row_ids";
constexpr size_t kChunk = 1 << 20;

thread_local std::string gLastError;

void Expect(bool ok, std::string_view what) {
  if (!ok) {
    throw std::runtime_error{std::string{what}};
  }
}

duckdb::DatabaseInstance& Database() {
  static std::once_flag once;
  std::call_once(once, [] {
    irs::CheckCpuFeatures("paimon_ftindex");
    irs::DuckDBEngine::Instance().Initialize();
    irs::InitOptimizeRules();
  });
  return irs::DuckDBEngine::Instance().instance();
}

class TempDir {
 public:
  TempDir() {
    _path =
      (std::filesystem::temp_directory_path() / "iresearch-XXXXXX").string();
    Expect(!!mkdtemp(_path.data()), "could not create a temporary directory");
  }
  TempDir(const TempDir&) = delete;
  ~TempDir() {
    std::error_code ignored;
    std::filesystem::remove_all(_path, ignored);
  }

  const std::string& path() const noexcept { return _path; }

 private:
  std::string _path;
};

auto MakeTokenizer() {
  return irs::analysis::TextTokenizer::Make(
    irs::analysis::TextTokenizer::Options{});
}

void CheckOptions(const char** keys, const char** values, size_t len) {
  for (size_t i = 0; i < len; ++i) {
    const std::string_view key = keys[i];
    const std::string_view value = values[i];
    const bool supported =
      (key == "tokenizer" && value == "default") ||
      (key == "lower-case" && value == "true") ||
      (key == "with-position" && (value == "true" || value == "false"));
    Expect(supported,
           "unsupported option " + std::string{key} + "=" + std::string{value});
  }
}

void Write(const PaimonFtindexOutputFile& out, const void* data, size_t size) {
  Expect(out.write_fn(out.ctx, static_cast<const uint8_t*>(data), size) == 0,
         "could not write the index file");
}

void WriteNumber(const PaimonFtindexOutputFile& out, uint64_t value) {
  Write(out, &value, sizeof(value));
}

void Read(const PaimonFtindexInputFile& in, uint64_t& pos, void* data,
          size_t size) {
  Expect(in.pread_fn(in.ctx, pos, static_cast<uint8_t*>(data), size) == 0,
         "could not read the index file");
  pos += size;
}

uint64_t ReadNumber(const PaimonFtindexInputFile& in, uint64_t& pos) {
  uint64_t value = 0;
  Read(in, pos, &value, sizeof(value));
  return value;
}

void Pack(const std::string& root, const PaimonFtindexOutputFile& out) {
  std::vector<std::filesystem::path> files;
  for (const auto& entry : std::filesystem::directory_iterator{root}) {
    if (entry.is_regular_file()) {
      files.push_back(entry.path());
    }
  }
  std::sort(files.begin(), files.end());

  Write(out, kMagic.data(), kMagic.size());
  WriteNumber(out, files.size());
  std::vector<char> buffer(kChunk);
  for (const auto& file : files) {
    const auto name = file.filename().string();
    auto left = static_cast<uint64_t>(std::filesystem::file_size(file));
    WriteNumber(out, name.size());
    Write(out, name.data(), name.size());
    WriteNumber(out, left);
    std::ifstream stream{file, std::ios::binary};
    while (left != 0) {
      const auto size = std::min<uint64_t>(left, buffer.size());
      Expect(!!stream.read(buffer.data(), size),
             "could not read a segment file");
      Write(out, buffer.data(), size);
      left -= size;
    }
  }
  Expect(out.flush_fn(out.ctx) == 0, "could not flush the index file");
}

void Unpack(const PaimonFtindexInputFile& in, const std::string& root) {
  uint64_t pos = 0;
  std::string magic(kMagic.size(), '\0');
  Read(in, pos, magic.data(), magic.size());
  Expect(magic == kMagic, "bad magic: not an IResearch index file");

  std::vector<char> buffer(kChunk);
  for (auto count = ReadNumber(in, pos); count != 0; --count) {
    const auto name_size = ReadNumber(in, pos);
    Expect(name_size != 0 && name_size <= 255, "corrupted index file");
    std::string name(name_size, '\0');
    Read(in, pos, name.data(), name.size());
    Expect(name.find('/') == std::string::npos && name != "." && name != "..",
           "corrupted index file");
    std::ofstream stream{std::filesystem::path{root} / name, std::ios::binary};
    for (auto left = ReadNumber(in, pos); left != 0;) {
      const auto size = std::min<uint64_t>(left, buffer.size());
      Read(in, pos, buffer.data(), size);
      Expect(!!stream.write(buffer.data(), size),
             "could not write a segment file");
      left -= size;
    }
  }
}

irs::Filter::ptr BuildQuery(simdjson::dom::element query);

irs::Filter::ptr BuildMatch(std::string_view text, std::string_view op,
                            double boost) {
  Expect(op == "Or" || op == "And", "the operator must be Or or And");
  const auto occur = op == "And" ? irs::Occur::Must : irs::Occur::Should;
  auto tokenizer = MakeTokenizer();
  irs::ValueAnalyzer analyzer;
  irs::ValueTokens tokens;
  Expect(analyzer.Analyze(
           *tokenizer,
           duckdb::string_t{text.data(), static_cast<uint32_t>(text.size())},
           tokens),
         "the tokenizer rejected the query");

  auto boolean = std::make_unique<irs::BooleanFilter>();
  for (const auto& term : tokens.terms()) {
    irs::TermClause clause;
    clause.field = kTextField;
    clause.term.assign(reinterpret_cast<const irs::byte_type*>(term.GetData()),
                       term.GetSize());
    clause.boost = static_cast<irs::score_t>(boost);
    boolean->Add(std::move(clause), occur);
  }
  if (tokens.terms().empty()) {
    irs::TermClause nothing;
    nothing.field = kNoField;
    boolean->Add(std::move(nothing), irs::Occur::Must);
  } else if (occur == irs::Occur::Should) {
    boolean->SetMinShouldMatch(1);
  }
  return boolean;
}

irs::Occur ParseOccur(std::string_view name) {
  if (name == "must") {
    return irs::Occur::Must;
  }
  if (name == "should") {
    return irs::Occur::Should;
  }
  Expect(name == "must_not", "unknown boolean clause");
  return irs::Occur::MustNot;
}

irs::Filter::ptr BuildBoolean(simdjson::dom::object body) {
  auto boolean = std::make_unique<irs::BooleanFilter>();
  size_t must = 0;
  size_t should = 0;
  const auto add = [&](irs::Occur occur, simdjson::dom::element child) {
    must += occur == irs::Occur::Must;
    should += occur == irs::Occur::Should;
    boolean->Add(BuildQuery(child), occur);
  };
  for (const auto [key, value] : body) {
    simdjson::dom::array list;
    Expect(value.get(list) == simdjson::SUCCESS,
           "boolean clauses must be arrays");
    for (const auto item : list) {
      if (key != "queries") {
        add(ParseOccur(key), item);
        continue;
      }
      std::string_view occur;
      simdjson::dom::element child;
      Expect(item.at(0).get(occur) == simdjson::SUCCESS &&
               item.at(1).get(child) == simdjson::SUCCESS,
             "queries must hold [occur, query] pairs");
      add(ParseOccur(occur), child);
    }
  }
  if (must == 0 && should != 0) {
    boolean->SetMinShouldMatch(1);
  }
  return boolean;
}

irs::Filter::ptr BuildQuery(simdjson::dom::element query) {
  simdjson::dom::object root;
  Expect(query.get(root) == simdjson::SUCCESS && root.size() == 1,
         "a query must be an object with exactly one key");
  const auto [kind, value] = *root.begin();
  simdjson::dom::object body;
  Expect(value.get(body) == simdjson::SUCCESS,
         "a query body must be an object");
  if (kind == "boolean") {
    return BuildBoolean(body);
  }
  Expect(kind == "match" || kind == "multi_match",
         "unsupported query type " + std::string{kind});

  std::string_view text;
  Expect(body["query"].get(text) == simdjson::SUCCESS ||
           body["terms"].get(text) == simdjson::SUCCESS,
         "the query text is missing");
  std::string_view op = "Or";
  if (body["operator"].get(op) != simdjson::SUCCESS) {
    op = "Or";
  }
  double boost = 1;
  if (body["boost"].get(boost) != simdjson::SUCCESS) {
    boost = 1;
  }
  int64_t fuzziness = 0;
  if (body["fuzziness"].error() == simdjson::SUCCESS) {
    Expect(
      body["fuzziness"].get(fuzziness) == simdjson::SUCCESS && fuzziness == 0,
      "fuzziness is not supported");
  }
  if (kind == "multi_match") {
    simdjson::dom::array columns;
    std::string_view column;
    Expect(body["columns"].get(columns) == simdjson::SUCCESS &&
             columns.size() == 1 &&
             columns.at(0).get(column) == simdjson::SUCCESS && column == "text",
           "multi_match supports only the text column");
  }
  return BuildMatch(text, op, boost);
}

template<typename F>
int Guard(F&& body) noexcept {
  try {
    body();
    return 0;
  } catch (const std::exception& e) {
    gLastError = e.what();
  } catch (...) {
    gLastError = "unknown error";
  }
  return -1;
}

}  // namespace

struct PaimonFtindexWriterHandle {
  PaimonFtindexWriterHandle() {
    irs::IndexWriterOptions options;
    options.norm_column_id = [](irs::field_id) { return kNormColumn; };
    auto& db = Database();
    writer = irs::IndexWriter::Make(db, duckdb::FileSystem::GetFileSystem(db),
                                    dir.path(), std::move(options));
    batch.emplace_back(writer->GetBatch());
  }

  TempDir dir;
  decltype(MakeTokenizer()) tokenizer = MakeTokenizer();
  decltype(irs::IndexWriter::Make(std::declval<duckdb::DatabaseInstance&>(),
                                  std::declval<duckdb::FileSystem&>(),
                                  std::string{},
                                  irs::IndexWriterOptions{})) writer;
  std::vector<irs::IndexWriter::Transaction> batch;
  std::vector<int64_t> row_ids;
};

struct PaimonFtindexReaderHandle {
  TempDir dir;
  irs::CompositeReader index;
  std::vector<int64_t> row_ids;
};

namespace {

void Search(const PaimonFtindexReaderHandle& reader, const char* query,
            size_t limit, const roaring::Roaring64Map* include,
            int64_t* row_ids, float* scores, size_t capacity,
            size_t* result_len) {
  *result_len = 0;
  Expect(limit != 0, "the limit must be positive");

  simdjson::dom::parser parser;
  const simdjson::padded_string json{std::string_view{query}};
  simdjson::dom::element root;
  Expect(parser.parse(json).get(root) == simdjson::SUCCESS,
         "the query is not valid JSON");
  auto filter = BuildQuery(root);
  const auto docs = reader.row_ids.size();
  if (docs == 0) {
    return;
  }
  irs::Optimize(filter, {.scored = true});

  auto scorer = irs::BM25::Make(irs::BM25::Options{});
  const auto wanted = std::min(limit, capacity);
  const auto k = include ? docs : std::min(wanted, docs);
  std::vector<irs::ScoreDoc> hits(k);
  const auto total =
    irs::ExecuteTopK(reader.index, *filter, *scorer, k, false, std::span{hits});
  const auto found = std::min<uint64_t>(total, k);
  size_t count = 0;
  for (size_t i = 0; i < found && count < wanted; ++i) {
    const auto row_id = reader.row_ids.at(hits[i].doc - irs::doc_limits::min());
    if (include && !include->contains(static_cast<uint64_t>(row_id))) {
      continue;
    }
    row_ids[count] = row_id;
    scores[count] = hits[i].score;
    ++count;
  }
  *result_len = count;
}

}  // namespace

extern "C" {

const char* paimon_ftindex_last_error(void) { return gLastError.c_str(); }

PaimonFtindexWriterHandle* paimon_ftindex_writer_open(const char** keys,
                                                      const char** values,
                                                      size_t len) {
  PaimonFtindexWriterHandle* result = nullptr;
  Guard([&] {
    CheckOptions(keys, values, len);
    result = new PaimonFtindexWriterHandle;
  });
  return result;
}

PaimonFtindexWriterHandle* paimon_ftindex_writer_open_in_memory(
  const char** keys, const char** values, size_t len) {
  return paimon_ftindex_writer_open(keys, values, len);
}

int paimon_ftindex_writer_add_document(PaimonFtindexWriterHandle* writer,
                                       int64_t row_id, const char* text) {
  return Guard([&] {
    Expect(!writer->batch.empty(), "the index is already written");
    const auto len = std::strlen(text);
    Expect(len <= UINT32_MAX, "the document is too long");
    const duckdb::string_t value{text, static_cast<uint32_t>(len)};
    auto& tokenizer = *writer->tokenizer;
    auto doc = writer->batch.front().Insert();
    Expect(
      doc.WithTokens(kTextField, irs::StringLayout::kStrings,
                     irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                       irs::IndexFeatures::Norm,
                     nullptr,
                     [&](irs::FieldInverter& inverter, irs::TokenSink& sink) {
                       inverter.Configure(tokenizer.Traits());
                       Expect(tokenizer.Fill(value, doc.DocId(), sink,
                                             {inverter.Layout()}),
                              "the tokenizer rejected a document");
                     }),
      "could not index a document");
    writer->row_ids.push_back(row_id);
  });
}

int paimon_ftindex_writer_write_index(PaimonFtindexWriterHandle* writer,
                                      PaimonFtindexOutputFile output) {
  return Guard([&] {
    Expect(!writer->batch.empty(), "the index is already written");
    std::string segments;
    size_t count = 0;
    for (const auto& segment : writer->batch.front().FlushAndFsync()) {
      uint64_t id = 0;
      Expect(irs::ParseSegmentId(segment.meta.name, id),
             "unexpected segment name");
      irs::AppendSegmentList(segments, id, segment.meta.kinds,
                             segment.meta.docs_count);
      ++count;
    }
    Expect(count <= 1, "the prototype supports only one segment");

    auto& fs = duckdb::FileSystem::GetFileSystem(Database());
    const auto& root = writer->dir.path();
    irs::WriteWhole(fs, fs.JoinPath(root, std::string{kSegmentList}), segments,
                    true);
    irs::WriteWhole(fs, fs.JoinPath(root, std::string{kRowIds}),
                    {reinterpret_cast<const char*>(writer->row_ids.data()),
                     writer->row_ids.size() * sizeof(int64_t)},
                    true);
    writer->batch.clear();
    writer->writer = {};
    Pack(root, output);
  });
}

void paimon_ftindex_writer_free(PaimonFtindexWriterHandle* writer) {
  delete writer;
}

PaimonFtindexReaderHandle* paimon_ftindex_reader_open(
  PaimonFtindexInputFile input) {
  PaimonFtindexReaderHandle* result = nullptr;
  Guard([&] {
    auto& db = Database();
    auto& fs = duckdb::FileSystem::GetFileSystem(db);
    auto reader = std::make_unique<PaimonFtindexReaderHandle>();
    const auto& root = reader->dir.path();
    Unpack(input, root);
    const auto row_ids = irs::ReadWhole<std::string>(
      {}, fs, fs.JoinPath(root, std::string{kRowIds}));
    reader->row_ids.resize(row_ids.size() / sizeof(int64_t));
    std::memcpy(reader->row_ids.data(), row_ids.data(),
                reader->row_ids.size() * sizeof(int64_t));
    if (!reader->row_ids.empty()) {
      reader->index = irs::OpenSegmentList(
        db, fs, root,
        irs::ReadWhole<std::string>(
          {}, fs, fs.JoinPath(root, std::string{kSegmentList})),
        irs::IndexWriterOptions{}.reader_options);
    }
    result = reader.release();
  });
  return result;
}

int paimon_ftindex_reader_search(PaimonFtindexReaderHandle* reader,
                                 const char* query, size_t limit,
                                 int64_t* row_ids, float* scores,
                                 size_t capacity, size_t* result_len) {
  return Guard([&] {
    Search(*reader, query, limit, nullptr, row_ids, scores, capacity,
           result_len);
  });
}

int paimon_ftindex_reader_search_with_roaring_filter(
  PaimonFtindexReaderHandle* reader, const char* query, size_t limit,
  const uint8_t* roaring_filter, size_t roaring_filter_len, int64_t* row_ids,
  float* scores, size_t capacity, size_t* result_len) {
  return Guard([&] {
    const auto include = roaring::Roaring64Map::readSafe(
      reinterpret_cast<const char*>(roaring_filter), roaring_filter_len);
    Search(*reader, query, limit, &include, row_ids, scores, capacity,
           result_len);
  });
}

void paimon_ftindex_reader_free(PaimonFtindexReaderHandle* reader) {
  delete reader;
}

}  // extern "C"
