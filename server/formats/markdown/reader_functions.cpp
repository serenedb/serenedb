////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2024-2026 Teague Sterling
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb-markdown/LICENSE
///
/// Copyright holder is Teague Sterling
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/synchronization/mutex.h>

#include <optional>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/formats/markdown/reader.hpp"
#include "server/formats/markdown/types.hpp"
#include "server/formats/markdown/vector_writer.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/formats/pushed_filters.hpp"
#include "server/formats/rows/input.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

enum class MarkdownReadKind : uint8_t {
  DOCUMENTS,
  SECTIONS,
  BLOCKS,
};

struct MarkdownFileBindData : public TableFunctionData {
  MarkdownReader::MarkdownReadOptions options;
  std::string file;
  std::vector<std::string> names;
  OpenFileInfo file_info;
  idx_t bytes_per_row = 1;
};

struct MarkdownFileGlobalState : public GlobalTableFunctionState {
  MarkdownReader::MarkdownText content;
  std::vector<markdown_utils::MarkdownSection> sections;
  std::vector<markdown_utils::MarkdownBlock> blocks;
  std::atomic<idx_t> rows{0};
  std::vector<optional_idx> outputs;
  optional_idx file_row_number;
  absl::Mutex load_lock;
  std::atomic<bool> loaded{false};
  bool filters_ready = false;
  bool renders_content = false;
  std::atomic<idx_t> position{0};
  optional_ptr<const TableFilterSet> filter_set;
  PushedFilters filters;
  std::vector<bool> writing;
};

static optional_ptr<Vector> Projected(const MarkdownFileGlobalState& state,
                                      const std::vector<bool>& writing,
                                      DataChunk& output, idx_t column) {
  const auto output_idx = state.outputs[column];
  if (!output_idx.IsValid() || !writing[output_idx.GetIndex()]) {
    return nullptr;
  }
  return &output.data[output_idx.GetIndex()];
}

//===--------------------------------------------------------------------===//
// Optional add-on extractor columns (extract_extensions param)
//===--------------------------------------------------------------------===//
// Shared between binds (which add LIST<STRUCT> columns to the output schema
// when the corresponding option is enabled) and executes (which populate those
// columns from each row's content via the same primitives the scalar
// md_extract_wikilinks / md_extract_tags functions use).

static std::string UnescapeMarkdownInline(std::string_view in) {
  std::string out;
  out.reserve(in.size());
  for (size_t i = 0; i < in.size(); i++) {
    if (in[i] == '\\' && i + 1 < in.size()) {
      char next = in[i + 1];
      if (next == '[' || next == ']' || next == '#' || next == '^' ||
          next == '|' || next == '!' || next == '\\') {
        out.push_back(next);
        i++;
        continue;
      }
    }
    out.push_back(in[i]);
  }
  return out;
}

static void WriteWikilinks(Vector& result, idx_t row,
                           std::string_view content) {
  markdown_writer::WriteStructList(
    result, row,
    markdown_utils::ExtractWikilinks(UnescapeMarkdownInline(content)),
    markdown_writer::WriteWikilink);
}

static void WriteTags(Vector& result, idx_t row, std::string_view content) {
  markdown_writer::WriteStructList(
    result, row, markdown_utils::ExtractTags(UnescapeMarkdownInline(content)),
    markdown_writer::WriteTag);
}

static void HandleUnreadableFile(
  ClientContext& context, const MarkdownReader::MarkdownReadOptions& options,
  const std::string& file_path, const irs::SqlError& e) {
  if (!options.ignore_errors) {
    irs::pg::ThrowWithContext(
      absl::StrCat("Error reading Markdown file ", file_path), e);
  }
  context.WarnUser(absl::StrCat("Skipped ", file_path,
                                ", it could not be read: ", e.Message()));
}

static void ParseMarkdownOptions(const named_argument_map_t& named_parameters,
                                 MarkdownReader::MarkdownReadOptions& options) {
  for (const auto& kv : named_parameters) {
    if (kv.second.IsNull()) {
      continue;
    }
    const auto& key = kv.first.GetIdentifierName();
    if (key == "extract_metadata") {
      options.extract_metadata = BooleanValue::Get(kv.second);
    } else if (key == "include_stats") {
      options.include_stats = BooleanValue::Get(kv.second);
    } else if (key == "normalize_content") {
      options.normalize_content = BooleanValue::Get(kv.second);
    } else if (key == "ignore_errors") {
      options.ignore_errors = BooleanValue::Get(kv.second);
    } else if (key == "include_content") {
      options.include_content = BooleanValue::Get(kv.second);
    } else if (key == "min_level") {
      options.min_level = IntegerValue::Get(kv.second);
    } else if (key == "max_level") {
      options.max_level = IntegerValue::Get(kv.second);
    } else if (key == "include_empty_sections") {
      options.include_empty_sections = BooleanValue::Get(kv.second);
    } else if (key == "include_filepath") {
      options.include_filepath = BooleanValue::Get(kv.second);
    } else if (key == "content_as_varchar") {
      options.content_as_varchar = BooleanValue::Get(kv.second);
    } else if (key == "content_mode") {
      auto mode = StringValue::Get(kv.second);
      markdown_utils::CheckContentMode(mode);
      options.content_mode = std::move(mode);
    } else if (key == "max_depth") {
      options.max_depth = IntegerValue::Get(kv.second);
      if (options.max_depth < 1 || options.max_depth > 6) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("max_depth must be between 1 and 6"));
      }
    } else if (key == "max_content_length") {
      options.max_content_length = UBigIntValue::Get(kv.second);
    } else if (key == "section_filter") {
      options.section_filter = StringValue::Get(kv.second);
    } else if (key == "extract_extensions") {
      const auto& raw = StringValue::Get(kv.second);
      std::vector<std::string_view> tokens =
        absl::StrSplit(raw, ',', absl::SkipEmpty());
      if (tokens.empty()) {
        tokens.emplace_back(raw);
      }
      for (auto tok : tokens) {
        tok = absl::StripAsciiWhitespace(tok);
        if (tok.empty()) {
          continue;
        }
        if (tok == "obsidian") {
          options.extract_wikilinks = true;
          options.extract_tags = true;
        } else if (tok == "wikilinks") {
          options.extract_wikilinks = true;
        } else if (tok == "tags") {
          options.extract_tags = true;
        } else {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("Unknown extract_extensions feature: '", tok,
                                  "'. Known: 'obsidian' (flavor expanding to "
                                  "wikilinks+tags), 'wikilinks', 'tags'."));
        }
      }
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                      ERR_MSG("Unknown parameter for read_markdown: ", key));
    }
  }
}

// Helper to parse section fragment from path (e.g., "doc.md#section-id" ->
// {"doc.md", "section-id"})
static std::pair<std::string, std::string> ParseFragmentFromPath(
  const std::string& path) {
  auto hash_pos = path.find('#');
  if (hash_pos != std::string::npos && hash_pos > 0) {
    return {path.substr(0, hash_pos), path.substr(hash_pos + 1)};
  }
  return {path, ""};
}

// Helper to check if a section matches the filter (exact match or is a child of
// the filter)
static bool SectionMatchesFilter(std::string_view section_id,
                                 std::string_view section_path,
                                 std::string_view filter) {
  if (filter.empty()) {
    return true;
  }
  // Exact match on section_id
  if (section_id == filter) {
    return true;
  }
  // Check if section_path starts with filter (is a child of the filtered
  // section)
  if (absl::StartsWith(section_path, absl::StrCat(filter, "/"))) {
    return true;
  }
  // Check if section_path contains the filter as a component
  if (section_path.find(absl::StrCat("/", filter, "/")) != std::string::npos ||
      absl::EndsWith(section_path, absl::StrCat("/", filter))) {
    return true;
  }
  return false;
}

static void AddTrailingColumns(
  const MarkdownReader::MarkdownReadOptions& options,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  // Provenance, trailing. md_block spec 6.4 puts `filename` after the canonical
  // fields and consumers accept the exact 8-field struct with it LAST, so a
  // leading field would put the path at index 0 where index-based consumers
  // expect `kind`. DuckDB core (read_csv/read_json/read_parquet) also names it
  // `filename` and appends it. Only the boolean form is accepted: a renamed
  // column produces a struct no md_block consumer accepts.
  if (options.include_filepath) {
    names.emplace_back("filename");
    return_types.emplace_back(LogicalType(LogicalTypeId::VARCHAR));
  }
  // Optional add-on extractor columns (extract_extensions param)
  if (options.extract_wikilinks) {
    names.emplace_back("wikilinks");
    return_types.emplace_back(
      LogicalType::LIST(markdown_writer::WikilinkType()));
  }
  if (options.extract_tags) {
    names.emplace_back("tags");
    return_types.emplace_back(LogicalType::LIST(markdown_writer::TagType()));
  }
}

static LogicalType ContentType(
  const MarkdownReader::MarkdownReadOptions& options) {
  return options.content_as_varchar ? LogicalType(LogicalTypeId::VARCHAR)
                                    : MarkdownTypes::MarkdownType();
}

static void MarkdownSchema(MarkdownReadKind kind,
                           const MarkdownReader::MarkdownReadOptions& options,
                           std::vector<LogicalType>& return_types,
                           std::vector<Identifier>& names) {
  switch (kind) {
    case MarkdownReadKind::DOCUMENTS: {
      names.emplace_back("content");
      return_types.emplace_back(ContentType(options));
      if (options.extract_metadata) {
        names.emplace_back("metadata");
        return_types.emplace_back(
          LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
      }
      if (options.include_stats) {
        names.emplace_back("stats");
        return_types.emplace_back(markdown_writer::StatsType());
      }
      break;
    }
    case MarkdownReadKind::SECTIONS:
      names.emplace_back("section_id");
      return_types.emplace_back(LogicalType(LogicalTypeId::VARCHAR));
      names.emplace_back("section_path");
      return_types.emplace_back(LogicalType(LogicalTypeId::VARCHAR));
      names.emplace_back("level");
      return_types.emplace_back(LogicalType(LogicalTypeId::INTEGER));
      names.emplace_back("title");
      return_types.emplace_back(LogicalType(LogicalTypeId::VARCHAR));
      names.emplace_back("content");
      return_types.emplace_back(ContentType(options));
      names.emplace_back("parent_id");
      return_types.emplace_back(LogicalType(LogicalTypeId::VARCHAR));
      names.emplace_back("start_line");
      return_types.emplace_back(LogicalType(LogicalTypeId::BIGINT));
      names.emplace_back("end_line");
      return_types.emplace_back(LogicalType(LogicalTypeId::BIGINT));
      if (options.include_stats) {
        names.emplace_back("stats");
        return_types.emplace_back(markdown_writer::StatsType());
      }
      break;
    case MarkdownReadKind::BLOCKS:
      // Uses md_block shape: kind, element_type, content, level, encoding,
      // attributes, element_order
      names.emplace_back("kind");
      return_types.emplace_back(LogicalType(LogicalTypeId::VARCHAR));
      names.emplace_back("element_type");
      return_types.emplace_back(LogicalType(LogicalTypeId::VARCHAR));
      names.emplace_back("content");
      return_types.emplace_back(LogicalType(LogicalTypeId::VARCHAR));
      names.emplace_back("level");
      return_types.emplace_back(LogicalType(LogicalTypeId::INTEGER));
      names.emplace_back("encoding");
      return_types.emplace_back(LogicalType(LogicalTypeId::VARCHAR));
      names.emplace_back("attributes");
      return_types.emplace_back(
        LogicalType::MAP(LogicalType(LogicalTypeId::VARCHAR),
                         LogicalType(LogicalTypeId::VARCHAR)));
      names.emplace_back("element_order");
      return_types.emplace_back(LogicalType(LogicalTypeId::INTEGER));
      break;
  }
  AddTrailingColumns(options, return_types, names);
}

template<MarkdownReadKind KIND>
static std::unique_ptr<FunctionData> MarkdownFileBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto result = std::make_unique<MarkdownFileBindData>();
  ParseMarkdownOptions(input.named_parameters, result->options);
  result->file_info = TableFunctionFileBindInput::GetFile(context, input);
  result->file = result->file_info.path;
  switch (KIND) {
    case MarkdownReadKind::DOCUMENTS:
      result->bytes_per_row = 0;
      break;
    case MarkdownReadKind::SECTIONS:
      result->bytes_per_row = 400;
      break;
    case MarkdownReadKind::BLOCKS:
      result->bytes_per_row = 60;
      break;
  }
  MarkdownSchema(KIND, result->options, return_types, names);
  irs::containers::ReserveMore(result->names, names.size());
  for (auto& name : names) {
    result->names.push_back(name.GetIdentifierName());
  }
  return std::move(result);
}

static std::unique_ptr<GlobalTableFunctionState> MarkdownFileInitGlobal(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& bind = downCast<MarkdownFileBindData>(*input.bind_data);
  auto& file_input = TableFunctionFileInitInput::Get(input);
  auto result = std::make_unique<MarkdownFileGlobalState>();
  result->outputs.resize(bind.names.size());
  for (idx_t i = 0; i < input.column_ids.size(); i++) {
    const auto column_id = input.column_ids[i];
    const auto virtual_column_id = file_input.VirtualColumn(column_id);
    if (virtual_column_id != DConstants::INVALID_INDEX) {
      if (virtual_column_id ==
          MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
        result->file_row_number = i;
      }
      continue;
    }
    result->outputs[column_id] = i;
    const auto& name = bind.names[column_id];
    if (name == "content" || name == "wikilinks" || name == "tags" ||
        name == "stats") {
      result->renders_content = true;
    }
  }
  result->writing.assign(input.column_ids.size(), true);
  result->filter_set = input.filters.get();
  return std::move(result);
}

template<MarkdownReadKind KIND>
static void LoadMarkdownFile(ClientContext& context,
                             const MarkdownFileBindData& bind,
                             MarkdownFileGlobalState& state) {
  const auto& options = bind.options;
  const auto& file_path = bind.file;
  try {
    state.content =
      MarkdownReader::ReadMarkdownFile(context, bind.file_info, options);
    const auto content = state.content.text;
    switch (KIND) {
      case MarkdownReadKind::DOCUMENTS:
        state.rows = 1;
        break;
      case MarkdownReadKind::SECTIONS: {
        if (options.extract_metadata && options.min_level <= 1 &&
            SectionMatchesFilter("frontmatter", "frontmatter",
                                 options.section_filter)) {
          const auto frontmatter =
            markdown_utils::ExtractRawFrontmatter(content);
          if (!frontmatter.empty()) {
            markdown_utils::MarkdownSection fm_section;
            fm_section.id = "frontmatter";
            fm_section.section_path = "frontmatter";
            fm_section.level = 0;  // Special level for frontmatter
            fm_section.title = "frontmatter";
            if (options.include_content) {
              fm_section.content = frontmatter;
            }
            fm_section.parent_id = "";
            fm_section.position = 0;
            fm_section.start_line = 1;
            fm_section.end_line =
              static_cast<idx_t>(absl::c_count(frontmatter, '\n') + 3);
            state.sections.push_back(std::move(fm_section));
          }
        }
        const bool drop_empty = !options.include_empty_sections;
        for (auto& section : MarkdownReader::ProcessSections(
               content, options,
               (options.include_content && state.renders_content) ||
                 drop_empty)) {
          if ((drop_empty && section.content.empty()) ||
              !SectionMatchesFilter(section.id, section.section_path,
                                    options.section_filter)) {
            continue;
          }
          if (!options.include_content) {
            section.content = std::string_view();
            section.owned_content.reset();
          }
          state.sections.push_back(std::move(section));
        }
        state.rows = state.sections.size();
        break;
      }
      case MarkdownReadKind::BLOCKS:
        // Emit the canonical structured representation: rich text as
        // kind='inline' child rows, not markdown syntax inside `content`.
        state.blocks =
          markdown_utils::ParseBlocks(content, options.extract_metadata);
        state.rows = state.blocks.size();
        break;
    }
  } catch (const irs::SqlError& e) {
    HandleUnreadableFile(context, options, file_path, e);
    state.rows = 0;
  }
}

static void WriteFilePath(Vector& target, idx_t output_idx,
                          const std::string& file) {
  if (output_idx == 0) {
    markdown_writer::WriteCheckedString(target, 0, file);
    return;
  }
  auto paths = FlatVector::GetDataMutable<string_t>(target);
  paths[output_idx] = paths[output_idx - 1];
}

static void WriteDocumentRow(const MarkdownFileBindData& bind,
                             const MarkdownFileGlobalState& state,
                             const std::vector<bool>& writing,
                             DataChunk& output, idx_t output_idx) {
  const auto& options = bind.options;
  const auto content = state.content.text;
  idx_t column_idx = 0;
  auto next = [&] { return Projected(state, writing, output, column_idx++); };
  if (auto target = next()) {
    FlatVector::GetDataMutable<string_t>(*target)[output_idx] =
      string_t(content.data(), NumericCast<uint32_t>(content.size()));
    StringVector::AddAuxiliaryData(
      *target, std::make_unique<RowBufferHolder>(state.content.owner));
  }
  if (options.extract_metadata) {
    if (auto target = next()) {
      markdown_writer::WriteStringMap(
        *target, output_idx,
        markdown_utils::ExtractMetadata(content).custom_fields);
    }
  }
  if (options.include_stats) {
    if (auto target = next()) {
      markdown_writer::WriteStats(*target, output_idx,
                                  markdown_utils::CalculateStats(content));
    }
  }
  if (options.include_filepath) {
    if (auto target = next()) {
      WriteFilePath(*target, output_idx, bind.file);
    }
  }
  if (options.extract_wikilinks) {
    if (auto target = next()) {
      WriteWikilinks(*target, output_idx, content);
    }
  }
  if (options.extract_tags) {
    if (auto target = next()) {
      WriteTags(*target, output_idx, content);
    }
  }
}

static void WriteSectionRow(const MarkdownFileBindData& bind,
                            const MarkdownFileGlobalState& state,
                            const std::vector<bool>& writing,
                            const markdown_utils::MarkdownSection& section,
                            DataChunk& output, idx_t output_idx) {
  const auto& options = bind.options;
  idx_t column_idx = 0;
  auto next = [&] { return Projected(state, writing, output, column_idx++); };
  if (auto target = next()) {
    markdown_writer::WriteString(*target, output_idx, section.id);
  }
  if (auto target = next()) {
    markdown_writer::WriteString(*target, output_idx, section.section_path);
  }
  if (auto target = next()) {
    markdown_writer::WriteNumber(*target, output_idx,
                                 static_cast<int32_t>(section.level));
  }
  if (auto target = next()) {
    markdown_writer::WriteString(*target, output_idx, section.title);
  }
  if (auto target = next()) {
    if (output_idx == 0) {
      StringVector::AddAuxiliaryData(
        *target, std::make_unique<RowBufferHolder>(state.content.owner));
    }
    if (section.owned_content) {
      markdown_writer::WriteString(*target, output_idx, section.content);
    } else {
      FlatVector::GetDataMutable<string_t>(*target)[output_idx] = string_t(
        section.content.data(), NumericCast<uint32_t>(section.content.size()));
    }
  }
  if (auto target = next()) {
    markdown_writer::WriteOptionalString(*target, output_idx,
                                         section.parent_id);
  }
  if (auto target = next()) {
    markdown_writer::WriteNumber(*target, output_idx,
                                 static_cast<int64_t>(section.start_line));
  }
  if (auto target = next()) {
    markdown_writer::WriteNumber(*target, output_idx,
                                 static_cast<int64_t>(section.end_line));
  }
  if (options.include_stats) {
    if (auto target = next()) {
      markdown_writer::WriteStats(
        *target, output_idx, markdown_utils::CalculateStats(section.content));
    }
  }
  if (options.include_filepath) {
    if (auto target = next()) {
      WriteFilePath(*target, output_idx, bind.file);
    }
  }
  if (options.extract_wikilinks) {
    if (auto target = next()) {
      WriteWikilinks(*target, output_idx, section.content);
    }
  }
  if (options.extract_tags) {
    if (auto target = next()) {
      WriteTags(*target, output_idx, section.content);
    }
  }
}

static void WriteBlockRow(const MarkdownFileBindData& bind,
                          const MarkdownFileGlobalState& state,
                          const std::vector<bool>& writing,
                          const markdown_utils::MarkdownBlock& block,
                          DataChunk& output, idx_t output_idx) {
  const auto& options = bind.options;
  idx_t column_idx = 0;
  auto next = [&] { return Projected(state, writing, output, column_idx++); };
  for (idx_t field = 0; field <= MdBlockVocabulary::ELEMENT_ORDER_IDX;
       field++) {
    if (auto target = next()) {
      markdown_writer::WriteBlockField(*target, output_idx, block, field);
    }
  }
  if (options.include_filepath) {
    if (auto target = next()) {
      WriteFilePath(*target, output_idx, bind.file);
    }
  }
  if (options.extract_wikilinks) {
    if (auto target = next()) {
      WriteWikilinks(*target, output_idx, block.content);
    }
  }
  if (options.extract_tags) {
    if (auto target = next()) {
      WriteTags(*target, output_idx, block.content);
    }
  }
}

template<MarkdownReadKind KIND>
static void WriteRow(const MarkdownFileBindData& bind,
                     const MarkdownFileGlobalState& state,
                     const std::vector<bool>& writing, idx_t row,
                     DataChunk& output, idx_t output_idx) {
  switch (KIND) {
    case MarkdownReadKind::DOCUMENTS:
      WriteDocumentRow(bind, state, writing, output, output_idx);
      break;
    case MarkdownReadKind::SECTIONS:
      WriteSectionRow(bind, state, writing, state.sections[row], output,
                      output_idx);
      break;
    case MarkdownReadKind::BLOCKS:
      WriteBlockRow(bind, state, writing, state.blocks[row], output,
                    output_idx);
      break;
  }
  if (state.file_row_number.IsValid() &&
      writing[state.file_row_number.GetIndex()]) {
    FlatVector::GetDataMutable<int64_t>(
      output.data[state.file_row_number.GetIndex()])[output_idx] =
      NumericCast<int64_t>(row);
  }
}

template<MarkdownReadKind KIND>
static MarkdownFileGlobalState& LoadedState(ClientContext& context,
                                            TableFunctionInput& input) {
  auto& state = downCast<MarkdownFileGlobalState>(*input.global_state);
  if (!state.loaded.load(std::memory_order_acquire)) {
    absl::MutexLock guard(state.load_lock);
    if (!state.loaded.load(std::memory_order_relaxed)) {
      LoadMarkdownFile<KIND>(
        context, downCast<MarkdownFileBindData>(*input.bind_data), state);
      state.loaded.store(true, std::memory_order_release);
    }
  }
  return state;
}

template<MarkdownReadKind KIND, typename ROW>
static idx_t WriteRows(const MarkdownFileBindData& bind,
                       const MarkdownFileGlobalState& state,
                       PushedFilters& filters, std::vector<bool>& writing,
                       idx_t count, DataChunk& output, ROW&& row_of) {
  const auto write = [&](const SelectionVector* rows, idx_t n) {
    for (idx_t i = 0; i < n; i++) {
      WriteRow<KIND>(bind, state, writing,
                     row_of(rows ? rows->get_index(i) : i), output, i);
    }
  };
  if (filters.Empty()) {
    write(nullptr, count);
    return count;
  }
  const auto kept = filters.Scan(
    output, count, [&](idx_t column, const SelectionVector* rows, idx_t n) {
      writing.assign(writing.size(), false);
      writing[column] = true;
      write(rows, n);
    });
  for (idx_t column = 0; column < writing.size(); column++) {
    writing[column] = !filters.Filters(column);
  }
  if (kept > 0) {
    write(kept < count ? &filters.Rows() : nullptr, kept);
  }
  writing.assign(writing.size(), true);
  return kept;
}

template<MarkdownReadKind KIND>
static void MarkdownFileScan(ClientContext& context, TableFunctionInput& input,
                             DataChunk& output) {
  auto& bind = downCast<MarkdownFileBindData>(*input.bind_data);
  auto& state = LoadedState<KIND>(context, input);
  if (!state.filters_ready) {
    state.filters_ready = true;
    state.filters.Initialize(context, state.filter_set);
  }
  state.filters.UseOrder(input.filter_order);
  while (state.position < state.rows) {
    const idx_t first = state.position;
    const idx_t count =
      std::min<idx_t>(state.rows - first, STANDARD_VECTOR_SIZE);
    state.position += count;
    const auto kept =
      WriteRows<KIND>(bind, state, state.filters, state.writing, count, output,
                      [&](idx_t i) { return first + i; });
    if (kept == 0) {
      output.Reset();
      continue;
    }
    output.SetChildCardinality(kept);
    return;
  }
  output.SetChildCardinality(0);
}

template<MarkdownReadKind KIND>
static void MarkdownFileLookup(ClientContext& context,
                               TableFunctionInput& input, DataChunk& output) {
  auto& bind = downCast<MarkdownFileBindData>(*input.bind_data);
  auto& state = LoadedState<KIND>(context, input);
  idx_t found = 0;
  for (idx_t i = 0; i < input.pk_lookups.size(); i++) {
    const auto row = input.pk_lookups[i];
    if (row >= 0 && static_cast<idx_t>(row) < state.rows) {
      input.pk_survivors[found++] = i;
    }
  }
  PushedFilters filters;
  filters.Initialize(context, state.filter_set);
  filters.UseOrder(input.filter_order);
  std::vector<bool> writing(state.writing.size(), true);
  const auto kept =
    WriteRows<KIND>(bind, state, filters, writing, found, output, [&](idx_t i) {
      return static_cast<idx_t>(input.pk_lookups[input.pk_survivors[i]]);
    });
  if (kept < found) {
    filters.Remap(input.pk_survivors, kept);
  }
  output.SetChildCardinality(kept);
}

struct MarkdownNamedParam {
  const char* name;
  LogicalType type;
};

template<MarkdownReadKind KIND>
static TableFunction MarkdownKindFunction(
  const char* name, std::span<const MarkdownNamedParam> kind_params) {
  TableFunction function(name, {LogicalType::VARCHAR}, MarkdownFileScan<KIND>,
                         MarkdownFileBind<KIND>, MarkdownFileInitGlobal);
  std::vector<MarkdownNamedParam> params = {
    {"extract_metadata", LogicalType(LogicalTypeId::BOOLEAN)},
    {"normalize_content", LogicalType(LogicalTypeId::BOOLEAN)},
    {"ignore_errors", LogicalType(LogicalTypeId::BOOLEAN)},
    {"extract_extensions", LogicalType(LogicalTypeId::VARCHAR)},
    {"include_filepath", LogicalType(LogicalTypeId::BOOLEAN)},
  };
  params.insert(params.end(), kind_params.begin(), kind_params.end());
  function.GetSignature().WithTypedKwargs(
    "options", [&params](TypedKwargs& kwargs) {
      for (const auto& param : params) {
        kwargs.Add(param.name, param.type);
      }
    });
  function.projection_pushdown = true;
  function.filter_pushdown = true;
  function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
  function.cardinality = [](ClientContext& context,
                            const FunctionData* bind_data) {
    auto& bind = downCast<MarkdownFileBindData>(*bind_data);
    if (bind.bytes_per_row == 0) {
      return std::make_unique<NodeStatistics>(1);
    }
    idx_t size = 0;
    if (bind.file_info.extended_info &&
        bind.file_info.extended_info->file_size.IsValid()) {
      size = bind.file_info.extended_info->file_size.GetIndex();
    } else {
      try {
        auto& fs = FileSystem::GetFileSystem(context);
        size = NumericCast<idx_t>(fs.GetFileSize(
          *fs.OpenFile(bind.file_info, FileFlags::FILE_FLAGS_READ)));
      } catch (const irs::SqlError&) {
        return std::make_unique<NodeStatistics>(1);
      }
    }
    return EstimateRows(size, bind.bytes_per_row);
  };
  function.table_scan_progress = [](ClientContext&, const FunctionData*,
                                    const GlobalTableFunctionState* state) {
    if (!state) {
      return 0.0;
    }
    auto& file = downCast<MarkdownFileGlobalState>(*state);
    const idx_t rows = file.rows.load(std::memory_order_relaxed);
    return rows == 0
             ? (file.loaded.load(std::memory_order_relaxed) ? 100.0 : 0.0)
             : 100.0 * double(file.position.load(std::memory_order_relaxed)) /
                 double(rows);
  };
  return function;
}

static TableFunction MarkdownFileFunction(MarkdownReadKind kind) {
  switch (kind) {
    case MarkdownReadKind::DOCUMENTS:
      return MarkdownKindFunction<MarkdownReadKind::DOCUMENTS>(
        "read_single_markdown_file",
        {
          {"include_stats", LogicalType(LogicalTypeId::BOOLEAN)},
          {"content_as_varchar", LogicalType(LogicalTypeId::BOOLEAN)},
        });
    case MarkdownReadKind::SECTIONS:
      return MarkdownKindFunction<MarkdownReadKind::SECTIONS>(
        "read_single_markdown_sections_file",
        {
          {"include_stats", LogicalType(LogicalTypeId::BOOLEAN)},
          {"content_as_varchar", LogicalType(LogicalTypeId::BOOLEAN)},
          {"include_content", LogicalType(LogicalTypeId::BOOLEAN)},
          {"min_level", LogicalType(LogicalTypeId::INTEGER)},
          {"max_level", LogicalType(LogicalTypeId::INTEGER)},
          {"include_empty_sections", LogicalType(LogicalTypeId::BOOLEAN)},
          {"content_mode", LogicalType(LogicalTypeId::VARCHAR)},
          {"max_depth", LogicalType(LogicalTypeId::INTEGER)},
          {"max_content_length", LogicalType(LogicalTypeId::UBIGINT)},
          {"section_filter", LogicalType(LogicalTypeId::VARCHAR)},
        });
    case MarkdownReadKind::BLOCKS:
      return MarkdownKindFunction<MarkdownReadKind::BLOCKS>(
        "read_single_markdown_blocks_file", {});
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("unknown Markdown read kind"));
}

template<MarkdownReadKind KIND>
static TableFunctionMultiFileSettings MarkdownFileSettings() {
  TableFunctionMultiFileSettings settings;
  settings.glob_input = FileGlobOptions::ALLOW_EMPTY;
  settings.reader_type = "Markdown";
  settings.lookup = MarkdownFileLookup<KIND>;
  settings.row_id_names = {"file_index", "file_row_number"};
  return settings;
}

static void ParseMarkdownFilename(ClientContext& context,
                                  named_argument_map_t& named_parameters) {
  auto it = named_parameters.find("filename");
  if (it == named_parameters.end()) {
    return;
  }
  MultiFileOptions file_options;
  MultiFileReader::CreateDefault("read_markdown")
    ->ParseOption(it->first, it->second, file_options, context);
  if (file_options.filename_column !=
      MultiFileOptions::DEFAULT_FILENAME_COLUMN) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("The Markdown readers name the file column "
                            "\"filename\": FILENAME takes a boolean"));
  }
  named_parameters.erase(it);
  named_parameters[Identifier("include_filepath")] =
    Value::BOOLEAN(file_options.filename);
}

template<MarkdownReadKind KIND>
static std::unique_ptr<FunctionData> MarkdownBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto& named_parameters = input.named_parameters;
  ParseMarkdownFilename(context, named_parameters);
  MarkdownReader::MarkdownReadOptions options;
  ParseMarkdownOptions(named_parameters, options);

  Value paths = input.inputs[0];
  if (paths.type().id() == LogicalTypeId::VARIANT && !paths.IsNull()) {
    paths = VariantValue::GetValue(paths);
  }
  if (KIND == MarkdownReadKind::SECTIONS && !paths.IsNull()) {
    std::string fragment;
    if (paths.type().id() == LogicalTypeId::VARCHAR) {
      auto parsed = ParseFragmentFromPath(paths.ToString());
      paths = Value(parsed.first);
      fragment = parsed.second;
    } else if (paths.type().id() == LogicalTypeId::LIST) {
      auto& children = ListValue::GetChildren(paths);
      if (ListType::GetChildType(paths.type()).id() == LogicalTypeId::VARCHAR) {
        std::vector<Value> clean_paths;
        for (auto& file_value : children) {
          if (file_value.IsNull()) {
            clean_paths.push_back(file_value);
            continue;
          }
          auto parsed = ParseFragmentFromPath(StringValue::Get(file_value));
          clean_paths.emplace_back(parsed.first);
          if (fragment.empty()) {
            fragment = parsed.second;
          }
        }
        paths = Value::LIST(LogicalType::VARCHAR, std::move(clean_paths));
      }
    }
    if (options.section_filter.empty() && !fragment.empty()) {
      named_parameters[Identifier("section_filter")] = Value(fragment);
    }
  }

  if (!input.file_list) {
    auto files =
      MarkdownReader::GetFiles(context, paths, options.ignore_errors);
    if (files.empty()) {
      MarkdownSchema(KIND, options, return_types, names);
    }
    input.file_list = std::make_shared<SimpleMultiFileList>(std::move(files));
  }
  return TableFunctionMultiFileWrapper::MultiFileBindWith(
    context, input, return_types, names, MarkdownFileFunction(KIND),
    MarkdownFileSettings<KIND>());
}

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//

template<MarkdownReadKind KIND>
static void RegisterReader(BuiltinFunctions& loader, const std::string& name,
                           const std::string& description,
                           const std::string& example) {
  auto function_set = TableFunctionMultiFileWrapper::CreateFunctionSet(
    MarkdownFileFunction(KIND), Identifier(name), MarkdownFileSettings<KIND>(),
    MarkdownBind<KIND>);
  loader.AddFunction(std::move(function_set))
    .descriptions.push_back({
      .description = description,
      .examples = {example},
      .categories = {"markdown"},
    });
  loader.AddFunction(MarkdownFileFunction(KIND));
}

void MarkdownReader::RegisterFunction(BuiltinFunctions& loader) {
  RegisterReader<MarkdownReadKind::DOCUMENTS>(
    loader, "read_markdown",
    "Read Markdown documents from files into table format with frontmatter and "
    "content.",
    "SELECT * FROM read_markdown('README.md')");
  RegisterReader<MarkdownReadKind::SECTIONS>(
    loader, "read_markdown_sections",
    "Read Markdown files split by headings into structured sections.",
    "SELECT * FROM read_markdown_sections('README.md')");
  RegisterReader<MarkdownReadKind::BLOCKS>(
    loader, "read_markdown_blocks",
    "Read Markdown files parsed into atomic block elements.",
    "SELECT * FROM read_markdown_blocks('README.md')");
}

}  // namespace duckdb
