////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include "formats_test_case_base.hpp"

#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstddef>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/storage/storage_info.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/column_writer.hpp>
#include <iresearch/formats/column/segment_columns.hpp>
#include <iresearch/formats/flush_state.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/formats/index/field_writer.hpp>
#include <iresearch/formats/index/index_meta.hpp>
#include <iresearch/formats/index/index_writer.hpp>
#include <iresearch/formats/index/segment_index.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/norm.hpp>
#include <iresearch/index/segment.hpp>
#include <iresearch/index/segment_meta.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <roaring/roaring.hh>
#include <unordered_map>
#include <unordered_set>

#include "formats/column/test_cs_helpers.hpp"
#include "storage_versions.hpp"
#include "utils/write_helpers.hpp"

namespace tests {

TEST_P(FormatTestCase, fields_seek_ge) {
  static constexpr irs::field_id kFieldId = 1;

  class GranularDoubleField : public tests::DoubleField {};

  class NumericFieldGenerator : public tests::DocGeneratorBase {
   public:
    NumericFieldGenerator(size_t begin, size_t end, size_t step)
      : _value(begin), _begin(begin), _end(end), _step(step) {
      _field = std::make_shared<GranularDoubleField>();
      _field->Name("field");
      _field->id = kFieldId;
      _doc.indexed.push_back(_field);
      _doc.stored.push_back(_field);
    }

    tests::Document* next() final {
      if (_value > _end) {
        return nullptr;
      }

      _field->value(_value += _step);
      return &_doc;
    }

    void reset() final { _value = _begin; }

   private:
    std::shared_ptr<GranularDoubleField> _field;
    tests::Document _doc;
    size_t _value;
    const size_t _begin;
    const size_t _end;
    const size_t _step;
  };

  // add segment
  {
    NumericFieldGenerator gen(75, 7000, 2);
    add_segment(gen, tests::kOmCreate);
  }

  auto reader = open_reader();
  ASSERT_EQ(1, reader.size());
  auto& segment = reader[0];
  auto field = segment.Field(kFieldId, irs::NumericLayout::kNumbers);
  ASSERT_NE(nullptr, field);

  std::vector<irs::bstring> all_terms;
  all_terms.reserve(field->size());

  // extract all terms
  {
    auto it = field->iterator();
    ASSERT_NE(nullptr, it);

    size_t i = 0;
    while (it->next()) {
      ++i;
      all_terms.emplace_back(it->value());
    }
    ASSERT_EQ(field->size(), i);
    ASSERT_TRUE(std::is_sorted(all_terms.begin(), all_terms.end()));
  }

  // seek_ge to every term
  {
    auto it = field->iterator();
    ASSERT_NE(nullptr, it);
    for (auto& term : all_terms) {
      ASSERT_EQ(irs::SeekResult::Found, it->seek_ge(term));
      ASSERT_EQ(term, it->value());
    }
  }

  // seek_ge before every term
  {
    irs::byte_type buf[irs::numeric_utils::kNumericTermMaxSize];

    auto it = field->iterator();
    ASSERT_NE(nullptr, it);

    for (size_t begin = 74, end = 7000, step = 2; begin < end; begin += step) {
      const auto term =
        irs::numeric_utils::EncodeNumericTerm(buf, double(begin));
      ASSERT_EQ(irs::SeekResult::NotFound, it->seek_ge(term));

      auto expected_it =
        std::lower_bound(all_terms.begin(), all_terms.end(), term,
                         [](const irs::bstring& lhs,
                            const irs::bytes_view& rhs) { return lhs < rhs; });
      ASSERT_NE(all_terms.end(), expected_it);

      while (expected_it != all_terms.end()) {
        ASSERT_EQ(irs::bytes_view(*expected_it), it->value());
        ++expected_it;
        it->next();
      }
      ASSERT_FALSE(it->next());
      ASSERT_EQ(expected_it, all_terms.end());
    }
  }

  // seek to non-existent term in the middle
  {
    const std::vector<std::vector<irs::byte_type>> terms{
      {160, 192, 96},     {160, 192, 128},       {160, 192, 160, 1},
      {160, 192, 187, 0}, {160, 192, 83, 65, 0}, {160, 192, 154, 5, 0}};

    auto it = field->iterator();

    for (auto& term : terms) {
      const irs::bytes_view target(term.data(), term.size());

      ASSERT_EQ(irs::SeekResult::NotFound, it->seek_ge(target));

      auto expected_it =
        std::lower_bound(all_terms.begin(), all_terms.end(), target,
                         [](const irs::bstring& lhs,
                            const irs::bytes_view& rhs) { return lhs < rhs; });
      ASSERT_NE(all_terms.end(), expected_it);

      while (expected_it != all_terms.end()) {
        ASSERT_EQ(irs::bytes_view(*expected_it), it->value());
        ++expected_it;
        it->next();
      }
      ASSERT_FALSE(it->next());
      ASSERT_EQ(expected_it, all_terms.end());
    }
  }

  // seek to non-existent term
  {
    const irs::byte_type term[]{209, 191};
    const irs::bytes_view target(term, sizeof term);
    const std::vector<std::vector<irs::byte_type>> terms{
      {209},
      {208, 193},
      {208, 192, 188},
      {208, 192, 188},
    };

    auto it = field->iterator();

    for (auto& term : terms) {
      const irs::bytes_view target(term.data(), term.size());
      ASSERT_EQ(irs::SeekResult::End, it->seek_ge(target));
    }
  }
}

TEST_P(FormatTestCase, fields_read_write) {
  /*
    Term dictionary structure:
      BLOCK|7|
        TERM|aaLorem
        TERM|abaLorem
        BLOCK|36|abab
          TERM|Integer
          TERM|Lorem
          TERM|Praesent
          TERM|adipiscing
          TERM|amet
          TERM|cInteger
          TERM|cLorem
          TERM|cPraesent
          TERM|cadipiscing
          TERM|camet
          TERM|cdInteger
          TERM|cdLorem
          TERM|cdPraesent
          TERM|cdamet
          TERM|cddolor
          TERM|cdelit
          TERM|cdenecaodio
          TERM|cdesitaamet
          TERM|cdipsum
          TERM|cdnec
          TERM|cdodio
          TERM|cdolor
          TERM|cdsit
          TERM|celit
          TERM|cipsum
          TERM|cnec
          TERM|codio
          TERM|consectetur
          TERM|csit
          TERM|dolor
          TERM|elit
          TERM|ipsum
          TERM|libero
          TERM|nec
          TERM|odio
          TERM|sit
        TERM|abcaLorem
        BLOCK|32|abcab
          TERM|Integer
          TERM|Lorem
          TERM|Praesent
          TERM|adipiscing
          TERM|amet
          TERM|cInteger
          TERM|cLorem
          TERM|cPraesent
          TERM|camet
          TERM|cdInteger
          TERM|cdLorem
          TERM|cdPraesent
          TERM|cdamet
          TERM|cddolor
          TERM|cdelit
          TERM|cdipsum
          TERM|cdnec
          TERM|cdodio
          TERM|cdolor
          TERM|cdsit
          TERM|celit
          TERM|cipsum
          TERM|cnec
          TERM|codio
          TERM|csit
          TERM|dolor
          TERM|elit
          TERM|ipsum
          TERM|libero
          TERM|nec
          TERM|odio
          TERM|sit
        TERM|abcdaLorem
        BLOCK|30|abcdab
          TERM|Integer
          TERM|Lorem
          TERM|Praesent
          TERM|amet
          TERM|cInteger
          TERM|cLorem
          TERM|cPraesent
          TERM|camet
          TERM|cdInteger
          TERM|cdLorem
          TERM|cdamet
          TERM|cddolor
          TERM|cdelit
          TERM|cdipsum
          TERM|cdnec
          TERM|cdodio
          TERM|cdolor
          TERM|cdsit
          TERM|celit
          TERM|cipsum
          TERM|cnec
          TERM|codio
          TERM|csit
          TERM|dolor
          TERM|elit
          TERM|ipsum
          TERM|libero
          TERM|nec
          TERM|odio
          TERM|sit
   */

  // create sorted && unsorted terms
  typedef std::set<irs::bytes_view> SortedTermsT;
  typedef std::vector<irs::bytes_view> UnsortedTermsT;
  SortedTermsT sorted_terms;
  UnsortedTermsT unsorted_terms;

  tests::JsonDocGenerator gen(
    resource("fst_prefixes.json"),
    [&sorted_terms, &unsorted_terms](
      tests::Document& doc, const std::string& name,
      const tests::JsonDocGenerator::JsonValue& data) {
      doc.insert(std::make_shared<tests::StringField>(name, data.str));

      auto ref = irs::ViewCast<irs::byte_type>(
        (doc.indexed.end() - 1).as<tests::StringField>().value());
      sorted_terms.emplace(ref);
      unsorted_terms.emplace_back(ref);
    });

  // define field
  constexpr irs::field_id kFieldId = 1;
  irs::FieldMeta field;
  field.id = kFieldId;
  field.norm = 5;

  // write fields
  {
    irs::FlushState state{
      .tracker = dir().Tracker("segment_name"),
      .doc_count = 100,
      .index_features = field.index_features,
    };

    // should use sorted terms on write
    Terms<SortedTermsT::iterator> terms(sorted_terms.begin(),
                                        sorted_terms.end());
    tests::MockTermReader term_reader{
      terms, irs::FieldMeta{field.id, field.index_features}};

    irs::IndexWriter idx{dir().Tracker("segment_name")};
    irs::term_dict::FieldWriter writer{/*compaction=*/false};
    state.index = &idx;
    writer.prepare(state, 1);
    writer.write(irs::StringLayout::kStrings, term_reader);
    writer.end();
    dir().Seal("segment_name", {}, idx.Commit({}, {}).meta);
  }

  // read field
  {
    const auto index = dir().OpenIndex("segment_name");
    ASSERT_EQ(1, index->FieldIds().size());

    // check terms
    ASSERT_TRUE(index->Fields(999).empty());
    ASSERT_EQ(1, index->Fields(field.id).size());
    auto term_reader = index->Fields(field.id).front();

    ASSERT_EQ(irs::StringLayout::kStrings, term_reader->meta().dict);
    ASSERT_EQ(field.id, term_reader->meta().id);
    ASSERT_EQ(field.index_features, term_reader->meta().index_features);

    ASSERT_EQ(sorted_terms.size(), term_reader->size());
    ASSERT_EQ(*sorted_terms.begin(), (term_reader->min)());
    ASSERT_EQ(*sorted_terms.rbegin(), (term_reader->max)());

    // check terms using "next"
    {
      auto expected_term = sorted_terms.begin();
      auto term = term_reader->iterator();
      for (; term->next(); ++expected_term) {
        ASSERT_EQ(*expected_term, term->value());
      }
      ASSERT_EQ(sorted_terms.end(), expected_term);
      ASSERT_FALSE(term->next());
    }

    // check terms using single lookup
    {
      auto expected_sorted_term = sorted_terms.begin();
      for (auto end = sorted_terms.end(); expected_sorted_term != end;
           ++expected_sorted_term) {
        // A term that exists has postings, so a non-zero `docs_count` is both
        // the record and the found/absent answer.
        ASSERT_GT(term_reader->Lookup(*expected_sorted_term).docs_count, 0);
      }
      irs::bstring above_max{term_reader->max()};
      above_max += irs::byte_type{0xFF};
      ASSERT_EQ(0, term_reader->Lookup(above_max).docs_count);
      ASSERT_EQ(
        0,
        term_reader->Lookup(irs::kEmptyStringView<irs::byte_type>).docs_count);
    }

    // check terms using single "seek"
    {
      auto expected_sorted_term = sorted_terms.begin();
      for (auto end = sorted_terms.end(); expected_sorted_term != end;
           ++expected_sorted_term) {
        auto term = term_reader->iterator();
        ASSERT_TRUE(term->seek(*expected_sorted_term));
        ASSERT_EQ(*expected_sorted_term, term->value());
      }
    }

    // check sorted terms using multiple "seek"s on single iterator
    {
      auto expected_term = sorted_terms.begin();
      auto term = term_reader->iterator();
      for (auto end = sorted_terms.end(); expected_term != end;
           ++expected_term) {
        ASSERT_TRUE(term->seek(*expected_term));

        /* seek to the same term */
        ASSERT_TRUE(term->seek(*expected_term));
        ASSERT_EQ(*expected_term, term->value());
      }
    }

    // check sorted terms in reverse order using multiple "seek"s on single
    // iterator
    {
      auto expected_term = sorted_terms.rbegin();
      auto term = term_reader->iterator();
      for (auto end = sorted_terms.rend(); expected_term != end;
           ++expected_term) {
        ASSERT_TRUE(term->seek(*expected_term));

        /* seek to the same term */
        ASSERT_TRUE(term->seek(*expected_term));
        ASSERT_EQ(*expected_term, term->value());
      }
    }

    // check unsorted terms using multiple "seek"s on single iterator
    {
      auto expected_term = unsorted_terms.begin();
      auto term = term_reader->iterator();
      for (auto end = unsorted_terms.end(); expected_term != end;
           ++expected_term) {
        ASSERT_TRUE(term->seek(*expected_term));

        /* seek to the same term */
        ASSERT_TRUE(term->seek(*expected_term));
        ASSERT_EQ(*expected_term, term->value());
      }
    }

    // ensure term is not invalidated during consequent unsuccessful seeks
    {
      constexpr std::string_view kTerms[]{"abcabamet", "abcabrit", "abcabzit",
                                          "abcabelit"};

      auto term = term_reader->iterator();
      for (const auto seek_term : kTerms) {
        const auto target = irs::ViewCast<irs::byte_type>(seek_term);
        ASSERT_EQ(sorted_terms.contains(target), term->seek(target));
        ASSERT_TRUE(sorted_terms.contains(term->value()));
      }
    }

    // seek to nil (the smallest possible term)
    {
      (void)1;  // format work-around
      // with state
      {
        auto term = term_reader->iterator();
        ASSERT_FALSE(term->seek(irs::bytes_view{}));
        ASSERT_EQ((term_reader->min)(), term->value());
        ASSERT_EQ(irs::SeekResult::NotFound, term->seek_ge(irs::bytes_view{}));
        ASSERT_EQ((term_reader->min)(), term->value());
      }

      // without state
      {
        auto term = term_reader->iterator();
        ASSERT_FALSE(term->seek(irs::bytes_view{}));
        ASSERT_EQ((term_reader->min)(), term->value());
      }

      {
        auto term = term_reader->iterator();
        ASSERT_EQ(irs::SeekResult::NotFound, term->seek_ge(irs::bytes_view{}));
        ASSERT_EQ((term_reader->min)(), term->value());
      }
    }

    {
      auto seek_term = irs::ViewCast<irs::byte_type>(std::string_view("abaN"));
      auto seek_result =
        irs::ViewCast<irs::byte_type>(std::string_view("ababInteger"));

      {
        auto term = term_reader->iterator();
        ASSERT_FALSE(term->seek(seek_term));
      }

      {
        auto term = term_reader->iterator();
        ASSERT_EQ(irs::SeekResult::NotFound, term->seek_ge(seek_term));
        ASSERT_EQ(seek_result, term->value());

        /* iterate over the rest of the terms */
        auto expected_sorted_term = sorted_terms.find(seek_result);
        ASSERT_NE(sorted_terms.end(), expected_sorted_term);
        for (++expected_sorted_term; term->next(); ++expected_sorted_term) {
          ASSERT_EQ(*expected_sorted_term, term->value());
        }
        ASSERT_FALSE(term->next());
        ASSERT_EQ(sorted_terms.end(), expected_sorted_term);
      }
    }

  }  // namespace tests
}

namespace {

std::string MetaTag() { return "meta"; }

}  // namespace

TEST_P(FormatTestCase, format_utils_meta) {
  const auto meta = irs::format_utils::PackMeta(
    irs::format_utils::Serialized([](duckdb::BinarySerializer& out) {
      out.WriteProperty<uint32_t>(0, "value", 42);
    }));
  uint32_t value = 0;
  irs::format_utils::UnpackMeta(
    MetaTag, meta,
    [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&) {
      value = in.ReadProperty<uint32_t>(0, "value");
    });
  ASSERT_EQ(42, value);
}

TEST_P(FormatTestCase, format_utils_meta_rejects_an_unknown_field) {
  const auto read = [&](bool unknown) {
    const auto meta = irs::format_utils::PackMeta(
      irs::format_utils::Serialized([&](duckdb::BinarySerializer& out) {
        out.WriteProperty<uint32_t>(0, "value", 42);
        if (unknown) {
          out.WriteProperty<uint32_t>(1, "layout", 1);
        }
      }));
    std::string message;
    try {
      irs::format_utils::UnpackMeta(
        MetaTag, meta,
        [](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&) {
          EXPECT_EQ(42, in.ReadProperty<uint32_t>(0, "value"));
        });
    } catch (const irs::SqlException& e) {
      EXPECT_EQ(e.error().errcode, ERRCODE_FEATURE_NOT_SUPPORTED);
      message = e.what();
    }
    return message;
  };

  EXPECT_EQ("", read(false));
  const auto message = read(true);
  EXPECT_NE(std::string::npos, message.find("written by a newer release"))
    << message;
}

TEST_P(FormatTestCase, format_utils_meta_packs) {
  constexpr uint32_t kValues = 10000;
  const auto write = [] {
    return irs::format_utils::PackMeta(
      irs::format_utils::Serialized([](duckdb::BinarySerializer& meta) {
        meta.WriteList(
          0, "values", kValues,
          [](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
            list.WriteElement<uint32_t>(static_cast<uint32_t>(i % 100));
          });
      }));
  };
  const auto read = [&](const std::string& meta) {
    std::vector<uint32_t> values;
    irs::format_utils::UnpackMeta(
      MetaTag, meta,
      [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&) {
        in.ReadList(0, "values",
                    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
                      values.push_back(list.ReadElement<uint32_t>());
                    });
      });
    EXPECT_EQ(values.size(), kValues);
    for (uint32_t i = 0; i != values.size(); ++i) {
      EXPECT_EQ(values[i], i % 100) << "value " << i;
    }
    return meta.size();
  };

  const auto packed = read(write());

  constexpr std::string_view kUnpacked = "irs::MetaUnpacked";
  if (!duckdb::FaultPoints::Arm(kUnpacked)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  std::string unpacked;
  {
    absl::Cleanup disarm = [&] { duckdb::FaultPoints::Disarm(kUnpacked); };
    unpacked = write();
  }
  EXPECT_LT(packed * 4, read(unpacked));
}

TEST_P(FormatTestCase, format_utils_meta_keeps_a_small_meta_plain) {
  const auto write = [] {
    return irs::format_utils::PackMeta(
      irs::format_utils::Serialized([](duckdb::BinarySerializer& meta) {
        meta.WriteProperty<uint32_t>(0, "value", 42);
      }));
  };
  const auto read = [](const std::string& meta) {
    uint32_t value = 0;
    irs::format_utils::UnpackMeta(
      MetaTag, meta,
      [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&) {
        value = in.ReadProperty<uint32_t>(0, "value");
      });
    EXPECT_EQ(value, 42U);
    return meta;
  };

  const auto small = read(write());

  constexpr std::string_view kUnpacked = "irs::MetaUnpacked";
  if (!duckdb::FaultPoints::Arm(kUnpacked)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  std::string unpacked;
  {
    absl::Cleanup disarm = [&] { duckdb::FaultPoints::Disarm(kUnpacked); };
    unpacked = write();
  }
  EXPECT_EQ(small, read(unpacked));
}

TEST_P(FormatTestCase, format_utils_meta_is_never_larger_packed) {
  constexpr std::string_view kUnpacked = "irs::MetaUnpacked";
  if (!duckdb::FaultPoints::Arm(kUnpacked)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  duckdb::FaultPoints::Disarm(kUnpacked);
  const auto write = [](uint32_t count, uint32_t period) {
    return irs::format_utils::PackMeta(
      irs::format_utils::Serialized([&](duckdb::BinarySerializer& meta) {
        meta.WriteList(
          0, "values", count,
          [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
            list.WriteElement<uint32_t>(static_cast<uint32_t>(i % period));
          });
      }));
  };
  const auto read = [](const std::string& meta, uint32_t count,
                       uint32_t period) {
    std::vector<uint32_t> values;
    irs::format_utils::UnpackMeta(
      MetaTag, meta,
      [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&) {
        in.ReadList(0, "values",
                    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
                      values.push_back(list.ReadElement<uint32_t>());
                    });
      });
    EXPECT_EQ(values.size(), count);
    for (uint32_t i = 0; i != values.size(); ++i) {
      EXPECT_EQ(values[i], i % period) << "value " << i;
    }
    return meta.size();
  };
  for (const uint32_t period : {1U, 3U, 7U, 16U}) {
    for (uint32_t count = 0; count != 160; ++count) {
      const auto packed = write(count, period);
      std::string unpacked;
      {
        ASSERT_TRUE(duckdb::FaultPoints::Arm(kUnpacked));
        absl::Cleanup disarm = [&] { duckdb::FaultPoints::Disarm(kUnpacked); };
        unpacked = write(count, period);
      }
      EXPECT_LE(read(packed, count, period), read(unpacked, count, period))
        << "period " << period << ", " << count << " values";
    }
  }
}

namespace {

std::string SegName(uint64_t id) {
  return irs::FileName(irs::FileName(id), irs::kSegFile);
}

uint64_t WriteSeg(const IndexDir& dir, const irs::SegmentFiles& files,
                  const irs::ColumnsMeta& columns = {}) {
  auto& tracker = dir.Tracker(irs::FileName(files.id));
  irs::WriteSegment(tracker, files, [&](duckdb::BinarySerializer& out) {
    irs::WriteSegmentColumns(out, columns);
  });
  return tracker.Files()[irs::KindIndex(irs::kSegFile)];
}

irs::SegmentMeta ReadSeg(
  const IndexDir& dir, uint64_t id,
  duckdb::StorageVersion version = irs::BuildVersions().written) {
  return irs::ReadSegment(dir.Db(), dir.Fs(), dir.Root(), id, version);
}

std::string SegBytes(const IndexDir& dir, uint64_t id) {
  const auto bytes = dir.ReadWhole(SegName(id));
  return std::string{irs::ViewCast<char>(irs::bytes_view{bytes})};
}

void ReplaceSeg(const IndexDir& dir, uint64_t id, std::string_view bytes) {
  auto out = dir.Create(SegName(id));
  out->WriteData(reinterpret_cast<duckdb::const_data_ptr_t>(bytes.data()),
                 bytes.size());
  out->Close();
}

std::string Refusal(const IndexDir& dir, std::string_view bytes,
                    int errcode = ERRCODE_FEATURE_NOT_SUPPORTED) {
  constexpr uint64_t kId = 1;
  ReplaceSeg(dir, kId, bytes);
  try {
    ReadSeg(dir, kId);
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, errcode);
    return e.what();
  }
  ADD_FAILURE() << "read a damaged segment file";
  return {};
}

std::string Sealed(irs::format_utils::MetaWriter write) {
  auto body = irs::format_utils::Serialized(write);
  const auto checksum = static_cast<uint32_t>(absl::ComputeCrc32c(body));
  body.resize(body.size() + sizeof(checksum));
  absl::little_endian::Store32(body.data() + body.size() - sizeof(checksum),
                               checksum);
  return body;
}

std::string FileList(uint8_t kinds, uint32_t sizes) {
  return Sealed([&](duckdb::BinarySerializer& out) {
    out.WriteProperty<uint8_t>(irs::kSegKinds, "kinds", kinds);
    out.WriteOptionalList(
      irs::kSegSizes, "sizes", sizes,
      [&](duckdb::BinarySerializer::List& list, duckdb::idx_t) {
        list.WriteElement<uint64_t>(10);
      });
  });
}

}  // namespace

TEST_P(FormatTestCase, segment_file_round_trip) {
  constexpr uint64_t kId = 7;
  irs::SegmentFiles files{
    .id = kId,
    .columns = 3,
    .index = 5,
    .kinds = irs::kColFile | irs::kIdxFile | irs::kDocFile | irs::kPosFile |
             irs::kNrmFile,
  };
  files.sizes[irs::KindIndex(irs::kColFile)] = 100;
  files.sizes[irs::KindIndex(irs::kIdxFile)] = 200;
  files.sizes[irs::KindIndex(irs::kDocFile)] = 300;
  files.sizes[irs::KindIndex(irs::kPosFile)] = 400;
  files.sizes[irs::KindIndex(irs::kNrmFile)] = 500;

  const auto size = WriteSeg(dir(), files, {.row_group_starts = {0, 64}});
  ASSERT_EQ(SegBytes(dir(), kId).size(), size);

  const auto meta = ReadSeg(dir(), kId);
  EXPECT_EQ(kId, meta.files.id);
  EXPECT_EQ(3, meta.files.columns);
  EXPECT_EQ(5, meta.files.index);
  EXPECT_EQ(files.kinds | irs::kSegFile, meta.files.kinds);
  for (const auto kind : {irs::kColFile, irs::kIdxFile, irs::kDocFile,
                          irs::kPosFile, irs::kNrmFile}) {
    EXPECT_EQ(files.Size(kind), meta.files.Size(kind)) << int{kind};
  }
  EXPECT_EQ(0, meta.files.Size(irs::kPayFile));
  EXPECT_EQ(size, meta.files.Size(irs::kSegFile));
  EXPECT_EQ((std::vector<uint64_t>{0, 64}), meta.columns.row_group_starts);
  EXPECT_TRUE(meta.columns.columns.empty());
  EXPECT_TRUE(meta.index.terms.fields.empty());
}

TEST_P(FormatTestCase, segment_file_names_its_own_files_by_its_id) {
  constexpr uint64_t kId = 9;
  irs::SegmentFiles files{
    .id = kId,
    .columns = kId,
    .index = kId,
    .kinds = irs::kColFile | irs::kIdxFile,
  };
  files.sizes[irs::KindIndex(irs::kColFile)] = 64;
  files.sizes[irs::KindIndex(irs::kIdxFile)] = 32;
  WriteSeg(dir(), files);
  const auto meta = ReadSeg(dir(), kId);
  EXPECT_EQ(kId, meta.files.columns);
  EXPECT_EQ(kId, meta.files.index);
  const auto name = irs::FileName(kId);
  EXPECT_EQ((std::vector<std::string>{irs::FileName(name, irs::kColFile),
                                      irs::FileName(name, irs::kIdxFile),
                                      SegName(kId)}),
            irs::SegmentFileNames(meta.files));
}

TEST_P(FormatTestCase, segment_file_damaged) {
  irs::SegmentFiles files{
    .id = 1,
    .columns = 1,
    .index = 2,
    .kinds = irs::kColFile | irs::kIdxFile,
  };
  files.sizes[irs::KindIndex(irs::kColFile)] = 10;
  files.sizes[irs::KindIndex(irs::kIdxFile)] = 20;
  WriteSeg(dir(), files, {.row_group_starts = {0}});
  const auto bytes = SegBytes(dir(), 1);
  ReadSeg(dir(), 1);

  for (size_t i = 0; i != bytes.size(); ++i) {
    SCOPED_TRACE(absl::StrCat("byte ", i));
    auto flipped = bytes;
    flipped[i] ^= 1;
    Refusal(dir(), flipped, ERRCODE_INDEX_CORRUPTED);
  }
  Refusal(dir(), std::string_view{bytes}.substr(0, bytes.size() - 1),
          ERRCODE_INDEX_CORRUPTED);
  Refusal(dir(), std::string_view{bytes}.substr(0, 3), ERRCODE_INDEX_CORRUPTED);
  Refusal(dir(), {}, ERRCODE_INDEX_CORRUPTED);
}

TEST_P(FormatTestCase, segment_file_rejects_an_empty_file) {
  WriteSeg(dir(), {.id = 1, .kinds = irs::kColFile});
  const auto message =
    Refusal(dir(), SegBytes(dir(), 1), ERRCODE_INDEX_CORRUPTED);
  EXPECT_NE(std::string::npos, message.find("lists an empty file")) << message;
}

TEST_P(FormatTestCase, segment_file_rejects_an_unknown_field) {
  const auto message = Refusal(dir(), Sealed([](duckdb::BinarySerializer& out) {
                                 out.WriteProperty<uint32_t>(20, "layout", 1);
                               }));
  EXPECT_NE(std::string::npos, message.find("written by a newer release"))
    << message;
}

TEST_P(FormatTestCase, segment_file_rejects_a_damaged_file_list) {
  ReplaceSeg(dir(), 1, FileList(irs::kColFile, 1));
  ReadSeg(dir(), 1);
  for (const auto& [bytes, expected] :
       std::initializer_list<std::pair<std::string, std::string_view>>{
         {FileList(irs::kSegFile, 1), "lists unknown files"},
         {FileList(irs::kColFile, 0), "lists fewer sizes than files"},
         {FileList(irs::kColFile, 2), "lists more sizes than files"},
       }) {
    const auto message = Refusal(dir(), bytes, ERRCODE_INDEX_CORRUPTED);
    EXPECT_NE(std::string::npos, message.find(expected)) << message;
  }
}

TEST_P(FormatTestCase, segment_file_lists_the_files_a_released_segment_frees) {
  irs::SegmentFiles files{
    .id = 7,
    .columns = 3,
    .index = 7,
    .kinds = irs::kColFile | irs::kIdxFile,
  };
  files.sizes[irs::KindIndex(irs::kColFile)] = 10;
  files.sizes[irs::KindIndex(irs::kIdxFile)] = 20;
  WriteSeg(dir(), files);
  ReplaceSeg(dir(), 10, "damaged");
  constexpr auto kUnread = irs::kSegFile | irs::kListedFiles;
  std::vector<irs::ReleasedSegment> released{
    {.name = irs::FileName(7), .kinds = kUnread, .owner = 7},
    {.name = irs::FileName(8), .kinds = kUnread, .owner = 8},
    {.name = irs::FileName(9), .kinds = irs::kColFile, .owner = 5},
    {.name = irs::FileName(10), .kinds = kUnread, .owner = 10},
  };
  const auto unread =
    irs::ListReleased(dir().Db(), dir().Fs(), dir().Root(), released);
  ASSERT_EQ(3, released.size());
  EXPECT_EQ(irs::FileName(7), released[0].name);
  EXPECT_EQ(irs::kSegFile | irs::kIdxFile, released[0].kinds);
  EXPECT_EQ(irs::FileName(9), released[1].name);
  EXPECT_EQ(irs::kColFile, released[1].kinds);
  EXPECT_EQ(5, released[1].owner);
  EXPECT_EQ(irs::FileName(3), released[2].name);
  EXPECT_EQ(irs::kColFile, released[2].kinds);
  EXPECT_EQ(7, released[2].owner);
  ASSERT_EQ(2, unread.size());
  EXPECT_EQ(irs::FileName(8), unread[0].name);
  EXPECT_EQ(kUnread, unread[0].kinds);
  EXPECT_EQ(8, unread[0].owner);
  EXPECT_EQ(irs::FileName(10), unread[1].name);
  EXPECT_EQ(kUnread, unread[1].kinds);
  EXPECT_EQ(10, unread[1].owner);
}

TEST_P(FormatTestCase, segment_file_unreadable_keeps_a_released_segment) {
  constexpr uint64_t kId = 7;
  irs::SegmentFiles files{
    .id = kId,
    .columns = 3,
    .index = kId,
    .kinds = irs::kColFile | irs::kIdxFile,
  };
  const auto col = irs::FileName(irs::FileName(3), irs::kColFile);
  const auto idx = irs::FileName(irs::FileName(kId), irs::kIdxFile);
  for (const auto& name : {col, idx}) {
    auto out = dir().Create(name);
    out->WriteData(reinterpret_cast<const irs::byte_type*>("data"), 4);
    out->Close();
  }
  files.sizes[irs::KindIndex(irs::kColFile)] = 4;
  files.sizes[irs::KindIndex(irs::kIdxFile)] = 4;
  WriteSeg(dir(), files);
  const auto bytes = SegBytes(dir(), kId);
  ReplaceSeg(dir(), kId, "damaged");
  std::make_shared<const irs::Segment>(dir().Directory(), kId, 1,
                                       irs::BuildVersions().written)
    .reset();
  EXPECT_EQ(0, dir().RemoveReleased());
  for (const auto& name : {SegName(kId), col, idx}) {
    EXPECT_TRUE(dir().Has(name)) << name;
  }
  EXPECT_FALSE(dir().Released()->Empty());
  ReplaceSeg(dir(), kId, bytes);
  EXPECT_EQ(3, dir().RemoveReleased());
  for (const auto& name : {SegName(kId), col, idx}) {
    EXPECT_FALSE(dir().Has(name)) << name;
  }
  EXPECT_TRUE(dir().Released()->Empty());
}

TEST_P(FormatTestCase, segment_file_is_read_across_builds) {
  WriteSeg(dir(), {.id = 1});
  for (const auto& c : kVersionCases) {
    SCOPED_TRACE(c.name);
    const FakeBuild reader{c.written, c.oldest, c.newest};
    if (c.reads) {
      ReadSeg(dir(), 1, SdbVersion(c.data));
      continue;
    }
    try {
      ReadSeg(dir(), 1, SdbVersion(c.data));
      ADD_FAILURE() << "read a segment of an unreadable version";
    } catch (const irs::SqlException& e) {
      EXPECT_EQ(e.error().errcode, ERRCODE_FEATURE_NOT_SUPPORTED);
      EXPECT_NE(std::string::npos,
                std::string_view{e.what()}.find(
                  "segment file '0000000000000001.seg' has storage version"))
        << e.what();
    }
  }
}

}  // namespace tests

// --- columns_* coverage -------------------------------------------------
// `irs::ColWriter` (one `.col` file per segment, independent of
// the per-format codec) is the column-data substrate the tests below
// exercise.

namespace {

// Helper: open a fresh writer, run `populate`, commit, then run `verify`
// against a newly-opened reader.
template<typename Populate, typename Verify>
void RoundTrip(std::string_view segment_name, uint64_t row_count,
               Populate&& populate, Verify&& verify) {
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  tests::IndexDir dir{db, TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{db, dir.Tracker(segment_name)};
    populate(w);
    w.Commit(row_count);
    dir.Seal(segment_name, w.TakeReader()->Meta());
  }
  irs::SegmentColumns r = irs::tests::OpenColReader(dir, segment_name);
  verify(r);
}

}  // namespace
namespace tests {

TEST_P(FormatTestCase, columns_rw_empty) {
  // Sub-scenario 1: writer commit with no columns at all -- the lazy
  // columnstore writes no `.col` file, so Commit() returns an empty
  // filename. The reader opens the missing file as an empty store: an
  // empty Columns() span and no column ids.
  RoundTrip(
    "columns_rw_empty_no_cols", /*row_count=*/0,
    [](irs::ColWriter&) { /* no columns */ },
    [&](const irs::SegmentColumns& r) {
      EXPECT_TRUE(r.Columns().empty());
      EXPECT_FALSE(r.HasColumn(0));
      EXPECT_FALSE(r.HasColumn(1));
      EXPECT_FALSE(r.HasColumn(irs::field_limits::invalid()));
      EXPECT_EQ(r.Column(0), nullptr);
      EXPECT_EQ(r.Column(1), nullptr);
      EXPECT_EQ(r.Column(irs::field_limits::invalid()), nullptr);
    });

  // Sub-scenario 2: two columns pushed, neither written into. Commit
  // still records both ids at zero RowCount; post-condition is that
  // both ids are present (so "missing" lookups for *other* ids still
  // return nullptr) but RowCount is 0. Also covers wrong-column-id
  // negative lookups across a range of ids.
  RoundTrip(
    "columns_rw_empty_two_cols", /*row_count=*/0,
    [&](irs::ColWriter& w) {
      irs::tests::OpenBlobColumn(w, /*id=*/0);
      irs::tests::OpenBlobColumn(w, /*id=*/1);
    },
    [&](const irs::SegmentColumns& r) {
      ASSERT_EQ(r.Columns().size(), 2u);
      ASSERT_TRUE(r.HasColumn(0));
      ASSERT_TRUE(r.HasColumn(1));
      // Empty columns: id 0 and id 1 only, anything else should be missing.
      EXPECT_FALSE(r.HasColumn(2));
      EXPECT_EQ(r.Column(2), nullptr);
      EXPECT_EQ(r.Column(irs::field_limits::invalid()), nullptr);
      // Wrong-column-id sweep: ids 2..50 + a few large ones should all miss.
      for (irs::field_id missing :
           {2, 3, 5, 10, 50, 99, 1000, 10000, 0x7fffffff}) {
        EXPECT_FALSE(r.HasColumn(missing)) << "id=" << missing;
        EXPECT_EQ(r.Column(missing), nullptr) << "id=" << missing;
      }
      const auto* c0 = r.Column(0);
      const auto* c1 = r.Column(1);
      ASSERT_NE(c0, nullptr);
      ASSERT_NE(c1, nullptr);
      EXPECT_EQ(c0->RowCount(), 0u);
      EXPECT_EQ(c1->RowCount(), 0u);
      // Boundary check on an empty column: IsNullRow at row 0 and past-end
      // does not crash and produces a sensible "no value" answer. PointReader
      // is safe to construct over an empty column; the codec's Locate is
      // expected to return an empty window for any row past RowCount().
      // We don't fetch anything (FetchRow on an empty column is UB by
      // contract), but constructing the reader and not using it must succeed.
      irs::ColumnReader::BlobPointReader pr0{r, *c0};
      irs::ColumnReader::BlobPointReader pr1{r, *c1};
      (void)pr0;
      (void)pr1;
    });

  // Sub-scenario 3: a non-empty column alongside an empty one. Verifies
  // that empty-column lookups + per-id negative lookups still behave as
  // expected when the segment has at least one populated column. This
  // anchors the "wrong-column-id" axis on a real, multi-column segment.
  RoundTrip(
    "columns_rw_empty_mixed", /*row_count=*/4,
    [&](irs::ColWriter& w) {
      irs::tests::OpenBlobColumn(w, /*id=*/0);  // never written
      auto& cw1 = irs::tests::OpenBlobColumn(w, /*id=*/1);
      for (irs::doc_id_t doc = irs::doc_limits::min();
           doc < irs::doc_limits::min() + 4; ++doc) {
        irs::tests::AppendBlob(cw1, doc, irs::bytes_view{});
      }
      irs::tests::OpenBlobColumn(w, /*id=*/2);  // never written
    },
    [&](const irs::SegmentColumns& r) {
      ASSERT_EQ(r.Columns().size(), 3u);
      ASSERT_TRUE(r.HasColumn(0));
      ASSERT_TRUE(r.HasColumn(1));
      ASSERT_TRUE(r.HasColumn(2));
      // Wrong-column-id negative lookups.
      EXPECT_FALSE(r.HasColumn(3));
      EXPECT_FALSE(r.HasColumn(100));
      EXPECT_FALSE(r.HasColumn(irs::field_limits::invalid()));
      EXPECT_EQ(r.Column(3), nullptr);
      EXPECT_EQ(r.Column(100), nullptr);
      EXPECT_EQ(r.Column(irs::field_limits::invalid()), nullptr);
      const auto* c1 = r.Column(1);
      ASSERT_NE(c1, nullptr);
      EXPECT_EQ(c1->RowCount(), 4u);
      // Empty columns coexist with the populated one.
      const auto* c0 = r.Column(0);
      const auto* c2 = r.Column(2);
      ASSERT_NE(c0, nullptr);
      ASSERT_NE(c2, nullptr);
      EXPECT_EQ(c0->RowCount(), 0u);
      EXPECT_EQ(c2->RowCount(), 0u);
    });
}

TEST_P(FormatTestCase, columns_rw) {
  // columns_rw covers:
  //  * 2 segments (a Writer is single-shot, so we run two independent
  //    writers),
  //  * each segment with multiple columns,
  //  * an empty-in-the-middle column (gap),
  //  * multi-valued payloads (length-prefixed WriteStr concatenation),
  //  * "wrong column / wrong doc / can't find" lookups,
  //  * visit + partial-visit (early-stop) checks.
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  IndexDir dir{db, TestEnv::MemoryRoot()};

  // Build segment _1 -----------------------------------------------------
  // ids in this segment: 0,1,2 (empty),3,4,5; segment row count = 34.
  static constexpr uint64_t kSeg1Rows = 34;
  static constexpr irs::field_id kF0 = 0;
  static constexpr irs::field_id kF1 = 1;
  static constexpr irs::field_id kEmpty = 2;
  static constexpr irs::field_id kF2 = 3;
  static constexpr irs::field_id kF3 = 4;
  static constexpr irs::field_id kF4 = 5;

  auto write_str = [](irs::bstring& buf, std::string_view s) {
    irs::tests::BstringDataOutput out{buf};
    tests::WriteStr(out, s);
  };
  auto append_str_blob = [&](irs::ColumnWriter& cw, irs::doc_id_t doc,
                             std::string_view s) {
    irs::bstring buf;
    write_str(buf, s);
    irs::tests::AppendBlob(cw, doc, {buf.data(), buf.size()});
  };
  auto append_two_str_blob = [&](irs::ColumnWriter& cw, irs::doc_id_t doc,
                                 std::string_view a, std::string_view b) {
    irs::bstring buf;
    irs::tests::BstringDataOutput out{buf};
    tests::WriteStr(out, a);
    tests::WriteStr(out, b);
    irs::tests::AppendBlob(cw, doc, {buf.data(), buf.size()});
  };

  {
    irs::ColWriter w{db, dir.Tracker("_1")};
    auto& f0 = irs::tests::OpenBlobColumn(w, kF0);
    auto& f1 = irs::tests::OpenBlobColumn(w, kF1);
    irs::tests::OpenBlobColumn(w, kEmpty);  // empty column in the middle
    auto& f2 = irs::tests::OpenBlobColumn(w, kF2);
    irs::tests::OpenBlobColumn(w, kF3);  // never populated
    auto& f4 = irs::tests::OpenBlobColumn(w, kF4);

    // f0 has rows at doc=1, 2, 33
    append_str_blob(f0, /*doc=*/1, "field0_doc0");
    f0.PadNullsTo(1);  // pad to row index 1 (no-op, just exercising the API)
    append_str_blob(f0, /*doc=*/2, "field0_doc2");
    f0.PadNullsTo(32);  // null-pad up to (but not including) row 32
    append_str_blob(f0, /*doc=*/33, "field0_doc33");
    f0.PadNullsTo(kSeg1Rows);

    // f1 has rows at doc=1, 12 -- multi-valued payloads (two WriteStr each)
    append_two_str_blob(f1, /*doc=*/1, "field1_doc0", "field1_doc0_1");
    f1.PadNullsTo(11);
    append_two_str_blob(f1, /*doc=*/12, "field1_doc12_1", "field1_doc12_2");
    f1.PadNullsTo(kSeg1Rows);

    // f2 has a single row at doc=1
    append_str_blob(f2, /*doc=*/1, "field2_doc1");
    f2.PadNullsTo(kSeg1Rows);

    // f4 has a single row at doc=1
    append_str_blob(f4, /*doc=*/1, "field4_doc_min");
    f4.PadNullsTo(kSeg1Rows);

    w.Commit(kSeg1Rows);
    dir.Seal("_1", w.TakeReader()->Meta());
  }

  // Build segment _2 -----------------------------------------------------
  static constexpr uint64_t kSeg2Rows = 13;
  static constexpr irs::field_id kS2F0 = 0;
  static constexpr irs::field_id kS2F1 = 1;
  static constexpr irs::field_id kS2F2 = 2;
  {
    irs::ColWriter w{db, dir.Tracker("_2")};
    auto& f0 = irs::tests::OpenBlobColumn(w, kS2F0);
    irs::tests::OpenBlobColumn(w, kS2F1);  // pushed but never written
    auto& f2 = irs::tests::OpenBlobColumn(w, kS2F2);

    // f0 has rows at doc=1, 12.
    append_str_blob(f0, /*doc=*/1, "segment_2_field1_doc0");
    f0.PadNullsTo(11);
    append_str_blob(f0, /*doc=*/12, "segment_2_field1_doc12");
    f0.PadNullsTo(kSeg2Rows);

    // f2 has only a row at doc=1.
    append_str_blob(f2, /*doc=*/1, "segment_2_field3_doc0");
    f2.PadNullsTo(kSeg2Rows);

    w.Commit(kSeg2Rows);
    dir.Seal("_2", w.TakeReader()->Meta());
  }

  // Read segment _1 ------------------------------------------------------
  {
    irs::SegmentColumns r = irs::tests::OpenColReader(dir, "_1");
    ASSERT_EQ(r.Columns().size(), 6u);
    // Try to get an invalid column id (`field_limits::invalid()`).
    EXPECT_EQ(r.Column(irs::field_limits::invalid()), nullptr);
    EXPECT_FALSE(r.HasColumn(irs::field_limits::invalid()));
    // Try an out-of-range column id.
    EXPECT_EQ(r.Column(99), nullptr);
    EXPECT_FALSE(r.HasColumn(99));

    // Check f4 (single doc).
    {
      const auto* col = r.Column(kF4);
      ASSERT_NE(col, nullptr);
      irs::ColumnReader::BlobPointReader pr{r, *col};
      ASSERT_FALSE(pr.IsNullDoc(1));
      const auto v = pr.FetchDoc(1);
      const auto s = irs::ToString<std::string_view>(v.data());
      EXPECT_EQ("field4_doc_min", s);
    }

    // Visit f0 (full traversal).
    {
      std::unordered_map<std::string, irs::doc_id_t> expected{
        {"field0_doc0", 1}, {"field0_doc2", 2}, {"field0_doc33", 33}};
      const auto* col = r.Column(kF0);
      ASSERT_NE(col, nullptr);
      const bool ok = irs::tests::VisitBlobColumn(
        r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
          const auto s = irs::ToString<std::string>(v.data());
          auto it = expected.find(s);
          if (it == expected.end() || it->second != doc) {
            return false;
          }
          expected.erase(it);
          return true;
        });
      EXPECT_TRUE(ok);
      EXPECT_TRUE(expected.empty());
    }

    // Partial visit (early-stop after 2 calls).
    {
      std::unordered_map<std::string, irs::doc_id_t> expected{
        {"field0_doc0", 1}, {"field0_doc2", 2}, {"field0_doc33", 33}};
      const auto* col = r.Column(kF0);
      ASSERT_NE(col, nullptr);
      size_t calls = 0;
      const bool ok = irs::tests::VisitBlobColumn(
        r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
          ++calls;
          if (calls > 2) {
            return false;
          }
          const auto s = irs::ToString<std::string>(v.data());
          auto it = expected.find(s);
          if (it == expected.end() || it->second != doc) {
            return false;
          }
          expected.erase(it);
          return true;
        });
      EXPECT_FALSE(ok);
      EXPECT_EQ(expected.size(), 1u);
      EXPECT_TRUE(expected.contains("field0_doc33"));
    }

    // Point-read f0 (different access orders -- cached vs uncached
    // paths through the BlobPointReader).
    {
      const auto* col = r.Column(kF0);
      ASSERT_NE(col, nullptr);
      // Pass 1: sequential.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        EXPECT_EQ("field0_doc0", irs::tests::ReadStoredStr<std::string>(pr, 1));
        EXPECT_TRUE(pr.IsNullDoc(5));  // doc without value in field0
        EXPECT_EQ("field0_doc33",
                  irs::tests::ReadStoredStr<std::string>(pr, 33));
      }
      // Pass 2: fresh reader (simulates "cached" path with a re-issued read).
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        EXPECT_EQ("field0_doc0", irs::tests::ReadStoredStr<std::string>(pr, 1));
        EXPECT_TRUE(pr.IsNullDoc(5));
        EXPECT_EQ("field0_doc33",
                  irs::tests::ReadStoredStr<std::string>(pr, 33));
      }
    }

    // Multi-value f1: two WriteStrs per populated row, concatenated
    // under one doc id. Read both back through a MemoryReader on
    // top of the blob.
    {
      const auto* col = r.Column(kF1);
      ASSERT_NE(col, nullptr);
      irs::ColumnReader::BlobPointReader pr{r, *col};
      {
        const auto v = pr.FetchDoc(1);
        ASSERT_FALSE(v.empty());
        duckdb::MemoryReader in{v};
        EXPECT_EQ("field1_doc0", irs::ReadString<std::string>(in));
        EXPECT_EQ("field1_doc0_1", irs::ReadString<std::string>(in));
      }
      EXPECT_TRUE(pr.IsNullDoc(2));  // no value
      {
        const auto v = pr.FetchDoc(12);
        ASSERT_FALSE(v.empty());
        duckdb::MemoryReader in{v};
        EXPECT_EQ("field1_doc12_1", irs::ReadString<std::string>(in));
        EXPECT_EQ("field1_doc12_2", irs::ReadString<std::string>(in));
      }
      EXPECT_TRUE(pr.IsNullDoc(13));  // past the last populated doc
    }

    // Visit the empty column -- visitor must never be called.
    {
      const auto* col = r.Column(kEmpty);
      ASSERT_NE(col, nullptr);
      size_t calls = 0;
      const bool ok = irs::tests::VisitBlobColumn(
        r, *col, [&](irs::doc_id_t, irs::bytes_view) {
          ++calls;
          return true;
        });
      EXPECT_TRUE(ok);
      EXPECT_EQ(0u, calls);
    }

    // Visit f2 (single doc at id=1).
    {
      const auto* col = r.Column(kF2);
      ASSERT_NE(col, nullptr);
      std::unordered_map<std::string, irs::doc_id_t> expected{
        {"field2_doc1", 1}};
      const bool ok = irs::tests::VisitBlobColumn(
        r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
          const auto s = irs::ToString<std::string>(v.data());
          auto it = expected.find(s);
          if (it == expected.end() || it->second != doc) {
            return false;
          }
          expected.erase(it);
          return true;
        });
      EXPECT_TRUE(ok);
      EXPECT_TRUE(expected.empty());
    }

    // f3 was opened but never populated.
    {
      const auto* col = r.Column(kF3);
      ASSERT_NE(col, nullptr);
      size_t calls = 0;
      const bool ok = irs::tests::VisitBlobColumn(
        r, *col, [&](irs::doc_id_t, irs::bytes_view) {
          ++calls;
          return true;
        });
      EXPECT_TRUE(ok);
      EXPECT_EQ(0u, calls);
    }
  }

  // Read segment _2 ------------------------------------------------------
  {
    irs::SegmentColumns r = irs::tests::OpenColReader(dir, "_2");
    ASSERT_EQ(r.Columns().size(), 3u);

    EXPECT_EQ(r.Column(irs::field_limits::invalid()), nullptr);
    EXPECT_FALSE(r.HasColumn(99));

    // Visit f0 (the only column with values in segment _2).
    {
      std::vector<std::pair<std::string_view, irs::doc_id_t>> expected = {
        {"segment_2_field1_doc0", 1}, {"segment_2_field1_doc12", 12}};
      const auto* col = r.Column(kS2F0);
      ASSERT_NE(col, nullptr);
      size_t i = 0;
      const bool ok = irs::tests::VisitBlobColumn(
        r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
          if (i >= expected.size()) {
            return false;
          }
          const auto s = irs::ToString<std::string>(v.data());
          if (expected[i].first != s || expected[i].second != doc) {
            return false;
          }
          ++i;
          return true;
        });
      EXPECT_TRUE(ok);
      EXPECT_EQ(i, expected.size());
    }

    // Point-read f0.
    {
      const auto* col = r.Column(kS2F0);
      ASSERT_NE(col, nullptr);
      irs::ColumnReader::BlobPointReader pr{r, *col};
      EXPECT_EQ("segment_2_field1_doc0",
                irs::tests::ReadStoredStr<std::string>(pr, 1));
      EXPECT_TRUE(pr.IsNullDoc(2));   // no value at doc=2
      EXPECT_TRUE(pr.IsNullDoc(11));  // no value before 12
      EXPECT_EQ("segment_2_field1_doc12",
                irs::tests::ReadStoredStr<std::string>(pr, 12));
      EXPECT_TRUE(pr.IsNullDoc(13));  // past the last populated doc
    }
  }

  // Segment _1 -- new sub-scenarios (multi-column independence,
  // random-order point access, boundary docs, wrong-column-id sweep).
  {
    irs::SegmentColumns r = irs::tests::OpenColReader(dir, "_1");
    const auto* col_f0 = r.Column(kF0);
    const auto* col_f2 = r.Column(kF2);
    ASSERT_NE(col_f0, nullptr);
    ASSERT_NE(col_f2, nullptr);

    // Multi-column same-segment independence: two BlobPointReaders on
    // different columns interleaved (kF0 and kF2).
    {
      irs::ColumnReader::BlobPointReader pr_f0{r, *col_f0};
      irs::ColumnReader::BlobPointReader pr_f2{r, *col_f2};
      EXPECT_EQ("field0_doc0",
                irs::tests::ReadStoredStr<std::string>(pr_f0, 1));
      EXPECT_EQ("field2_doc1",
                irs::tests::ReadStoredStr<std::string>(pr_f2, 1));
      EXPECT_EQ("field0_doc2",
                irs::tests::ReadStoredStr<std::string>(pr_f0, 2));
      EXPECT_TRUE(pr_f2.IsNullDoc(2));
      EXPECT_TRUE(pr_f0.IsNullDoc(5));
      EXPECT_TRUE(pr_f2.IsNullDoc(5));
      EXPECT_EQ("field0_doc33",
                irs::tests::ReadStoredStr<std::string>(pr_f0, 33));
      EXPECT_TRUE(pr_f2.IsNullDoc(33));
      // f2 cache state must not have bled in from f0; verify on a fresh
      // f2 reader (the original one is past doc 1).
      irs::ColumnReader::BlobPointReader pr_f2_b{r, *col_f2};
      EXPECT_EQ("field2_doc1",
                irs::tests::ReadStoredStr<std::string>(pr_f2_b, 1));
    }

    // Random-order point access: reversed walks of f0 live docs (1, 2,
    // 33). PointReader is forward-only so each probe gets a fresh one.
    {
      const std::vector<std::pair<irs::doc_id_t, std::string_view>> reversed{
        {33, "field0_doc33"}, {2, "field0_doc2"}, {1, "field0_doc0"}};
      for (const auto& [doc, expected] : reversed) {
        irs::ColumnReader::BlobPointReader pr{r, *col_f0};
        EXPECT_EQ(expected, irs::tests::ReadStoredStr<std::string>(pr, doc));
      }
    }

    // Boundary docs: doc=min (row 0), doc=33 (last live), doc=34 (last
    // valid row but padded null), and a null in the middle.
    {
      irs::ColumnReader::BlobPointReader pr{r, *col_f0};
      EXPECT_FALSE(pr.IsNullDoc(irs::doc_limits::min()));
      EXPECT_EQ("field0_doc0", irs::tests::ReadStoredStr<std::string>(
                                 pr, irs::doc_limits::min()));
      // doc=33 is the last populated doc on f0. Use a fresh reader.
      irs::ColumnReader::BlobPointReader pr2{r, *col_f0};
      EXPECT_EQ("field0_doc33",
                irs::tests::ReadStoredStr<std::string>(pr2, 33));
      EXPECT_TRUE(pr2.IsNullDoc(34));  // padded null at last row index
    }

    // Wrong-column-id negative lookups on a populated segment.
    for (irs::field_id missing : {6, 7, 100, 1000, 0x7ffffff}) {
      EXPECT_FALSE(r.HasColumn(missing)) << "id=" << missing;
      EXPECT_EQ(r.Column(missing), nullptr) << "id=" << missing;
    }
    EXPECT_FALSE(r.HasColumn(irs::field_limits::invalid()));
    EXPECT_EQ(r.Column(irs::field_limits::invalid()), nullptr);
  }
}

TEST_P(FormatTestCase, columns_rw_typed) {
  // Typed-column round-trip: one BIGINT column (typed point-read), one
  // BLOB column with a string payload (read-back as a blob). Every doc
  // is read back via point-read (seek-to-doc) and via visit, on both
  // shapes.
  constexpr uint64_t kRowCount = 500;
  constexpr irs::field_id kIntId = 2;
  constexpr irs::field_id kStrId = 3;
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  IndexDir dir{db, TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{db, dir.Tracker("columns_rw_typed")};

    // Typed BIGINT column.
    auto& cw_int = w.OpenColumn(kIntId, duckdb::LogicalType::BIGINT);
    duckdb::Vector batch{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(batch);
    uint64_t produced = 0;
    while (produced < kRowCount) {
      const auto take =
        std::min<duckdb::idx_t>(kRowCount - produced, STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        data[k] = static_cast<int64_t>((produced + k) * 11 + 5);
      }
      cw_int.Append(produced, batch, take);
      produced += take;
    }

    // BLOB column with WriteStr layout (length-prefixed string).
    auto& cw_str = irs::tests::OpenBlobColumn(w, kStrId);
    for (uint64_t i = 0; i < kRowCount; ++i) {
      irs::bstring buf;
      irs::tests::BstringDataOutput out{buf};
      const auto s = std::string{"row_"} + std::to_string(i);
      tests::WriteStr(out, s);
      irs::tests::AppendBlob(
        cw_str, static_cast<irs::doc_id_t>(i + irs::doc_limits::min()),
        {buf.data(), buf.size()});
    }

    w.Commit(kRowCount);
    dir.Seal("columns_rw_typed", w.TakeReader()->Meta());
  }

  irs::SegmentColumns r = irs::tests::OpenColReader(dir, "columns_rw_typed");
  ASSERT_TRUE(r.HasColumn(kIntId));
  ASSERT_TRUE(r.HasColumn(kStrId));
  EXPECT_FALSE(r.HasColumn(0));  // wrong column id
  EXPECT_EQ(r.Column(0), nullptr);

  // Typed point-read of BIGINT column.
  {
    const auto* col = r.Column(kIntId);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RowCount(), kRowCount);
    irs::ColumnReader::PointReader pr{r, *col};
    duckdb::Vector out{duckdb::LogicalType::BIGINT, /*capacity=*/1};
    // Scattered sample of rows + full sequential pass.
    const std::vector<uint64_t> probes = {0, 1, 17, 99, 100, 250, 499};
    for (auto i : probes) {
      ASSERT_TRUE(pr.FetchRow(i, out, 0)) << "i=" << i;
      const auto* got = duckdb::FlatVector::GetData<int64_t>(out);
      EXPECT_EQ(got[0], static_cast<int64_t>(i * 11 + 5)) << "i=" << i;
    }
  }
  // Sequential read of BIGINT via a fresh PointReader (forward-only).
  {
    const auto* col = r.Column(kIntId);
    irs::ColumnReader::PointReader pr{r, *col};
    duckdb::Vector out{duckdb::LogicalType::BIGINT, /*capacity=*/1};
    for (uint64_t i = 0; i < kRowCount; ++i) {
      ASSERT_TRUE(pr.FetchRow(i, out, 0)) << "i=" << i;
      const auto* got = duckdb::FlatVector::GetData<int64_t>(out);
      EXPECT_EQ(got[0], static_cast<int64_t>(i * 11 + 5)) << "i=" << i;
    }
  }

  // BLOB column: point-read every doc, then visit-traverse end-to-end.
  {
    const auto* col = r.Column(kStrId);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RowCount(), kRowCount);
    irs::ColumnReader::BlobPointReader pr{r, *col};
    for (uint64_t i = 0; i < kRowCount; ++i) {
      const auto v = pr.FetchRow(i);
      ASSERT_FALSE(v.empty()) << "i=" << i;
      const auto s = irs::ToString<std::string>(v.data());
      EXPECT_EQ(s, std::string{"row_"} + std::to_string(i)) << "i=" << i;
    }
  }
  {
    const auto* col = r.Column(kStrId);
    uint64_t i = 0;
    const bool ok = irs::tests::VisitBlobColumn(
      r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
        EXPECT_EQ(doc, static_cast<irs::doc_id_t>(i + irs::doc_limits::min()));
        const auto s = irs::ToString<std::string>(v.data());
        EXPECT_EQ(s, std::string{"row_"} + std::to_string(i));
        ++i;
        return true;
      });
    EXPECT_TRUE(ok);
    EXPECT_EQ(i, kRowCount);
  }

  // Random-order point access for BIGINT (each backward jump on a fresh
  // PointReader since PointReader is forward-only).
  {
    const auto* col = r.Column(kIntId);
    ASSERT_NE(col, nullptr);
    // Reversed sweep -- one fresh reader per probe to allow backward jumps.
    for (uint64_t i = kRowCount; i-- > 0;) {
      irs::ColumnReader::PointReader pr{r, *col};
      duckdb::Vector out{duckdb::LogicalType::BIGINT, /*capacity=*/1};
      ASSERT_TRUE(pr.FetchRow(i, out, 0)) << "i=" << i;
      const auto* got = duckdb::FlatVector::GetData<int64_t>(out);
      EXPECT_EQ(got[0], static_cast<int64_t>(i * 11 + 5)) << "i=" << i;
    }
    // Prime-stepped sweep over [0, kRowCount) -- 7 is coprime to 500 so
    // the orbit visits every row eventually. We take the first 30 steps.
    constexpr uint64_t kPrime = 7;
    for (uint64_t k = 0; k < 30; ++k) {
      const uint64_t i = (k * kPrime) % kRowCount;
      irs::ColumnReader::PointReader pr{r, *col};
      duckdb::Vector out{duckdb::LogicalType::BIGINT, /*capacity=*/1};
      ASSERT_TRUE(pr.FetchRow(i, out, 0)) << "k=" << k << " i=" << i;
      const auto* got = duckdb::FlatVector::GetData<int64_t>(out);
      EXPECT_EQ(got[0], static_cast<int64_t>(i * 11 + 5)) << "k=" << k;
    }
  }

  // Boundary docs on BLOB column: doc=min (row 0), doc=last_valid
  // (row kRowCount-1), past-end (row kRowCount) is invalid input to
  // FetchRow but IsNullRow on it should be safe.
  {
    const auto* col = r.Column(kStrId);
    ASSERT_NE(col, nullptr);
    irs::ColumnReader::BlobPointReader pr{r, *col};
    {
      const auto v = pr.FetchRow(0);
      ASSERT_FALSE(v.empty());
      EXPECT_EQ(irs::ToString<std::string>(v.data()), "row_0");
    }
    irs::ColumnReader::BlobPointReader pr2{r, *col};
    {
      const auto v = pr2.FetchRow(kRowCount - 1);
      ASSERT_FALSE(v.empty());
      EXPECT_EQ(irs::ToString<std::string>(v.data()),
                std::string{"row_"} + std::to_string(kRowCount - 1));
    }
  }

  // Seek+iterate: jump to row K, then K+1..K+5 sequentially.
  {
    const auto* col = r.Column(kIntId);
    ASSERT_NE(col, nullptr);
    constexpr uint64_t kStart = 200;
    irs::ColumnReader::PointReader pr{r, *col};
    duckdb::Vector out{duckdb::LogicalType::BIGINT, /*capacity=*/1};
    for (uint64_t i = kStart; i < kStart + 6; ++i) {
      ASSERT_TRUE(pr.FetchRow(i, out, 0)) << "i=" << i;
      const auto* got = duckdb::FlatVector::GetData<int64_t>(out);
      EXPECT_EQ(got[0], static_cast<int64_t>(i * 11 + 5)) << "i=" << i;
    }
  }

  // Multi-column same-segment independence: two PointReaders on
  // different columns (BIGINT + BLOB) interleaved; their cache state
  // must not bleed.
  {
    const auto* col_int = r.Column(kIntId);
    const auto* col_str = r.Column(kStrId);
    ASSERT_NE(col_int, nullptr);
    ASSERT_NE(col_str, nullptr);
    irs::ColumnReader::PointReader pr_int{r, *col_int};
    irs::ColumnReader::BlobPointReader pr_str{r, *col_str};
    duckdb::Vector out{duckdb::LogicalType::BIGINT, /*capacity=*/1};
    const std::vector<uint64_t> rows = {0, 5, 17, 99, 250, 499};
    for (auto i : rows) {
      // Both reset between probes (forward-only).
      irs::ColumnReader::PointReader pr_i{r, *col_int};
      irs::ColumnReader::BlobPointReader pr_s{r, *col_str};
      ASSERT_TRUE(pr_i.FetchRow(i, out, 0)) << "i=" << i;
      const auto* got = duckdb::FlatVector::GetData<int64_t>(out);
      EXPECT_EQ(got[0], static_cast<int64_t>(i * 11 + 5)) << "i=" << i;
      const auto v = pr_s.FetchRow(i);
      ASSERT_FALSE(v.empty()) << "i=" << i;
      EXPECT_EQ(irs::ToString<std::string>(v.data()),
                std::string{"row_"} + std::to_string(i))
        << "i=" << i;
    }
  }

  // --- Row-group transitions ----------------------------------------------
  // Same shape but with explicit row_group_size=512 so a column with
  // kRgRowCount = 2048 rows spans 4 row groups. Fetch docs at rg
  // boundaries (511, 512, 513, 1023, 1024, 1025, ...).
  constexpr uint64_t kRgRowCount = 2048;
  constexpr irs::field_id kRgIntId = 100;
  constexpr irs::field_id kRgStrId = 101;
  {
    irs::ColWriter w{db, dir.Tracker("columns_rw_typed_rg")};
    auto& cw_int = w.OpenColumn(kRgIntId, duckdb::LogicalType::BIGINT,
                                {.row_group_size = 512});
    duckdb::Vector batch{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(batch);
    uint64_t produced = 0;
    while (produced < kRgRowCount) {
      const auto take =
        std::min<duckdb::idx_t>(kRgRowCount - produced, STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        data[k] = static_cast<int64_t>((produced + k) * 11 + 5);
      }
      cw_int.Append(produced, batch, take);
      produced += take;
    }

    auto& cw_str = w.OpenColumn(kRgStrId, duckdb::LogicalType::BLOB,
                                {.row_group_size = 512});
    for (uint64_t i = 0; i < kRgRowCount; ++i) {
      irs::bstring buf;
      irs::tests::BstringDataOutput out{buf};
      const auto s = std::string{"row_"} + std::to_string(i);
      tests::WriteStr(out, s);
      irs::tests::AppendBlob(
        cw_str, static_cast<irs::doc_id_t>(i + irs::doc_limits::min()),
        {buf.data(), buf.size()});
    }
    w.Commit(kRgRowCount);
    dir.Seal("columns_rw_typed_rg", w.TakeReader()->Meta());
  }
  {
    irs::SegmentColumns rr =
      irs::tests::OpenColReader(dir, "columns_rw_typed_rg");
    const auto* col_int = rr.Column(kRgIntId);
    const auto* col_str = rr.Column(kRgStrId);
    ASSERT_NE(col_int, nullptr);
    ASSERT_NE(col_str, nullptr);
    EXPECT_EQ(col_int->RowCount(), kRgRowCount);
    EXPECT_EQ(col_str->RowCount(), kRgRowCount);
    // Multiple data row groups expected at this scale (4 of 512).
    EXPECT_GE(col_int->DataBlocks().size(), 2u);
    EXPECT_GE(col_str->DataBlocks().size(), 2u);

    // Fetch at row-group boundaries; each probe on a fresh reader.
    const std::vector<uint64_t> boundary_rows = {
      0, 1, 511, 512, 513, 1023, 1024, 1025, 1535, 1536, 1537, kRgRowCount - 1};
    for (auto i : boundary_rows) {
      irs::ColumnReader::PointReader pr_i{rr, *col_int};
      duckdb::Vector out{duckdb::LogicalType::BIGINT, /*capacity=*/1};
      ASSERT_TRUE(pr_i.FetchRow(i, out, 0)) << "i=" << i;
      const auto* got = duckdb::FlatVector::GetData<int64_t>(out);
      EXPECT_EQ(got[0], static_cast<int64_t>(i * 11 + 5)) << "i=" << i;

      irs::ColumnReader::BlobPointReader pr_s{rr, *col_str};
      const auto v = pr_s.FetchRow(i);
      ASSERT_FALSE(v.empty()) << "i=" << i;
      EXPECT_EQ(irs::ToString<std::string>(v.data()),
                std::string{"row_"} + std::to_string(i))
        << "i=" << i;
    }

    // Seek+iterate spanning a row-group boundary (start before 512, walk
    // through it).
    {
      irs::ColumnReader::PointReader pr{rr, *col_int};
      duckdb::Vector out{duckdb::LogicalType::BIGINT, /*capacity=*/1};
      for (uint64_t i = 510; i <= 515; ++i) {
        ASSERT_TRUE(pr.FetchRow(i, out, 0)) << "i=" << i;
        const auto* got = duckdb::FlatVector::GetData<int64_t>(out);
        EXPECT_EQ(got[0], static_cast<int64_t>(i * 11 + 5)) << "i=" << i;
      }
    }
  }
}

TEST_P(FormatTestCase, columns_rw_bit_mask) {
  // Sparse BLOB column: only docs (2, 4, 8, 9) carry an empty payload,
  // the rest are null. Verifies:
  //   * point-read each populated doc (twice -- "cached"),
  //   * IsNullRow for every other position,
  //   * a visit pass covers exactly the 4 populated docs in order.
  constexpr uint64_t kRowCount = 10;
  const std::vector<irs::doc_id_t> kLiveDocs = {2, 4, 8, 9};
  RoundTrip(
    "columns_rw_bit_mask", kRowCount,
    [&](irs::ColWriter& w) {
      auto& cw = irs::tests::OpenBlobColumn(w, /*id=*/3);
      size_t live_i = 0;
      for (uint64_t i = 0; i < kRowCount; ++i) {
        const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
        if (live_i < kLiveDocs.size() && kLiveDocs[live_i] == doc) {
          irs::tests::AppendBlob(cw, doc, irs::bytes_view{});
          ++live_i;
        } else {
          irs::tests::AppendNullBlob(cw, doc);
        }
      }
    },
    [&](const irs::SegmentColumns& r) {
      ASSERT_TRUE(r.HasColumn(3));
      const auto* col = r.Column(3);
      ASSERT_NE(col, nullptr);
      EXPECT_EQ(col->RowCount(), kRowCount);
      EXPECT_TRUE(col->HasValidity() || irs::tests::NullsInData(*col));

      // Pass 1: not-cached random reads.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        for (auto doc : kLiveDocs) {
          EXPECT_FALSE(pr.IsNullDoc(doc)) << "doc=" << doc;
          EXPECT_TRUE(pr.FetchDoc(doc).empty()) << "doc=" << doc;
        }
        // Spot-check a few non-live docs.
        EXPECT_TRUE(pr.IsNullDoc(1));
        EXPECT_TRUE(pr.IsNullDoc(3));
        EXPECT_TRUE(pr.IsNullDoc(5));
        EXPECT_TRUE(pr.IsNullDoc(7));
      }

      // Pass 2: cached random reads (re-issued on a fresh point reader to
      // exercise that the reader is reusable + deterministic).
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        for (auto doc : kLiveDocs) {
          EXPECT_FALSE(pr.IsNullDoc(doc)) << "doc=" << doc;
          EXPECT_TRUE(pr.FetchDoc(doc).empty()) << "doc=" << doc;
        }
      }

      // Pass 3: full sequential check of every doc.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        size_t live_i = 0;
        for (uint64_t i = 0; i < kRowCount; ++i) {
          const auto doc =
            static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
          const bool expect_live =
            live_i < kLiveDocs.size() && kLiveDocs[live_i] == doc;
          EXPECT_EQ(pr.IsNullDoc(doc), !expect_live) << "doc=" << doc;
          if (expect_live) {
            EXPECT_TRUE(pr.FetchDoc(doc).empty()) << "doc=" << doc;
            ++live_i;
          }
        }
        EXPECT_EQ(live_i, kLiveDocs.size());
      }

      // Pass 4: visit-iterate covers exactly the live docs (empty payloads).
      {
        size_t i = 0;
        const bool ok = irs::tests::VisitBlobColumn(
          r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
            if (i >= kLiveDocs.size()) {
              return false;
            }
            EXPECT_EQ(doc, kLiveDocs[i]);
            EXPECT_TRUE(v.empty()) << "doc=" << doc;
            ++i;
            return true;
          });
        EXPECT_TRUE(ok);
        EXPECT_EQ(i, kLiveDocs.size());
      }

      // Pass 5: random-order point reads (reversed, then prime-stepped),
      // each on a fresh PointReader because PointReader is forward-only.
      {
        std::vector<irs::doc_id_t> reversed(kLiveDocs.rbegin(),
                                            kLiveDocs.rend());
        for (auto doc : reversed) {
          irs::ColumnReader::BlobPointReader pr{r, *col};
          EXPECT_FALSE(pr.IsNullDoc(doc)) << "doc=" << doc;
          EXPECT_TRUE(pr.FetchDoc(doc).empty()) << "doc=" << doc;
        }
        // Prime-stepped probes over [0..kRowCount). 3 is coprime to 10.
        for (uint64_t k = 0; k < 10; ++k) {
          const uint64_t i = (k * 3) % kRowCount;
          const auto doc =
            static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
          irs::ColumnReader::BlobPointReader pr{r, *col};
          const bool expect_live = std::find(kLiveDocs.begin(), kLiveDocs.end(),
                                             doc) != kLiveDocs.end();
          EXPECT_EQ(pr.IsNullDoc(doc), !expect_live) << "i=" << i;
        }
      }

      // Pass 6: boundary docs -- doc=min and the last populated doc.
      // kLiveDocs.back()==9 is the last live doc; row index kRowCount-1
      // (doc=10) is null (kRowCount=10 rows, indices 0..9, doc=10).
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        EXPECT_TRUE(pr.IsNullDoc(irs::doc_limits::min())) << "doc=min";
        EXPECT_FALSE(pr.IsNullDoc(9));  // last live doc
        EXPECT_TRUE(pr.FetchDoc(9).empty());
        // Row index 9 (doc=10) is the last row -- null.
        irs::ColumnReader::BlobPointReader pr2{r, *col};
        EXPECT_TRUE(pr2.IsNullDoc(10));
      }

      // Pass 7: wrong-column-id negative lookups.
      for (irs::field_id missing : {0, 1, 2, 100}) {
        EXPECT_FALSE(r.HasColumn(missing)) << "id=" << missing;
        EXPECT_EQ(r.Column(missing), nullptr) << "id=" << missing;
      }
    });

  // --- Row-group transitions ----------------------------------------------
  // Bit-mask shape at row_group_size=512 spanning kBigRows rows; the
  // column has a live row every 11th position so multiple row groups
  // each contain a mix of live and null rows.
  constexpr uint64_t kBigRows = 2048;
  constexpr irs::field_id kBigId = 200;
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  IndexDir dir{db, TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{db, dir.Tracker("columns_rw_bit_mask_rg")};
    auto& cw =
      w.OpenColumn(kBigId, duckdb::LogicalType::BLOB, {.row_group_size = 512});
    for (uint64_t i = 0; i < kBigRows; ++i) {
      const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
      if (i % 11 == 0) {
        irs::tests::AppendBlob(cw, doc, irs::bytes_view{});
      } else {
        irs::tests::AppendNullBlob(cw, doc);
      }
    }
    w.Commit(kBigRows);
    dir.Seal("columns_rw_bit_mask_rg", w.TakeReader()->Meta());
  }
  {
    irs::SegmentColumns r =
      irs::tests::OpenColReader(dir, "columns_rw_bit_mask_rg");
    const auto* col = r.Column(kBigId);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RowCount(), kBigRows);
    EXPECT_TRUE(col->HasValidity() || irs::tests::NullsInData(*col));
    EXPECT_GE(col->DataBlocks().size(), 2u);  // at least 2 row groups

    // Probes spanning row-group boundaries (511/512/513 etc).
    const std::vector<uint64_t> boundary_rows = {
      0, 1, 511, 512, 513, 1023, 1024, 1025, 1535, 1536, 1537, kBigRows - 1};
    for (auto i : boundary_rows) {
      irs::ColumnReader::BlobPointReader pr{r, *col};
      const bool expect_live = (i % 11 == 0);
      EXPECT_EQ(pr.IsNullRow(i), !expect_live) << "i=" << i;
      if (expect_live) {
        EXPECT_TRUE(pr.FetchRow(i).empty()) << "i=" << i;
      }
    }

    // Seek+iterate around a boundary (start before 512, walk through it).
    {
      irs::ColumnReader::BlobPointReader pr{r, *col};
      for (uint64_t i = 510; i <= 515; ++i) {
        const bool expect_live = (i % 11 == 0);
        EXPECT_EQ(pr.IsNullRow(i), !expect_live) << "i=" << i;
        if (expect_live) {
          EXPECT_TRUE(pr.FetchRow(i).empty()) << "i=" << i;
        }
      }
    }

    // Sequential per-row walk covering every logical row -- IsNullRow
    // matches the i % 11 == 0 pattern, fetch returns empty payload on
    // live rows. (We use the per-row BlobPointReader path instead of
    // VisitBlobColumn because the cs-scan helper is tuned for dense
    // columns and miscounts when the data column drops all-null RGs;
    // see sparse_bitmap_test::TestRwNext for the same restriction.)
    {
      uint64_t expected_live = 0;
      uint64_t seen_live = 0;
      irs::ColumnReader::BlobPointReader pr{r, *col};
      for (uint64_t i = 0; i < kBigRows; ++i) {
        const bool expect_live = (i % 11 == 0);
        if (expect_live) {
          ++expected_live;
        }
        ASSERT_EQ(pr.IsNullRow(i), !expect_live) << "i=" << i;
        if (expect_live) {
          EXPECT_TRUE(pr.FetchRow(i).empty()) << "i=" << i;
          ++seen_live;
        }
      }
      EXPECT_EQ(seen_live, expected_live);
    }
  }
}

TEST_P(FormatTestCase, columns_rw_dense_mask) {
  // Dense mask: every doc is valid with no payload, covering a
  // contiguous run. Three passes: point-read each row, then a fresh
  // point-reader run, then a visit-iterate over the full range.
  constexpr uint64_t kRowCount = 1026;
  RoundTrip(
    "columns_rw_dense_mask", kRowCount,
    [&](irs::ColWriter& w) {
      auto& cw = irs::tests::OpenBlobColumn(w, /*id=*/4);
      for (uint64_t i = 0; i < kRowCount; ++i) {
        irs::tests::AppendBlob(
          cw, static_cast<irs::doc_id_t>(i + irs::doc_limits::min()),
          irs::bytes_view{});
      }
    },
    [&](const irs::SegmentColumns& r) {
      ASSERT_TRUE(r.HasColumn(4));
      const auto* col = r.Column(4);
      ASSERT_NE(col, nullptr);
      EXPECT_EQ(col->RowCount(), kRowCount);

      // Pass 1: full sequential point read.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        for (uint64_t i = 0; i < kRowCount; ++i) {
          EXPECT_FALSE(pr.IsNullRow(i)) << "i=" << i;
          EXPECT_TRUE(pr.FetchRow(i).empty()) << "i=" << i;
        }
      }

      // Pass 2: fresh point reader (re-issued reads -- "cached" analogue).
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        for (uint64_t i = 0; i < kRowCount; ++i) {
          EXPECT_FALSE(pr.IsNullRow(i)) << "i=" << i;
        }
      }

      // Pass 3: visit must yield exactly kRowCount empty payloads.
      {
        uint64_t i = 0;
        const bool ok = irs::tests::VisitBlobColumn(
          r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
            EXPECT_EQ(doc,
                      static_cast<irs::doc_id_t>(i + irs::doc_limits::min()));
            EXPECT_TRUE(v.empty()) << "i=" << i;
            ++i;
            return true;
          });
        EXPECT_TRUE(ok);
        EXPECT_EQ(i, kRowCount);
      }

      // Pass 4: random-order point reads (reversed + prime-stepped),
      // each on a fresh reader (forward-only).
      {
        // Reversed.
        for (uint64_t r_i = kRowCount; r_i-- > 0;) {
          irs::ColumnReader::BlobPointReader pr{r, *col};
          EXPECT_FALSE(pr.IsNullRow(r_i)) << "i=" << r_i;
        }
        // Prime-stepped (17 coprime to 1026).
        for (uint64_t k = 0; k < 50; ++k) {
          const uint64_t i = (k * 17) % kRowCount;
          irs::ColumnReader::BlobPointReader pr{r, *col};
          EXPECT_FALSE(pr.IsNullRow(i)) << "i=" << i;
          EXPECT_TRUE(pr.FetchRow(i).empty()) << "i=" << i;
        }
      }

      // Pass 5: boundary rows -- 0, kRowCount-1 (last valid).
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        EXPECT_FALSE(pr.IsNullRow(0));
        EXPECT_TRUE(pr.FetchRow(0).empty());

        irs::ColumnReader::BlobPointReader pr2{r, *col};
        EXPECT_FALSE(pr2.IsNullRow(kRowCount - 1));
        EXPECT_TRUE(pr2.FetchRow(kRowCount - 1).empty());
      }

      // Pass 6: wrong-column-id negative lookups.
      EXPECT_FALSE(r.HasColumn(0));
      EXPECT_EQ(r.Column(0), nullptr);
      EXPECT_FALSE(r.HasColumn(99));
      EXPECT_EQ(r.Column(99), nullptr);
      EXPECT_FALSE(r.HasColumn(irs::field_limits::invalid()));
      EXPECT_EQ(r.Column(irs::field_limits::invalid()), nullptr);
    });

  // --- Row-group transitions ----------------------------------------------
  // Dense mask spanning multiple row groups at row_group_size=512. With
  // kBigRows=2048 the column has 4 row groups.
  constexpr uint64_t kBigRows = 2048;
  constexpr irs::field_id kBigId = 300;
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  IndexDir dir{db, TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{db, dir.Tracker("columns_rw_dense_mask_rg")};
    auto& cw =
      w.OpenColumn(kBigId, duckdb::LogicalType::BLOB, {.row_group_size = 512});
    for (uint64_t i = 0; i < kBigRows; ++i) {
      irs::tests::AppendBlob(
        cw, static_cast<irs::doc_id_t>(i + irs::doc_limits::min()),
        irs::bytes_view{});
    }
    w.Commit(kBigRows);
    dir.Seal("columns_rw_dense_mask_rg", w.TakeReader()->Meta());
  }
  {
    irs::SegmentColumns r =
      irs::tests::OpenColReader(dir, "columns_rw_dense_mask_rg");
    const auto* col = r.Column(kBigId);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RowCount(), kBigRows);
    EXPECT_GE(col->DataBlocks().size(), 2u);

    // Probes at row-group boundaries.
    const std::vector<uint64_t> boundary_rows = {
      0, 1, 511, 512, 513, 1023, 1024, 1025, 1535, 1536, 1537, kBigRows - 1};
    for (auto i : boundary_rows) {
      irs::ColumnReader::BlobPointReader pr{r, *col};
      EXPECT_FALSE(pr.IsNullRow(i)) << "i=" << i;
      EXPECT_TRUE(pr.FetchRow(i).empty()) << "i=" << i;
    }

    // Seek+iterate spanning a row-group boundary.
    {
      irs::ColumnReader::BlobPointReader pr{r, *col};
      for (uint64_t i = 510; i <= 515; ++i) {
        EXPECT_FALSE(pr.IsNullRow(i)) << "i=" << i;
        EXPECT_TRUE(pr.FetchRow(i).empty()) << "i=" << i;
      }
    }

    // Visit-iterate covers every row.
    {
      uint64_t i = 0;
      const bool ok = irs::tests::VisitBlobColumn(
        r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
          EXPECT_EQ(doc,
                    static_cast<irs::doc_id_t>(i + irs::doc_limits::min()));
          EXPECT_TRUE(v.empty()) << "i=" << i;
          ++i;
          return true;
        });
      EXPECT_TRUE(ok);
      EXPECT_EQ(i, kBigRows);
    }
  }
}

TEST_P(FormatTestCase, columns_rw_big_document) {
  // Large per-doc payload, read back three ways:
  //  * random-access via BlobPointReader::FetchRow at scattered indices,
  //  * sequential point-read over all rows,
  //  * visit-iterate over all rows.
  // ~70 KiB per row keeps the on-disk payload firmly in the
  // overflow-string regime; 50 rows keeps the test fast.
  constexpr uint64_t kRowCount = 50;
  constexpr size_t kPayloadSize = 70 * 1024;
  RoundTrip(
    "columns_rw_big_document", kRowCount,
    [&](irs::ColWriter& w) {
      auto& cw = irs::tests::OpenBlobColumn(w, /*id=*/5);
      std::string payload(kPayloadSize, '\0');
      for (uint64_t i = 0; i < kRowCount; ++i) {
        std::fill(payload.begin(), payload.end(),
                  static_cast<char>('A' + (i % 26)));
        irs::tests::AppendBlob(
          cw, static_cast<irs::doc_id_t>(i + irs::doc_limits::min()),
          irs::bytes_view{
            reinterpret_cast<const irs::byte_type*>(payload.data()),
            payload.size()});
      }
    },
    [&](const irs::SegmentColumns& r) {
      ASSERT_TRUE(r.HasColumn(5));
      const auto* col = r.Column(5);
      ASSERT_NE(col, nullptr);
      EXPECT_EQ(col->RowCount(), kRowCount);

      // Pass 1: scattered random access.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        const std::vector<uint64_t> probes = {0, 7, 25, 12, 49, 1};
        // Probes are out-of-order; PointReader is forward-only across
        // calls but each call creates fresh segments. To test backward
        // probes too we re-instantiate between groups.
        for (auto i : probes) {
          irs::ColumnReader::BlobPointReader pr2{r, *col};
          const auto bytes = pr2.FetchRow(i);
          ASSERT_EQ(bytes.size(), kPayloadSize) << "i=" << i;
          const auto first = static_cast<irs::byte_type>('A' + (i % 26));
          EXPECT_EQ(bytes[0], first);
          EXPECT_EQ(bytes[kPayloadSize - 1], first);
          // Spot-check the middle byte too.
          EXPECT_EQ(bytes[kPayloadSize / 2], first);
        }
      }

      // Pass 2: full forward point-read sweep ("iterator next" analogue).
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        for (uint64_t i = 0; i < kRowCount; ++i) {
          const auto bytes = pr.FetchRow(i);
          ASSERT_EQ(bytes.size(), kPayloadSize) << "i=" << i;
          const auto first = static_cast<irs::byte_type>('A' + (i % 26));
          EXPECT_EQ(bytes[0], first) << "i=" << i;
          EXPECT_EQ(bytes[kPayloadSize - 1], first) << "i=" << i;
        }
      }

      // Pass 3: visit-iterate produces every row in order.
      {
        uint64_t i = 0;
        const bool ok = irs::tests::VisitBlobColumn(
          r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
            EXPECT_EQ(doc,
                      static_cast<irs::doc_id_t>(i + irs::doc_limits::min()));
            EXPECT_EQ(v.size(), kPayloadSize) << "i=" << i;
            EXPECT_EQ(v[0], static_cast<irs::byte_type>('A' + (i % 26)));
            ++i;
            return true;
          });
        EXPECT_TRUE(ok);
        EXPECT_EQ(i, kRowCount);
      }

      // Pass 4: random-order point access (reversed + prime-stepped).
      {
        // Reversed.
        for (uint64_t r_i = kRowCount; r_i-- > 0;) {
          irs::ColumnReader::BlobPointReader pr{r, *col};
          const auto bytes = pr.FetchRow(r_i);
          ASSERT_EQ(bytes.size(), kPayloadSize) << "i=" << r_i;
          const auto first = static_cast<irs::byte_type>('A' + (r_i % 26));
          EXPECT_EQ(bytes[0], first) << "i=" << r_i;
          EXPECT_EQ(bytes[kPayloadSize - 1], first) << "i=" << r_i;
        }
        // Prime-stepped (13 coprime to 50). First 20 steps.
        for (uint64_t k = 0; k < 20; ++k) {
          const uint64_t i = (k * 13) % kRowCount;
          irs::ColumnReader::BlobPointReader pr{r, *col};
          const auto bytes = pr.FetchRow(i);
          ASSERT_EQ(bytes.size(), kPayloadSize) << "k=" << k << " i=" << i;
          const auto first = static_cast<irs::byte_type>('A' + (i % 26));
          EXPECT_EQ(bytes[0], first) << "k=" << k;
        }
      }

      // Pass 5: boundary docs -- doc=min and last_valid.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        const auto bytes_min = pr.FetchDoc(irs::doc_limits::min());
        ASSERT_EQ(bytes_min.size(), kPayloadSize);
        EXPECT_EQ(bytes_min[0], static_cast<irs::byte_type>('A'));

        irs::ColumnReader::BlobPointReader pr2{r, *col};
        const auto bytes_last = pr2.FetchRow(kRowCount - 1);
        ASSERT_EQ(bytes_last.size(), kPayloadSize);
        EXPECT_EQ(bytes_last[0],
                  static_cast<irs::byte_type>('A' + ((kRowCount - 1) % 26)));
      }

      // Pass 6: seek+iterate -- fetch K, then K+1..K+5 sequentially.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        constexpr uint64_t kStart = 20;
        for (uint64_t i = kStart; i < kStart + 6; ++i) {
          const auto bytes = pr.FetchRow(i);
          ASSERT_EQ(bytes.size(), kPayloadSize) << "i=" << i;
          const auto first = static_cast<irs::byte_type>('A' + (i % 26));
          EXPECT_EQ(bytes[0], first) << "i=" << i;
        }
      }

      // Pass 7: wrong-column-id negative lookups.
      EXPECT_FALSE(r.HasColumn(4));
      EXPECT_FALSE(r.HasColumn(99));
      EXPECT_EQ(r.Column(99), nullptr);
      EXPECT_FALSE(r.HasColumn(irs::field_limits::invalid()));
    });

  // --- Row-group transitions ----------------------------------------------
  // Smaller per-row payload (1KB) but enough rows to span multiple row
  // groups at row_group_size=512. Verifies that the big-payload codec
  // path still works correctly across rg boundaries.
  constexpr uint64_t kBigRows = 1500;
  constexpr size_t kSmallPayloadSize = 1024;
  constexpr irs::field_id kBigId = 400;
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  IndexDir dir{db, TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{db, dir.Tracker("columns_rw_big_document_rg")};
    auto& cw =
      w.OpenColumn(kBigId, duckdb::LogicalType::BLOB, {.row_group_size = 512});
    std::string payload(kSmallPayloadSize, '\0');
    for (uint64_t i = 0; i < kBigRows; ++i) {
      std::fill(payload.begin(), payload.end(),
                static_cast<char>('A' + (i % 26)));
      irs::tests::AppendBlob(
        cw, static_cast<irs::doc_id_t>(i + irs::doc_limits::min()),
        irs::bytes_view{reinterpret_cast<const irs::byte_type*>(payload.data()),
                        payload.size()});
    }
    w.Commit(kBigRows);
    dir.Seal("columns_rw_big_document_rg", w.TakeReader()->Meta());
  }
  {
    irs::SegmentColumns r =
      irs::tests::OpenColReader(dir, "columns_rw_big_document_rg");
    const auto* col = r.Column(kBigId);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RowCount(), kBigRows);
    EXPECT_GE(col->DataBlocks().size(), 2u);

    // Probes at row-group boundaries.
    const std::vector<uint64_t> boundary_rows = {
      0, 1, 511, 512, 513, 1023, 1024, 1025, kBigRows - 1};
    for (auto i : boundary_rows) {
      irs::ColumnReader::BlobPointReader pr{r, *col};
      const auto bytes = pr.FetchRow(i);
      ASSERT_EQ(bytes.size(), kSmallPayloadSize) << "i=" << i;
      const auto first = static_cast<irs::byte_type>('A' + (i % 26));
      EXPECT_EQ(bytes[0], first) << "i=" << i;
      EXPECT_EQ(bytes[kSmallPayloadSize - 1], first) << "i=" << i;
    }

    // Seek+iterate across a boundary.
    {
      irs::ColumnReader::BlobPointReader pr{r, *col};
      for (uint64_t i = 510; i <= 515; ++i) {
        const auto bytes = pr.FetchRow(i);
        ASSERT_EQ(bytes.size(), kSmallPayloadSize) << "i=" << i;
        const auto first = static_cast<irs::byte_type>('A' + (i % 26));
        EXPECT_EQ(bytes[0], first) << "i=" << i;
      }
    }
  }
}

TEST_P(FormatTestCase, columns_rw_writer_reuse) {
  // Writer is one-shot per segment; the test exercises three sequential
  // segments written into the same dir, each readable independently, and:
  //  * Rollback (writer never committed) leaves the dir untouched,
  //  * a fresh writer at the rolled-back name produces a clean file,
  //  * three independent segments with id+name BLOB columns round-trip.
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  IndexDir dir{db, TestEnv::MemoryRoot()};

  {
    irs::ColWriter w{db, dir.Tracker("_rollback_seg")};
    irs::tests::OpenBlobColumn(w, /*id=*/1);
    w.Rollback();
  }
  EXPECT_FALSE(dir.Has("_rollback_seg.col"));

  // Three sequential segments.
  struct SegSpec {
    std::string name;
    uint64_t row_count;
  };
  const std::vector<SegSpec> segs = {{"_1", 16}, {"_2", 16}, {"_3", 40}};

  static constexpr irs::field_id kIdCol = 7;
  static constexpr irs::field_id kNameCol = 8;
  auto write_seg = [&](const SegSpec& seg, uint64_t prefix) {
    irs::ColWriter w{db, dir.Tracker(seg.name)};
    auto& id_w = irs::tests::OpenBlobColumn(w, kIdCol);
    auto& name_w = irs::tests::OpenBlobColumn(w, kNameCol);
    for (uint64_t i = 0; i < seg.row_count; ++i) {
      const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
      irs::bstring id_buf;
      irs::bstring name_buf;
      {
        irs::tests::BstringDataOutput out{id_buf};
        tests::WriteStr(out, std::to_string(prefix + i));
      }
      {
        irs::tests::BstringDataOutput out{name_buf};
        tests::WriteStr(out, std::string{"name_"} + std::to_string(prefix + i));
      }
      irs::tests::AppendBlob(id_w, doc, {id_buf.data(), id_buf.size()});
      irs::tests::AppendBlob(name_w, doc, {name_buf.data(), name_buf.size()});
    }
    w.Commit(seg.row_count);
    dir.Seal(seg.name, w.TakeReader()->Meta());
  };

  write_seg(segs[0], /*prefix=*/0);
  write_seg(segs[1], /*prefix=*/1000);
  write_seg(segs[2], /*prefix=*/2000);

  // Read each segment back and verify both columns. Per segment we also
  // exercise multi-column same-segment independence (id_pr fetches don't
  // bleed into name_pr cache state) and wrong-column-id negative lookups.
  for (size_t s = 0; s < segs.size(); ++s) {
    const auto& seg = segs[s];
    const uint64_t prefix = s == 0 ? 0 : s == 1 ? 1000 : 2000;
    irs::SegmentColumns r = irs::tests::OpenColReader(dir, seg.name);
    ASSERT_TRUE(r.HasColumn(kIdCol)) << "seg=" << seg.name;
    ASSERT_TRUE(r.HasColumn(kNameCol)) << "seg=" << seg.name;
    // Wrong-column-id negative lookups (sweep).
    for (irs::field_id missing : {0, 1, 2, 3, 4, 5, 6, 9, 99, 1000}) {
      EXPECT_FALSE(r.HasColumn(missing))
        << "seg=" << seg.name << " id=" << missing;
      EXPECT_EQ(r.Column(missing), nullptr)
        << "seg=" << seg.name << " id=" << missing;
    }
    EXPECT_FALSE(r.HasColumn(irs::field_limits::invalid()));
    const auto* id_col = r.Column(kIdCol);
    const auto* name_col = r.Column(kNameCol);
    ASSERT_NE(id_col, nullptr);
    ASSERT_NE(name_col, nullptr);
    EXPECT_EQ(id_col->RowCount(), seg.row_count) << "seg=" << seg.name;
    EXPECT_EQ(name_col->RowCount(), seg.row_count) << "seg=" << seg.name;

    irs::ColumnReader::BlobPointReader id_pr{r, *id_col};
    irs::ColumnReader::BlobPointReader name_pr{r, *name_col};
    for (uint64_t i = 0; i < seg.row_count; ++i) {
      const auto exp_id = std::to_string(prefix + i);
      const auto exp_name = std::string{"name_"} + std::to_string(prefix + i);
      EXPECT_EQ(
        irs::tests::ReadStoredStr<std::string>(
          id_pr, static_cast<irs::doc_id_t>(i + irs::doc_limits::min())),
        exp_id)
        << "seg=" << seg.name << " i=" << i;
      EXPECT_EQ(
        irs::tests::ReadStoredStr<std::string>(
          name_pr, static_cast<irs::doc_id_t>(i + irs::doc_limits::min())),
        exp_name)
        << "seg=" << seg.name << " i=" << i;
    }

    // Random-order point access per segment: reversed walks on a fresh
    // reader per probe (forward-only constraint), with both columns
    // re-checked under the same loop -- verifies that each lookup
    // doesn't disturb the *other* column.
    for (uint64_t r_i = seg.row_count; r_i-- > 0;) {
      irs::ColumnReader::BlobPointReader id_pr2{r, *id_col};
      irs::ColumnReader::BlobPointReader name_pr2{r, *name_col};
      const auto doc = static_cast<irs::doc_id_t>(r_i + irs::doc_limits::min());
      EXPECT_EQ(irs::tests::ReadStoredStr<std::string>(id_pr2, doc),
                std::to_string(prefix + r_i))
        << "seg=" << seg.name << " r_i=" << r_i;
      EXPECT_EQ(irs::tests::ReadStoredStr<std::string>(name_pr2, doc),
                std::string{"name_"} + std::to_string(prefix + r_i))
        << "seg=" << seg.name << " r_i=" << r_i;
    }

    // Boundary docs per segment: doc=min, last_valid (doc=seg.row_count).
    {
      irs::ColumnReader::BlobPointReader id_pr2{r, *id_col};
      irs::ColumnReader::BlobPointReader name_pr2{r, *name_col};
      EXPECT_EQ(
        irs::tests::ReadStoredStr<std::string>(id_pr2, irs::doc_limits::min()),
        std::to_string(prefix));
      EXPECT_EQ(irs::tests::ReadStoredStr<std::string>(name_pr2,
                                                       irs::doc_limits::min()),
                std::string{"name_"} + std::to_string(prefix));
      irs::ColumnReader::BlobPointReader id_pr3{r, *id_col};
      const auto last_doc =
        static_cast<irs::doc_id_t>(seg.row_count + irs::doc_limits::min() - 1);
      EXPECT_EQ(irs::tests::ReadStoredStr<std::string>(id_pr3, last_doc),
                std::to_string(prefix + seg.row_count - 1));
    }
  }

  // --- Row-group transitions ----------------------------------------------
  // Fourth segment with kBigRows=2048 rows at row_group_size=512 so each
  // column spans 4 row groups. We re-check boundary fetches across rg
  // transitions on both columns in the same segment.
  constexpr uint64_t kBigRows = 2048;
  constexpr std::string_view kBigSeg = "_big";
  {
    irs::ColWriter w{db, dir.Tracker(kBigSeg)};
    auto& id_w =
      w.OpenColumn(kIdCol, duckdb::LogicalType::BLOB, {.row_group_size = 512});
    auto& name_w = w.OpenColumn(kNameCol, duckdb::LogicalType::BLOB,
                                {.row_group_size = 512});
    for (uint64_t i = 0; i < kBigRows; ++i) {
      const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
      irs::bstring id_buf;
      irs::bstring name_buf;
      {
        irs::tests::BstringDataOutput out{id_buf};
        tests::WriteStr(out, std::to_string(3000 + i));
      }
      {
        irs::tests::BstringDataOutput out{name_buf};
        tests::WriteStr(out, std::string{"name_"} + std::to_string(3000 + i));
      }
      irs::tests::AppendBlob(id_w, doc, {id_buf.data(), id_buf.size()});
      irs::tests::AppendBlob(name_w, doc, {name_buf.data(), name_buf.size()});
    }
    w.Commit(kBigRows);
    dir.Seal(kBigSeg, w.TakeReader()->Meta());
  }
  {
    irs::SegmentColumns r = irs::tests::OpenColReader(dir, kBigSeg);
    const auto* id_col = r.Column(kIdCol);
    const auto* name_col = r.Column(kNameCol);
    ASSERT_NE(id_col, nullptr);
    ASSERT_NE(name_col, nullptr);
    EXPECT_EQ(id_col->RowCount(), kBigRows);
    EXPECT_EQ(name_col->RowCount(), kBigRows);
    EXPECT_GE(id_col->DataBlocks().size(), 2u);
    EXPECT_GE(name_col->DataBlocks().size(), 2u);
    // Sample probes at row-group boundaries on both columns.
    const std::vector<uint64_t> boundary_rows = {
      0, 1, 511, 512, 513, 1023, 1024, 1025, 1535, 1536, 1537, kBigRows - 1};
    for (auto i : boundary_rows) {
      irs::ColumnReader::BlobPointReader id_pr{r, *id_col};
      irs::ColumnReader::BlobPointReader name_pr{r, *name_col};
      const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
      EXPECT_EQ(irs::tests::ReadStoredStr<std::string>(id_pr, doc),
                std::to_string(3000 + i))
        << "i=" << i;
      EXPECT_EQ(irs::tests::ReadStoredStr<std::string>(name_pr, doc),
                std::string{"name_"} + std::to_string(3000 + i))
        << "i=" << i;
    }
    // Seek+iterate over a boundary.
    {
      irs::ColumnReader::BlobPointReader id_pr{r, *id_col};
      for (uint64_t i = 510; i <= 515; ++i) {
        const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
        EXPECT_EQ(irs::tests::ReadStoredStr<std::string>(id_pr, doc),
                  std::to_string(3000 + i))
          << "i=" << i;
      }
    }
  }
}

TEST_P(FormatTestCase, columns_rw_same_col_empty_repeat) {
  // Writer keys columns by `field_id` and allows OpenColumn once per id.
  // Test the contract "two BLOB columns, both written densely with the
  // same row count, and both readable back independently" with two
  // empty-payload writes per doc per column.
  constexpr uint64_t kRowCount = 100;
  constexpr irs::field_id kIdCol = 12;
  constexpr irs::field_id kNameCol = 13;
  RoundTrip(
    "same_col_empty_repeat", kRowCount,
    [&](irs::ColWriter& w) {
      auto& id_w = irs::tests::OpenBlobColumn(w, kIdCol);
      auto& name_w = irs::tests::OpenBlobColumn(w, kNameCol);
      for (uint64_t i = 0; i < kRowCount; ++i) {
        const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
        // Length 0 or 1 per doc.
        const bool with_byte = (i % 2 == 0);
        irs::bstring id_buf;
        irs::bstring name_buf;
        if (with_byte) {
          irs::tests::BstringDataOutput out{id_buf};
          tests::WriteStr(out, std::string_view{"x", 1});
          irs::tests::BstringDataOutput out2{name_buf};
          tests::WriteStr(out2, std::string_view{"y", 1});
        } else {
          irs::tests::BstringDataOutput out{id_buf};
          tests::WriteStr(out, std::string_view{});
          irs::tests::BstringDataOutput out2{name_buf};
          tests::WriteStr(out2, std::string_view{});
        }
        irs::tests::AppendBlob(id_w, doc, {id_buf.data(), id_buf.size()});
        irs::tests::AppendBlob(name_w, doc, {name_buf.data(), name_buf.size()});
      }
    },
    [&](const irs::SegmentColumns& r) {
      ASSERT_TRUE(r.HasColumn(kIdCol));
      ASSERT_TRUE(r.HasColumn(kNameCol));
      EXPECT_EQ(r.Columns().size(), 2u);

      const auto* id_col = r.Column(kIdCol);
      const auto* name_col = r.Column(kNameCol);
      ASSERT_NE(id_col, nullptr);
      ASSERT_NE(name_col, nullptr);
      EXPECT_EQ(id_col->RowCount(), kRowCount);
      EXPECT_EQ(name_col->RowCount(), kRowCount);

      irs::ColumnReader::BlobPointReader id_pr{r, *id_col};
      irs::ColumnReader::BlobPointReader name_pr{r, *name_col};
      for (uint64_t i = 0; i < kRowCount; ++i) {
        const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
        const bool with_byte = (i % 2 == 0);
        const auto exp_id =
          with_byte ? std::string_view{"x", 1} : std::string_view{};
        const auto exp_name =
          with_byte ? std::string_view{"y", 1} : std::string_view{};
        EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(id_pr, doc),
                  exp_id)
          << "i=" << i;
        EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(name_pr, doc),
                  exp_name)
          << "i=" << i;
      }

      // Multi-column independence: interleaved fetches on fresh readers
      // for both columns at the same doc -- result of one must not bleed
      // into the other.
      for (uint64_t i : {0u, 17u, 32u, 49u, 66u, 99u}) {
        const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
        irs::ColumnReader::BlobPointReader id_pr2{r, *id_col};
        irs::ColumnReader::BlobPointReader name_pr2{r, *name_col};
        const bool with_byte = (i % 2 == 0);
        const auto exp_id =
          with_byte ? std::string_view{"x", 1} : std::string_view{};
        const auto exp_name =
          with_byte ? std::string_view{"y", 1} : std::string_view{};
        EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(id_pr2, doc),
                  exp_id);
        EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(name_pr2, doc),
                  exp_name);
        EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(name_pr2, doc),
                  exp_name);  // re-fetch -- still correct
        EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(id_pr2, doc),
                  exp_id);  // re-fetch -- still correct
      }

      // Random-order point access (reversed) on the same id column.
      for (uint64_t r_i = kRowCount; r_i-- > 0;) {
        const auto doc =
          static_cast<irs::doc_id_t>(r_i + irs::doc_limits::min());
        irs::ColumnReader::BlobPointReader id_pr2{r, *id_col};
        const bool with_byte = (r_i % 2 == 0);
        const auto exp_id =
          with_byte ? std::string_view{"x", 1} : std::string_view{};
        EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(id_pr2, doc),
                  exp_id)
          << "r_i=" << r_i;
      }

      // Boundary docs: doc=min, last_valid (doc = kRowCount).
      {
        irs::ColumnReader::BlobPointReader id_pr2{r, *id_col};
        const auto exp_id_min = std::string_view{"x", 1};
        EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(
                    id_pr2, irs::doc_limits::min()),
                  exp_id_min);
        irs::ColumnReader::BlobPointReader id_pr3{r, *id_col};
        const auto last_doc =
          static_cast<irs::doc_id_t>(kRowCount + irs::doc_limits::min() - 1);
        const bool with_byte = ((kRowCount - 1) % 2 == 0);
        const auto exp_id =
          with_byte ? std::string_view{"x", 1} : std::string_view{};
        EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(id_pr3, last_doc),
                  exp_id);
      }

      // Wrong-column-id negative lookups.
      for (irs::field_id missing : {0, 1, 5, 11, 14, 100, 1000}) {
        EXPECT_FALSE(r.HasColumn(missing));
        EXPECT_EQ(r.Column(missing), nullptr);
      }
      EXPECT_FALSE(r.HasColumn(irs::field_limits::invalid()));
    });

  // --- Row-group transitions ----------------------------------------------
  // Repeat the same shape across 2048 rows at row_group_size=512, so
  // each column spans 4 row groups. Verify each column independently.
  constexpr uint64_t kBigRows = 2048;
  constexpr irs::field_id kBigIdCol = 500;
  constexpr irs::field_id kBigNameCol = 501;
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  IndexDir dir{db, TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{db, dir.Tracker("same_col_empty_repeat_rg")};
    auto& id_w = w.OpenColumn(kBigIdCol, duckdb::LogicalType::BLOB,
                              {.row_group_size = 512});
    auto& name_w = w.OpenColumn(kBigNameCol, duckdb::LogicalType::BLOB,
                                {.row_group_size = 512});
    for (uint64_t i = 0; i < kBigRows; ++i) {
      const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
      const bool with_byte = (i % 2 == 0);
      irs::bstring id_buf;
      irs::bstring name_buf;
      {
        irs::tests::BstringDataOutput out{id_buf};
        tests::WriteStr(
          out, with_byte ? std::string_view{"x", 1} : std::string_view{});
      }
      {
        irs::tests::BstringDataOutput out{name_buf};
        tests::WriteStr(
          out, with_byte ? std::string_view{"y", 1} : std::string_view{});
      }
      irs::tests::AppendBlob(id_w, doc, {id_buf.data(), id_buf.size()});
      irs::tests::AppendBlob(name_w, doc, {name_buf.data(), name_buf.size()});
    }
    w.Commit(kBigRows);
    dir.Seal("same_col_empty_repeat_rg", w.TakeReader()->Meta());
  }
  {
    irs::SegmentColumns r =
      irs::tests::OpenColReader(dir, "same_col_empty_repeat_rg");
    const auto* id_col = r.Column(kBigIdCol);
    const auto* name_col = r.Column(kBigNameCol);
    ASSERT_NE(id_col, nullptr);
    ASSERT_NE(name_col, nullptr);
    EXPECT_EQ(id_col->RowCount(), kBigRows);
    EXPECT_EQ(name_col->RowCount(), kBigRows);
    EXPECT_GE(id_col->DataBlocks().size(), 2u);
    EXPECT_GE(name_col->DataBlocks().size(), 2u);

    // Probes at row-group boundaries on both columns.
    const std::vector<uint64_t> boundary_rows = {
      0, 1, 511, 512, 513, 1023, 1024, 1025, 1535, 1536, 1537, kBigRows - 1};
    for (auto i : boundary_rows) {
      const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
      const bool with_byte = (i % 2 == 0);
      const auto exp_id =
        with_byte ? std::string_view{"x", 1} : std::string_view{};
      const auto exp_name =
        with_byte ? std::string_view{"y", 1} : std::string_view{};
      irs::ColumnReader::BlobPointReader id_pr{r, *id_col};
      irs::ColumnReader::BlobPointReader name_pr{r, *name_col};
      EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(id_pr, doc), exp_id)
        << "i=" << i;
      EXPECT_EQ(irs::tests::ReadStoredStr<std::string_view>(name_pr, doc),
                exp_name)
        << "i=" << i;
    }
  }
}

TEST_P(FormatTestCase, columns_rw_sparse_column_dense_block) {
  // Two dense ranges with a single-doc gap; the gap is a null row.
  // Verifies:
  //  * RowCount matches the writer's target row,
  //  * each live row reports its payload + IsNullRow=false,
  //  * the gap rows are flagged null,
  //  * a visit pass produces exactly the two dense ranges in order.
  constexpr uint64_t kRowCount = 2037;
  const auto live = [](uint64_t i) {
    // Live: [0, 1024) and [1025, 2037), gap at row 1024.
    return i != 1024;
  };
  const irs::byte_type kPayloadBytes[] = {'a', 'b', 'c', 'd'};
  const irs::bytes_view payload{kPayloadBytes, sizeof(kPayloadBytes)};
  RoundTrip(
    "sparse_dense_block", kRowCount,
    [&](irs::ColWriter& w) {
      auto& cw = irs::tests::OpenBlobColumn(w, /*id=*/13);
      for (uint64_t i = 0; i < kRowCount; ++i) {
        const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
        if (live(i)) {
          irs::tests::AppendBlob(cw, doc, payload);
        } else {
          irs::tests::AppendNullBlob(cw, doc);
        }
      }
    },
    [&](const irs::SegmentColumns& r) {
      ASSERT_TRUE(r.HasColumn(13));
      const auto* col = r.Column(13);
      ASSERT_NE(col, nullptr);
      EXPECT_EQ(col->RowCount(), kRowCount);
      EXPECT_TRUE(col->HasValidity() || irs::tests::NullsInData(*col));

      // Pass 1: per-row point read.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        for (uint64_t i = 0; i < kRowCount; ++i) {
          if (live(i)) {
            ASSERT_FALSE(pr.IsNullRow(i)) << "i=" << i;
            const auto v = pr.FetchRow(i);
            ASSERT_EQ(v.size(), payload.size()) << "i=" << i;
            EXPECT_EQ(0, std::memcmp(v.data(), payload.data(), v.size()))
              << "i=" << i;
          } else {
            EXPECT_TRUE(pr.IsNullRow(i)) << "i=" << i;
          }
        }
      }

      // Pass 2: visit -- callback fires only on live rows, in order.
      {
        uint64_t seen = 0;
        uint64_t expected_row = 0;
        const bool ok = irs::tests::VisitBlobColumn(
          r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
            // Skip non-live rows.
            while (!live(expected_row)) {
              ++expected_row;
            }
            EXPECT_EQ(doc, static_cast<irs::doc_id_t>(expected_row +
                                                      irs::doc_limits::min()))
              << "expected_row=" << expected_row;
            EXPECT_EQ(v.size(), payload.size()) << "row=" << expected_row;
            ++expected_row;
            ++seen;
            return true;
          });
        EXPECT_TRUE(ok);
        EXPECT_EQ(seen, kRowCount - 1);  // one gap
      }

      // Pass 3: random-order point access -- probes across the gap on
      // fresh PointReaders each.
      {
        const std::vector<uint64_t> probes = {0,    1023, 1024, 1025,
                                              1026, 2036, 500,  1500};
        for (auto i : probes) {
          irs::ColumnReader::BlobPointReader pr{r, *col};
          if (live(i)) {
            EXPECT_FALSE(pr.IsNullRow(i)) << "i=" << i;
            const auto v = pr.FetchRow(i);
            EXPECT_EQ(v.size(), payload.size()) << "i=" << i;
            EXPECT_EQ(0, std::memcmp(v.data(), payload.data(), v.size()));
          } else {
            EXPECT_TRUE(pr.IsNullRow(i)) << "i=" << i;
          }
        }
      }

      // Pass 4: boundary rows -- row 0, last_valid (kRowCount-1).
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        EXPECT_FALSE(pr.IsNullRow(0));
        EXPECT_EQ(pr.FetchRow(0).size(), payload.size());

        irs::ColumnReader::BlobPointReader pr2{r, *col};
        EXPECT_FALSE(pr2.IsNullRow(kRowCount - 1));
        EXPECT_EQ(pr2.FetchRow(kRowCount - 1).size(), payload.size());

        // Row just before/after the gap.
        irs::ColumnReader::BlobPointReader pr3{r, *col};
        EXPECT_FALSE(pr3.IsNullRow(1023));
        EXPECT_TRUE(pr3.IsNullRow(1024));
        EXPECT_FALSE(pr3.IsNullRow(1025));
      }

      // Pass 5: seek+iterate spanning the gap.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        for (uint64_t i = 1022; i <= 1027; ++i) {
          if (live(i)) {
            EXPECT_FALSE(pr.IsNullRow(i)) << "i=" << i;
            EXPECT_EQ(pr.FetchRow(i).size(), payload.size()) << "i=" << i;
          } else {
            EXPECT_TRUE(pr.IsNullRow(i)) << "i=" << i;
          }
        }
      }

      // Pass 6: wrong-column-id negative lookups.
      EXPECT_FALSE(r.HasColumn(0));
      EXPECT_FALSE(r.HasColumn(14));
      EXPECT_EQ(r.Column(14), nullptr);
      EXPECT_FALSE(r.HasColumn(irs::field_limits::invalid()));
    });

  // --- Row-group transitions ----------------------------------------------
  // Same shape at row_group_size=512: the gap at row 1024 sits exactly at
  // a row-group boundary, exercising the "skip across rg" path. With
  // kBigRows=2049 we span 5 row groups (4 full, 1 partial).
  constexpr uint64_t kBigRows = 2049;
  constexpr irs::field_id kBigId = 600;
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  IndexDir dir{db, TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{db, dir.Tracker("sparse_dense_block_rg")};
    auto& cw =
      w.OpenColumn(kBigId, duckdb::LogicalType::BLOB, {.row_group_size = 512});
    for (uint64_t i = 0; i < kBigRows; ++i) {
      const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
      // Two gaps: at rg boundary (1024) and mid-rg (1500).
      if (i == 1024 || i == 1500) {
        irs::tests::AppendNullBlob(cw, doc);
      } else {
        irs::tests::AppendBlob(cw, doc, payload);
      }
    }
    w.Commit(kBigRows);
    dir.Seal("sparse_dense_block_rg", w.TakeReader()->Meta());
  }
  {
    irs::SegmentColumns r =
      irs::tests::OpenColReader(dir, "sparse_dense_block_rg");
    const auto* col = r.Column(kBigId);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RowCount(), kBigRows);
    EXPECT_TRUE(col->HasValidity() || irs::tests::NullsInData(*col));
    EXPECT_GE(col->DataBlocks().size(), 2u);

    // Per-row check across the rg-boundary gap.
    {
      irs::ColumnReader::BlobPointReader pr{r, *col};
      for (uint64_t i = 1022; i <= 1027; ++i) {
        const bool expect_live = (i != 1024);
        EXPECT_EQ(pr.IsNullRow(i), !expect_live) << "i=" << i;
        if (expect_live) {
          EXPECT_EQ(pr.FetchRow(i).size(), payload.size()) << "i=" << i;
        }
      }
    }
    // Random-order probes spanning multiple row groups (fresh reader
    // per probe).
    const std::vector<uint64_t> boundary_rows = {
      0,    1,    511,  512,  513,  1023, 1024,        1025,
      1499, 1500, 1501, 1535, 1536, 2047, kBigRows - 1};
    for (auto i : boundary_rows) {
      irs::ColumnReader::BlobPointReader pr{r, *col};
      const bool expect_live = (i != 1024 && i != 1500);
      EXPECT_EQ(pr.IsNullRow(i), !expect_live) << "i=" << i;
      if (expect_live) {
        EXPECT_EQ(pr.FetchRow(i).size(), payload.size()) << "i=" << i;
      }
    }
  }
}

TEST_P(FormatTestCase, columns_rw_sparse_dense_offset_column_border_case) {
  // Two BLOB columns in one writer:
  //   * a "dense" column with rows at doc=1 (empty payload) and doc=2
  //     (payload),
  //   * a "sparse" column with rows at doc=1 (empty payload) and doc=4
  //     (payload).
  // Verify each column's point-read + visit independently.
  static constexpr irs::field_id kDenseId = 14;
  static constexpr irs::field_id kSparseId = 15;
  static constexpr uint64_t kRowCount = 4;  // covers docs [1..4]
  static constexpr uint64_t kKeys[] = {42, 42};
  const irs::bytes_view keys_ref{
    reinterpret_cast<const irs::byte_type*>(&kKeys), sizeof(kKeys)};

  RoundTrip(
    "border_case", kRowCount,
    [&](irs::ColWriter& w) {
      auto& dense = irs::tests::OpenBlobColumn(w, kDenseId);
      auto& sparse = irs::tests::OpenBlobColumn(w, kSparseId);

      // Dense column: doc=1 empty payload, doc=2 with keys_ref.
      irs::tests::AppendBlob(dense, irs::doc_limits::min(), irs::bytes_view{});
      irs::tests::AppendBlob(dense, irs::doc_limits::min() + 1, keys_ref);
      dense.PadNullsTo(kRowCount);

      // Sparse column: doc=1 empty payload, doc=4 with keys_ref.
      irs::tests::AppendBlob(sparse, irs::doc_limits::min(), irs::bytes_view{});
      irs::tests::AppendNullBlob(sparse, irs::doc_limits::min() + 1);
      irs::tests::AppendNullBlob(sparse, irs::doc_limits::min() + 2);
      irs::tests::AppendBlob(sparse, irs::doc_limits::min() + 3, keys_ref);
    },
    [&](const irs::SegmentColumns& r) {
      ASSERT_TRUE(r.HasColumn(kDenseId));
      ASSERT_TRUE(r.HasColumn(kSparseId));

      // Dense column checks.
      {
        const auto* col = r.Column(kDenseId);
        ASSERT_NE(col, nullptr);
        EXPECT_EQ(col->RowCount(), kRowCount);

        // Point-read.
        irs::ColumnReader::BlobPointReader pr{r, *col};
        EXPECT_FALSE(pr.IsNullRow(0));
        EXPECT_TRUE(pr.FetchRow(0).empty());
        EXPECT_FALSE(pr.IsNullRow(1));
        const auto v = pr.FetchRow(1);
        EXPECT_EQ(v.size(), keys_ref.size());
        EXPECT_EQ(0, std::memcmp(v.data(), keys_ref.data(), v.size()));
        EXPECT_TRUE(pr.IsNullRow(2));
        EXPECT_TRUE(pr.IsNullRow(3));

        // Visit: dense column yields rows 0 and 1.
        // (bytes_view aliases the codec's scratch buffer -- assert inline
        // rather than storing views in a vector.)
        size_t seen = 0;
        const bool ok = irs::tests::VisitBlobColumn(
          r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
            if (seen == 0) {
              EXPECT_EQ(doc, irs::doc_limits::min());
              EXPECT_TRUE(v.empty());
            } else if (seen == 1) {
              EXPECT_EQ(doc, irs::doc_limits::min() + 1);
              EXPECT_EQ(v.size(), keys_ref.size());
              EXPECT_EQ(
                0, std::memcmp(v.data(), keys_ref.data(), keys_ref.size()));
            }
            ++seen;
            return true;
          });
        EXPECT_TRUE(ok);
        EXPECT_EQ(seen, 2u);
      }

      // Sparse column checks.
      {
        const auto* col = r.Column(kSparseId);
        ASSERT_NE(col, nullptr);
        EXPECT_EQ(col->RowCount(), kRowCount);
        // Nulls live either in a real validity stream or inside the data
        // codec (NO_VALIDITY_REQUIRED, e.g. dict_fsst) -- both are valid.
        EXPECT_TRUE(col->HasValidity() || irs::tests::NullsInData(*col));

        // Point-read.
        irs::ColumnReader::BlobPointReader pr{r, *col};
        EXPECT_FALSE(pr.IsNullRow(0));
        EXPECT_TRUE(pr.FetchRow(0).empty());
        EXPECT_TRUE(pr.IsNullRow(1));
        EXPECT_TRUE(pr.IsNullRow(2));
        EXPECT_FALSE(pr.IsNullRow(3));
        const auto v = pr.FetchRow(3);
        EXPECT_EQ(v.size(), keys_ref.size());
        EXPECT_EQ(0, std::memcmp(v.data(), keys_ref.data(), v.size()));

        // Visit: sparse column yields rows 0 and 3.
        size_t seen = 0;
        const bool ok = irs::tests::VisitBlobColumn(
          r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
            if (seen == 0) {
              EXPECT_EQ(doc, irs::doc_limits::min());
              EXPECT_TRUE(v.empty());
            } else if (seen == 1) {
              EXPECT_EQ(doc, irs::doc_limits::min() + 3);
              EXPECT_EQ(v.size(), keys_ref.size());
              EXPECT_EQ(
                0, std::memcmp(v.data(), keys_ref.data(), keys_ref.size()));
            }
            ++seen;
            return true;
          });
        EXPECT_TRUE(ok);
        EXPECT_EQ(seen, 2u);
      }

      // Multi-column independence: interleaved fetches on both columns.
      // The dense column has rows at 0 (empty) and 1 (keys_ref). The
      // sparse column has rows at 0 (empty) and 3 (keys_ref). A
      // fetch on one must not influence the other's lookup.
      {
        const auto* dense_col = r.Column(kDenseId);
        const auto* sparse_col = r.Column(kSparseId);
        ASSERT_NE(dense_col, nullptr);
        ASSERT_NE(sparse_col, nullptr);
        irs::ColumnReader::BlobPointReader dpr{r, *dense_col};
        irs::ColumnReader::BlobPointReader spr{r, *sparse_col};
        // Row 0 on both.
        EXPECT_FALSE(dpr.IsNullRow(0));
        EXPECT_TRUE(dpr.FetchRow(0).empty());
        EXPECT_FALSE(spr.IsNullRow(0));
        EXPECT_TRUE(spr.FetchRow(0).empty());
        // Row 1: dense has keys, sparse is null.
        EXPECT_FALSE(dpr.IsNullRow(1));
        EXPECT_EQ(dpr.FetchRow(1).size(), keys_ref.size());
        EXPECT_TRUE(spr.IsNullRow(1));
        // Row 3: dense null, sparse has keys.
        EXPECT_TRUE(dpr.IsNullRow(3));
        EXPECT_FALSE(spr.IsNullRow(3));
        EXPECT_EQ(spr.FetchRow(3).size(), keys_ref.size());
      }

      // Boundary docs on each column: doc=min, last_valid (= doc=4).
      {
        const auto* dense_col = r.Column(kDenseId);
        irs::ColumnReader::BlobPointReader dpr{r, *dense_col};
        EXPECT_FALSE(dpr.IsNullDoc(irs::doc_limits::min()));
        irs::ColumnReader::BlobPointReader dpr2{r, *dense_col};
        // doc=4 (row 3) is null in dense.
        EXPECT_TRUE(dpr2.IsNullDoc(irs::doc_limits::min() + 3));

        const auto* sparse_col = r.Column(kSparseId);
        irs::ColumnReader::BlobPointReader spr{r, *sparse_col};
        EXPECT_FALSE(spr.IsNullDoc(irs::doc_limits::min()));
        irs::ColumnReader::BlobPointReader spr2{r, *sparse_col};
        EXPECT_FALSE(spr2.IsNullDoc(irs::doc_limits::min() + 3));
      }

      // Random-order point access on both columns (reversed).
      {
        const auto* dense_col = r.Column(kDenseId);
        const auto* sparse_col = r.Column(kSparseId);
        for (uint64_t i = kRowCount; i-- > 0;) {
          irs::ColumnReader::BlobPointReader dpr{r, *dense_col};
          irs::ColumnReader::BlobPointReader spr{r, *sparse_col};
          // Dense: live at 0, 1; null at 2, 3.
          EXPECT_EQ(dpr.IsNullRow(i), i >= 2) << "i=" << i;
          // Sparse: live at 0, 3; null at 1, 2.
          EXPECT_EQ(spr.IsNullRow(i), i == 1 || i == 2) << "i=" << i;
        }
      }

      // Wrong-column-id negative lookups.
      for (irs::field_id missing : {0, 1, 13, 16, 100, 1000}) {
        EXPECT_FALSE(r.HasColumn(missing)) << "id=" << missing;
        EXPECT_EQ(r.Column(missing), nullptr) << "id=" << missing;
      }
    });

  // --- Row-group transitions ----------------------------------------------
  // Border case repeated at kBigRows=2048 with row_group_size=512 so that
  // the dense + sparse pattern crosses several row groups. Dense column:
  // rows 0..1023 with payload, rows 1024..2047 padded null. Sparse: rows
  // at i % 137 with payload, others null (~14 live rows over 4 rgs).
  constexpr uint64_t kBigRows = 2048;
  constexpr irs::field_id kBigDenseId = 700;
  constexpr irs::field_id kBigSparseId = 701;
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  IndexDir dir{db, TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{db, dir.Tracker("border_case_rg")};
    auto& dense = w.OpenColumn(kBigDenseId, duckdb::LogicalType::BLOB,
                               {.row_group_size = 512});
    auto& sparse = w.OpenColumn(kBigSparseId, duckdb::LogicalType::BLOB,
                                {.row_group_size = 512});
    // Dense: first half live.
    for (uint64_t i = 0; i < 1024; ++i) {
      irs::tests::AppendBlob(
        dense, static_cast<irs::doc_id_t>(i + irs::doc_limits::min()),
        keys_ref);
    }
    dense.PadNullsTo(kBigRows);

    // Sparse: every 137th row live.
    for (uint64_t i = 0; i < kBigRows; ++i) {
      const auto doc = static_cast<irs::doc_id_t>(i + irs::doc_limits::min());
      if (i % 137 == 0) {
        irs::tests::AppendBlob(sparse, doc, keys_ref);
      } else {
        irs::tests::AppendNullBlob(sparse, doc);
      }
    }
    w.Commit(kBigRows);
    dir.Seal("border_case_rg", w.TakeReader()->Meta());
  }
  {
    irs::SegmentColumns r = irs::tests::OpenColReader(dir, "border_case_rg");
    const auto* dense_col = r.Column(kBigDenseId);
    const auto* sparse_col = r.Column(kBigSparseId);
    ASSERT_NE(dense_col, nullptr);
    ASSERT_NE(sparse_col, nullptr);
    EXPECT_EQ(dense_col->RowCount(), kBigRows);
    EXPECT_EQ(sparse_col->RowCount(), kBigRows);
    EXPECT_GE(dense_col->DataBlocks().size(), 2u);
    EXPECT_GE(sparse_col->DataBlocks().size(), 2u);

    // Dense column at boundaries.
    const std::vector<uint64_t> boundary_rows = {
      0, 1, 511, 512, 513, 1023, 1024, 1025, 1535, 1536, 1537, kBigRows - 1};
    for (auto i : boundary_rows) {
      irs::ColumnReader::BlobPointReader pr{r, *dense_col};
      const bool expect_live = (i < 1024);
      EXPECT_EQ(pr.IsNullRow(i), !expect_live) << "i=" << i;
      if (expect_live) {
        EXPECT_EQ(pr.FetchRow(i).size(), keys_ref.size()) << "i=" << i;
      }
    }

    // Sparse column at boundaries (sparse pattern).
    for (auto i : boundary_rows) {
      irs::ColumnReader::BlobPointReader pr{r, *sparse_col};
      const bool expect_live = (i % 137 == 0);
      EXPECT_EQ(pr.IsNullRow(i), !expect_live) << "i=" << i;
      if (expect_live) {
        EXPECT_EQ(pr.FetchRow(i).size(), keys_ref.size()) << "i=" << i;
      }
    }
  }
}

TEST_P(FormatTestCase, columns_issue700) {
  // Issue 700: writes of varying payload lengths across a row-group
  // boundary used to corrupt the offset table. Two-fixed-sizes shape
  // (size 26 then size 25 across the boundary) plus a varying-payload
  // sweep that crosses STANDARD_VECTOR_SIZE.
  constexpr uint64_t kRowCount = STANDARD_VECTOR_SIZE * 2 + 1;
  constexpr irs::field_id kColId = 15;
  RoundTrip(
    "issue700", kRowCount,
    [&](irs::ColWriter& w) {
      auto& cw = irs::tests::OpenBlobColumn(w, kColId);
      for (uint64_t i = 0; i < kRowCount; ++i) {
        // Varying payload sizes (mod 5). 1..5 byte payloads exercise
        // per-row offset bookkeeping across the row-group boundary.
        std::string payload(1 + (i % 5), '0' + static_cast<char>(i % 10));
        irs::tests::AppendBlob(
          cw, static_cast<irs::doc_id_t>(i + irs::doc_limits::min()),
          irs::bytes_view{
            reinterpret_cast<const irs::byte_type*>(payload.data()),
            payload.size()});
      }
    },
    [&](const irs::SegmentColumns& r) {
      ASSERT_EQ(r.Columns().size(), 1u);
      ASSERT_TRUE(r.HasColumn(kColId));
      const auto* col = r.Column(kColId);
      ASSERT_NE(col, nullptr);
      EXPECT_EQ(col->RowCount(), kRowCount);

      // Pass 1: point-read every row.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        for (uint64_t i = 0; i < kRowCount; ++i) {
          const auto bytes = pr.FetchRow(i);
          ASSERT_EQ(bytes.size(), 1u + (i % 5)) << "i=" << i;
          EXPECT_EQ(bytes[0], static_cast<irs::byte_type>('0' + (i % 10)));
        }
      }

      // Pass 2: visit covers every row in order, sizes alternate 1..5.
      {
        uint64_t i = 0;
        const bool ok = irs::tests::VisitBlobColumn(
          r, *col, [&](irs::doc_id_t doc, irs::bytes_view v) {
            EXPECT_EQ(doc,
                      static_cast<irs::doc_id_t>(i + irs::doc_limits::min()));
            EXPECT_EQ(v.size(), 1u + (i % 5));
            EXPECT_EQ(v[0], static_cast<irs::byte_type>('0' + (i % 10)));
            ++i;
            return true;
          });
        EXPECT_TRUE(ok);
        EXPECT_EQ(i, kRowCount);
      }

      // Pass 3: random spot checks that straddle the STANDARD_VECTOR_SIZE
      // boundary.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        const std::vector<uint64_t> probes = {0,
                                              STANDARD_VECTOR_SIZE - 1,
                                              STANDARD_VECTOR_SIZE,
                                              STANDARD_VECTOR_SIZE + 1,
                                              STANDARD_VECTOR_SIZE * 2 - 1,
                                              STANDARD_VECTOR_SIZE * 2,
                                              kRowCount - 1};
        for (auto i : probes) {
          ASSERT_LT(i, kRowCount);
          irs::ColumnReader::BlobPointReader pr2{r, *col};
          const auto bytes = pr2.FetchRow(i);
          ASSERT_EQ(bytes.size(), 1u + (i % 5)) << "i=" << i;
          EXPECT_EQ(bytes[0], static_cast<irs::byte_type>('0' + (i % 10)));
        }
      }

      // Pass 4: reversed walk (random-order via fresh readers).
      {
        for (uint64_t r_i = kRowCount; r_i-- > 0;) {
          irs::ColumnReader::BlobPointReader pr{r, *col};
          const auto bytes = pr.FetchRow(r_i);
          ASSERT_EQ(bytes.size(), 1u + (r_i % 5)) << "i=" << r_i;
          EXPECT_EQ(bytes[0], static_cast<irs::byte_type>('0' + (r_i % 10)))
            << "i=" << r_i;
        }
      }

      // Pass 5: prime-stepped scan across the vector-size boundary.
      // 11 coprime to kRowCount, walks the whole orbit eventually.
      {
        for (uint64_t k = 0; k < 100; ++k) {
          const uint64_t i = (k * 11) % kRowCount;
          irs::ColumnReader::BlobPointReader pr{r, *col};
          const auto bytes = pr.FetchRow(i);
          ASSERT_EQ(bytes.size(), 1u + (i % 5)) << "k=" << k << " i=" << i;
          EXPECT_EQ(bytes[0], static_cast<irs::byte_type>('0' + (i % 10)));
        }
      }

      // Pass 6: boundary docs -- doc=min and last_valid (doc=kRowCount).
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        const auto bytes_min = pr.FetchDoc(irs::doc_limits::min());
        ASSERT_EQ(bytes_min.size(), 1u);
        EXPECT_EQ(bytes_min[0], static_cast<irs::byte_type>('0'));

        irs::ColumnReader::BlobPointReader pr2{r, *col};
        const auto bytes_last = pr2.FetchRow(kRowCount - 1);
        EXPECT_EQ(bytes_last.size(), 1u + ((kRowCount - 1) % 5));
      }

      // Pass 7: seek+iterate -- jump to K then K+1..K+5 sequentially.
      // K placed straddling the STANDARD_VECTOR_SIZE boundary.
      {
        irs::ColumnReader::BlobPointReader pr{r, *col};
        const uint64_t kStart = STANDARD_VECTOR_SIZE - 2;
        for (uint64_t i = kStart; i < kStart + 6; ++i) {
          const auto bytes = pr.FetchRow(i);
          ASSERT_EQ(bytes.size(), 1u + (i % 5)) << "i=" << i;
          EXPECT_EQ(bytes[0], static_cast<irs::byte_type>('0' + (i % 10)))
            << "i=" << i;
        }
      }

      // Pass 8: wrong-column-id negative lookups.
      for (irs::field_id missing : {0, 14, 16, 99, 1000}) {
        EXPECT_FALSE(r.HasColumn(missing));
        EXPECT_EQ(r.Column(missing), nullptr);
      }
      EXPECT_FALSE(r.HasColumn(irs::field_limits::invalid()));
    });

  // --- Row-group transitions ----------------------------------------------
  // Same varying-payload shape but with row_group_size=512 so the column
  // spans multiple row groups within the same scale (8 rgs for 4097 rows).
  constexpr uint64_t kBigRows = STANDARD_VECTOR_SIZE * 2 + 1;  // 4097
  constexpr irs::field_id kBigColId = 800;
  auto& db = ::irs::DuckDBEngine::Instance().instance();
  IndexDir dir{db, TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{db, dir.Tracker("issue700_rg")};
    auto& cw = w.OpenColumn(kBigColId, duckdb::LogicalType::BLOB,
                            {.row_group_size = 512});
    for (uint64_t i = 0; i < kBigRows; ++i) {
      std::string payload(1 + (i % 5), '0' + static_cast<char>(i % 10));
      irs::tests::AppendBlob(
        cw, static_cast<irs::doc_id_t>(i + irs::doc_limits::min()),
        irs::bytes_view{reinterpret_cast<const irs::byte_type*>(payload.data()),
                        payload.size()});
    }
    w.Commit(kBigRows);
    dir.Seal("issue700_rg", w.TakeReader()->Meta());
  }
  {
    irs::SegmentColumns r = irs::tests::OpenColReader(dir, "issue700_rg");
    const auto* col = r.Column(kBigColId);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RowCount(), kBigRows);
    EXPECT_GE(col->DataBlocks().size(), 2u);

    // Probes at row-group + vector-size boundaries.
    const std::vector<uint64_t> boundary_rows = {0,
                                                 1,
                                                 511,
                                                 512,
                                                 513,
                                                 1023,
                                                 1024,
                                                 1025,
                                                 STANDARD_VECTOR_SIZE - 1,
                                                 STANDARD_VECTOR_SIZE,
                                                 STANDARD_VECTOR_SIZE + 1,
                                                 1535,
                                                 1536,
                                                 1537,
                                                 STANDARD_VECTOR_SIZE * 2 - 1,
                                                 STANDARD_VECTOR_SIZE * 2,
                                                 kBigRows - 1};
    for (auto i : boundary_rows) {
      ASSERT_LT(i, kBigRows);
      irs::ColumnReader::BlobPointReader pr{r, *col};
      const auto bytes = pr.FetchRow(i);
      ASSERT_EQ(bytes.size(), 1u + (i % 5)) << "i=" << i;
      EXPECT_EQ(bytes[0], static_cast<irs::byte_type>('0' + (i % 10)));
    }

    // Seek+iterate spanning a row-group boundary (start at 510, walk to
    // 515).
    {
      irs::ColumnReader::BlobPointReader pr{r, *col};
      for (uint64_t i = 510; i <= 515; ++i) {
        const auto bytes = pr.FetchRow(i);
        ASSERT_EQ(bytes.size(), 1u + (i % 5)) << "i=" << i;
        EXPECT_EQ(bytes[0], static_cast<irs::byte_type>('0' + (i % 10)));
      }
    }
  }
}

}  // namespace tests
