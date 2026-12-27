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

#include <fstream>
#include <iresearch/common/file_name_extensions.hpp>
#include <iresearch/common/gzip_file_system.hpp>
#include <iresearch/common/local_file_system.hpp>
#include <iresearch/common/pipe_file_system.hpp>
#include <iresearch/common/virtual_file_system.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/external_file_cache/caching_file_system_wrapper.hpp>

#include "connector/copy_options.h"
#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using namespace duckdb;

class FileCompressionTest : public TestBase {};

TEST(FileCompression, LastPathComponent) {
  for (auto path : {"https://host/x.CsV.Gz?sig=a.zst", R"(\\?\C:\dir\x.CsV.Gz)",
                    "part/x.CsV.Gz"}) {
    auto parsed = ParseFileNameExtensions(path);
    EXPECT_EQ(parsed.format, "csv");
    EXPECT_EQ(parsed.compression, FileCompressionType::GZIP);
  }
  for (auto path : {"s3://b/report#2.csv", "gs://b/report?2.csv.gz",
                    "r2://b/report#2.CSV.ZST"}) {
    EXPECT_EQ(ParseFileNameExtensions(path).format, "csv");
  }
  EXPECT_EQ(ParseFileNameExtensions("local.csv?x.parquet").format, "parquet");
  EXPECT_EQ(ParseFileNameExtensions("local.csv?x").format, "csv?x");
  EXPECT_TRUE(
    ParseFileNameExtensions("https://host.csv?sig=x.parquet").format.empty());
  EXPECT_TRUE(ParseFileNameExtensions("file://host.parquet").format.empty());
  EXPECT_TRUE(ParseFileNameExtensions("dir.csv/part").format.empty());
  EXPECT_TRUE(ParseFileNameExtensions("data.").format.empty());
  EXPECT_EQ(ParseFileNameExtensions(".zst").compression,
            FileCompressionType::ZSTD);
}

TEST_F(FileCompressionTest, ShortSequentialReads) {
  class ShortReads : public LocalFileSystem {
   public:
    int reads = 0;
    FileType GetFileType(FileHandle&) override {
      return FileType::FILE_TYPE_FIFO;
    }
    int64_t Read(FileHandle& handle, void* buffer, int64_t count) override {
      ++reads;
      return LocalFileSystem::Read(handle, buffer, std::min<int64_t>(1, count));
    }
  };
  auto source = std::make_unique<ShortReads>();
  auto& observed = *source;
  VirtualFileSystem fs(std::move(source));
  auto path = (test_dir() / "short.gz").string();
  auto read = [&](FileOpenFlags flags, size_t chunk = 16) {
    observed.reads = 0;
    auto file = fs.OpenFile(path, flags);
    EXPECT_EQ(observed.reads, 0);
    EXPECT_FALSE(file->CanSeek());
    EXPECT_ANY_THROW(file->Seek(0));
    EXPECT_ANY_THROW(file->SeekPosition());
    std::string result;
    char buf[16];
    while (auto count = file->Read(buf, chunk)) {
      result.append(buf, static_cast<size_t>(count));
    }
    return result;
  };
  auto detect = FileFlags::FILE_FLAGS_READ | FileCompressionType::AUTO_DETECT;
  for (auto plain : {"", "\x1f", "abcde"}) {
    std::ofstream(path, std::ios::binary) << plain;
    EXPECT_EQ(read(detect), plain);
  }
  std::ofstream(path, std::ios::binary) << "\x1fxyz";
  EXPECT_EQ(read(detect, 1), "\x1fxyz");
  std::string truncated("\x1f\x8b\x08", 3);
  std::ofstream(path, std::ios::binary) << truncated;
  EXPECT_EQ(read(FileFlags::FILE_FLAGS_READ), truncated);
  EXPECT_ANY_THROW(read(detect));
}

TEST(FileCompression, IndependentFileOptions) {
  OpenFileInfo first("one");
  first.extended_info = std::make_shared<ExtendedOpenFileInfo>();
  first.extended_info->file_size = 42;
  auto second = first;
  second.SetReadCompression(FileCompressionType::GZIP);
  EXPECT_TRUE(first.ReadCompression().IsAutoDetect());
  EXPECT_EQ(second.ReadCompression(), FileCompressionType::GZIP);
  EXPECT_EQ(second.extended_info->file_size.GetIndex(), 42);
}

TEST_F(FileCompressionTest, BufferedAndDirectReads) {
  auto db = tests::NewInstance();
  auto& fs = db.instance->GetFileSystem();
  std::string input((1 << 20) + 37, '\0');
  for (size_t i = 0; i < input.size(); ++i) {
    input[i] = static_cast<char>(i % 113);
  }
  for (const auto& codec :
       {FileCompressionType::GZIP, FileCompressionType::ZSTD}) {
    const auto path = (test_dir() / codec.ToString()).string();
    auto writer =
      fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                          FileFlags::FILE_FLAGS_FILE_CREATE_NEW | codec);
    writer->Write(input.data(), input.size());
    writer->Close();
    auto file = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ | codec);
    std::string output(input.size(), '\0');
    ASSERT_EQ(file->Read(output.data(), 3), 3);
    file->Reset();
    ASSERT_EQ(file->Read(output.data(), 7), 7);
    ASSERT_EQ(file->Read(output.data() + 7, input.size() - 8),
              input.size() - 8);
    ASSERT_EQ(file->Read(&output.back(), 1), 1);
    EXPECT_EQ(output, input);
    EXPECT_EQ(file->Read(output.data(), 1), 0);
    file->Reset();
    ASSERT_EQ(file->Read(output.data(), output.size()), input.size());
    EXPECT_EQ(output, input);
  }
}

TEST_F(FileCompressionTest, RegisteredCodec) {
  class RegisteredGzip : public GZipFileSystem {
   public:
    FileCompressionType GetCompressionType() override {
      return FileCompressionType("registered_gzip");
    }
  };
  auto& db = tests::Database();
  auto& fs = db.GetFileSystem();
  fs.RegisterCompressionFilesystem(std::make_unique<RegisteredGzip>());
  auto write_gzip = [&](const std::string& filename, std::string data) {
    auto path = (test_dir() / filename).string();
    auto writer = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                      FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
                                      FileCompressionType::GZIP);
    writer->Write(data.data(), data.size());
    writer->Close();
    return path;
  };
  std::string input = "id\n42\n";
  auto path = write_gzip("data.bin", input);
  auto reader = fs.OpenFile(
    path, FileFlags::FILE_FLAGS_READ | FileCompressionType("registered_gzip"));
  std::string result(input.size(), '\0');
  ASSERT_EQ(reader->Read(result.data(), result.size()), 6);
  EXPECT_EQ(result, input);

  Connection connection{db};
  CopyInfo info;
  info.is_from = true;
  info.format = "csv";
  info.options["compression"] = {Value("registered_gzip")};
  auto codec = sdb::connector::BindCopyFromStdin(*connection.context, info,
                                                 CopyFormat::CSV);
  EXPECT_TRUE(info.options.empty());
  FileStreamDecoder decoder("STDIN");
  decoder.Start(codec, fs);
  std::ifstream raw(path, std::ios::binary);
  std::string packed(std::istreambuf_iterator<char>{raw}, {});
  std::string_view bytes(packed);
  char decoded[32];
  auto count = decoder.Decode(bytes, decoded);
  EXPECT_EQ(std::string_view(decoded, count), input);
  EXPECT_TRUE(decoder.Finish().empty());

  auto created = connection.Query("CREATE TEMP TABLE imported(id INTEGER)");
  ASSERT_FALSE(created->HasError()) << created->GetError();
  for (std::string option : {"compression", "file_compression"}) {
    for (std::string function : {"read_csv", "read_json"}) {
      auto name = write_gzip(function + option + ".data",
                             function == "read_csv" ? input : "{\"id\":42}\n");
      auto query = connection.Query("SELECT id FROM " + function + "('" + name +
                                    "', " + option + "='registered_gzip')");
      ASSERT_FALSE(query->HasError()) << query->GetError();
      EXPECT_EQ(query->Collection().GetValue(0, 0).GetValue<int64_t>(), 42);
      auto format = function == "read_csv" ? "csv, header true" : "json";
      auto copy =
        connection.Query("COPY imported FROM '" + name + "' (FORMAT " + format +
                         ", " + option + " 'registered_gzip')");
      ASSERT_FALSE(copy->HasError()) << copy->GetError();
    }
  }
  auto rows = connection.Query("SELECT count(*) FROM imported WHERE id = 42");
  ASSERT_FALSE(rows->HasError()) << rows->GetError();
  EXPECT_EQ(rows->Collection().GetValue(0, 0).GetValue<int64_t>(), 4);
  constexpr char header[] = "\x00\x00\x00\x0d\x0a\x09OSMHeader\x18\x02\x0a\x00";
  auto osm = write_gzip("empty.pbf", {header, sizeof(header) - 1});
  auto query = connection.Query("SELECT count(*) FROM ST_ReadOSM('" + osm +
                                "', file_compression='registered_gzip')");
  ASSERT_FALSE(query->HasError()) << query->GetError();
  EXPECT_EQ(query->Collection().GetValue(0, 0).GetValue<int64_t>(), 0);
}

TEST_F(FileCompressionTest, CacheUsesOpenedFile) {
  auto db = tests::NewInstance();
  Connection connection{db};
  auto settings = connection.Query(
    "SET cache_local_files=true; "
    "SET validate_external_file_cache='NO_VALIDATION'");
  ASSERT_FALSE(settings->HasError()) << settings->GetError();
  class CountOpens : public LocalFileSystem {
   public:
    int opens = 0;
    std::unique_ptr<FileHandle> OpenFile(
      const std::string& path, FileOpenFlags flags,
      optional_ptr<FileOpener> opener) override {
      ++opens;
      return LocalFileSystem::OpenFile(path, flags, opener);
    }
  };
  auto source = std::make_unique<CountOpens>();
  auto& observed = *source;
  VirtualFileSystem vfs(std::move(source));
  CachingFileSystem fs(vfs, *db.instance);
  OpenFileInfo file((test_dir() / "plain.gz").string());
  std::ofstream(file.path) << "plain";
  auto flags = FileFlags::FILE_FLAGS_READ | FileCompressionType::AUTO_DETECT;
  auto open = [&] { return fs.OpenFile(*connection.context, file, flags); };
  auto plain = open();
  EXPECT_TRUE(plain->CacheAllowed());
  plain->Read(5, 0);
  open()->Read(5, 0);
  EXPECT_EQ(observed.opens, 1);
  file.SetReadCompression(FileCompressionType::GZIP);
  auto compressed = open();
  EXPECT_FALSE(compressed->CanSeek());
  EXPECT_FALSE(compressed->CacheAllowed());
  file.SetReadCompression(FileCompressionType::UNCOMPRESSED);
  EXPECT_TRUE(open()->CacheAllowed());
  EXPECT_EQ(observed.opens, 2);

  file = OpenFileInfo((test_dir() / "compressed.gz").string());
  auto writer = vfs.OpenFile(file, FileFlags::FILE_FLAGS_WRITE |
                                     FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
                                     FileCompressionType::GZIP);
  char text[] = "hello";
  writer->Write(text, 5);
  writer->Close();
  file.SetReadCompression(FileCompressionType::UNCOMPRESSED);
  open()->Read(2, 0);
  file.SetReadCompression(FileCompressionType::AUTO_DETECT);
  auto decoded = open();
  EXPECT_FALSE(decoded->CacheAllowed());
  char data[5];
  ASSERT_EQ(decoded->ReadSequential(data, sizeof(data)), 5);
  EXPECT_EQ(std::string_view(data, sizeof(data)), "hello");
}

TEST_F(FileCompressionTest, SeekabilityThroughCache) {
  class MixedFiles : public LocalFileSystem {
   public:
    std::unique_ptr<FileHandle> OpenFile(
      const std::string& path, FileOpenFlags flags,
      optional_ptr<FileOpener> opener) override {
      auto file = LocalFileSystem::OpenFile(path, flags, opener);
      if (path.ends_with(".stream")) {
        return PipeFileSystem::OpenPipe(QueryContext(), std::move(file));
      }
      return file;
    }
  };
  MixedFiles fs;
  auto db = DuckDB::CreateEmpty();
  auto regular = (test_dir() / "input.regular").string();
  auto stream = (test_dir() / "input.stream").string();
  std::ofstream(regular) << "abc";
  std::ofstream(stream) << "abc";
  for (auto mode : {CachingMode::NO_CACHING, CachingMode::ALWAYS_CACHE}) {
    auto wrapper =
      std::make_shared<CachingFileSystemWrapper>(fs, *db->instance, mode);
    for (int i = 0; i < 2; ++i) {
      auto file = wrapper->OpenFile(regular, FileFlags::FILE_FLAGS_READ);
      auto pipe = wrapper->OpenFile(stream, FileFlags::FILE_FLAGS_READ);
      EXPECT_TRUE(file->CanSeek());
      EXPECT_FALSE(pipe->CanSeek());
      file->Seek(1);
      EXPECT_EQ(file->SeekPosition(), 1);
      EXPECT_ANY_THROW(pipe->Seek(1));
      char byte = 0;
      file->Read(&byte, 1, 2);
      EXPECT_EQ(byte, 'c');
      EXPECT_ANY_THROW(pipe->Read(&byte, 1, 2));
      EXPECT_EQ(pipe->Read(&byte, 1), 1);
      EXPECT_EQ(byte, 'a');
    }
  }
}

}  // namespace
