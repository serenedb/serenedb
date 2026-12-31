// The simplest table that can stand behind the interface: std::unordered_map. It shows how a table looks from the outside, and it checks the lab.
#include <string>
#include <unordered_map>

#include "table.hpp"

namespace {
using namespace lab;

struct Plain final : GroupBy {
  explicit Plain(const Setup& s) : setup(s) { for (const auto& a : s.aggregates) { offsets.push_back(state_bytes); state_bytes += a.state_bytes; } }
  using Map = std::unordered_map<std::string, std::vector<std::byte>>;
  struct Mine final : Worker {
    explicit Mine(Plain& p) : all(p) {}
    void Add(const Chunk& c) override {
      std::vector<std::byte*> rows(c.rows), at(c.rows);
      for (size_t i = 0; i < c.rows; i++) {
        std::string key;
        for (const auto& k : c.keys) {
          const bool valid = k.IsValid(i); key.push_back(valid);
          if (!valid) continue;
          if (k.type == KeyType::kText) { const auto& t = static_cast<const Text*>(k.values)[i]; key.append(reinterpret_cast<const char*>(&t.size), 4); key.append(t.Data(), t.size); }
          else { const size_t w = k.type == KeyType::kInt32 ? 4 : 8; key.append(static_cast<const char*>(k.values) + i * w, w); }
        }
        auto [it, is_new] = map.try_emplace(std::move(key));
        if (is_new) { it->second.resize(all.state_bytes); for (size_t a = 0; a < all.setup.aggregates.size(); a++) all.setup.aggregates[a].init(it->second.data() + all.offsets[a]); }
        rows[i] = it->second.data();
      }
      for (size_t a = 0; a < all.setup.aggregates.size(); a++) { for (size_t i = 0; i < c.rows; i++) at[i] = rows[i] + all.offsets[a]; all.setup.aggregates[a].update(c.inputs[a], at.data(), c.rows); }
    }
    void Finish() override {}
    Plain& all; Map map;
  };
  bool WantsHashes() const override { return false; }
  std::unique_ptr<Worker> NewWorker() override { auto w = std::make_unique<Mine>(*this); workers.push_back(w.get()); return w; }
  size_t PartitionCount() override { return 1; }
  void Merge(size_t) override {
    for (auto* w : workers) for (auto& [key, states] : w->map) {
      auto [it, is_new] = merged.try_emplace(key, states);
      if (!is_new) for (size_t a = 0; a < setup.aggregates.size(); a++) { const std::byte* from = states.data() + offsets[a]; std::byte* to = it->second.data() + offsets[a]; setup.aggregates[a].combine(&from, &to, 1); }
    }
  }
  void Read(size_t, Sink& sink) override {
    for (auto& [key, states] : merged) {
      std::vector<Text> texts(setup.keys.size()); std::vector<uint64_t> numbers(setup.keys.size()), valid(setup.keys.size()); std::vector<KeyColumn> keys; const char* p = key.data();
      for (size_t k = 0; k < setup.keys.size(); k++) {
        valid[k] = *p++;
        if (valid[k] && setup.keys[k] == KeyType::kText) { uint32_t n; std::memcpy(&n, p, 4); p += 4; Text t; std::memset(&t, 0, 16); t.size = n; if (n <= 12) { char b[12] = {}; std::memcpy(b, p, n); std::memcpy(t.head, b, 4); std::memcpy(t.rest, b + 4, 8); } else { std::memcpy(t.head, p, 4); t.data = p; } texts[k] = t; p += n; }
        else if (valid[k]) { const size_t w = setup.keys[k] == KeyType::kInt32 ? 4 : 8; std::memcpy(&numbers[k], p, w); p += w; }
        keys.push_back({setup.keys[k], setup.keys[k] == KeyType::kText ? static_cast<const void*>(&texts[k]) : &numbers[k], &valid[k]});
      }
      std::vector<const std::byte*> at; std::vector<const std::byte* const*> of; for (size_t a = 0; a < setup.aggregates.size(); a++) at.push_back(states.data() + offsets[a]);
      for (auto& x : at) of.push_back(&x);
      sink.Take({1, keys, of});
    }
  }
  size_t Bytes() const override { size_t n = 0; for (auto* w : workers) n += w->map.size(); return n * (state_bytes + 100); }
  Setup setup; std::vector<size_t> offsets; size_t state_bytes = 0; std::vector<Mine*> workers; Map merged;
};
LAB_TABLE(plain, [](const Setup& s) -> std::unique_ptr<GroupBy> { return std::make_unique<Plain>(s); })
}  // namespace
