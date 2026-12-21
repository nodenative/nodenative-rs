// The cost of looking up and adding symbols in the C++ nodenative: the same cases and the same harness as
// crates/core/benches/symbols.rs. Built and run by bench/compare.sh.
#include <native/engine/Symbol.hpp>

#include <algorithm>
#include <barrier>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace native::engine;

namespace {

constexpr size_t Symbols = 10'000;
constexpr uint64_t Capacity = 16'384;
using Clock = std::chrono::steady_clock;

template <typename T> void keep(const T &value) { asm volatile("" : : "r"(&value) : "memory"); }

std::vector<MainSymbol> names(size_t count, const char *prefix) {
  std::vector<MainSymbol> symbols;
  for (size_t i = 0; i < count; ++i) {
    char name[32];
    std::snprintf(name, sizeof(name), "%s%06zu.XLON", prefix, i);
    symbols.push_back(MainSymbol::of(name));
  }
  return symbols;
}

std::unique_ptr<SymbolStore> store() {
  const uint32_t dims[MaxDims] = {};
  return std::make_unique<SymbolStore>(symInfo<MainSymbol>(), Capacity, dims);
}

template <typename F> void measure(const char *name, int samples, F sample) {
  const char *only = std::getenv("CASE");
  if (only != nullptr && std::string_view(name).find(only) == std::string_view::npos) {
    return;
  }
  sample(); // warm up
  std::vector<double> times;
  for (int i = 0; i < samples; ++i) {
    times.push_back(sample());
  }
  std::ranges::sort(times);
  std::printf("%s\t%.2f\t%.2f\t%.2f\n", name, times[0], times[samples / 2], times[samples * 99 / 100]);
}

double since(Clock::time_point start, uint64_t count) {
  return double(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()) / double(count);
}

} // namespace

int main() {
  const std::vector<MainSymbol> known = names(Symbols, "SYM"), missing = names(Symbols, "NONE");
  auto main = store();
  SymbolTable<MainSymbol> table(*main);
  for (const MainSymbol &symbol : known) {
    table.getIndex(symbol);
  }

  measure("find, 10000 symbols", 201, [&] {
    const auto start = Clock::now();
    for (const MainSymbol &symbol : known) {
      keep(symbol);
      SymbolId id = table.find(symbol);
      keep(id);
    }
    return since(start, Symbols);
  });
  measure("find a symbol that is not there", 201, [&] {
    const auto start = Clock::now();
    for (const MainSymbol &symbol : missing) {
      keep(symbol);
      SymbolId id = table.find(symbol);
      keep(id);
    }
    return since(start, Symbols);
  });
  measure("get_index of a symbol that is there", 201, [&] {
    const auto start = Clock::now();
    for (const MainSymbol &symbol : known) {
      keep(symbol);
      SymbolId id = table.getIndex(symbol);
      keep(id);
    }
    return since(start, Symbols);
  });
  measure("get_index of a new symbol", 51, [&] {
    auto fresh = store();
    SymbolTable<MainSymbol> empty(*fresh);
    const auto start = Clock::now();
    for (const MainSymbol &symbol : known) {
      keep(symbol);
      SymbolId id = empty.getIndex(symbol);
      keep(id);
    }
    return since(start, Symbols);
  });
  measure("find on 4 threads at once", 51, [&] {
    std::barrier ready(5);
    std::vector<double> times(4);
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
      threads.emplace_back([&, t] {
        ready.arrive_and_wait();
        const auto start = Clock::now();
        for (int round = 0; round < 10; ++round) {
          for (const MainSymbol &symbol : known) {
            keep(symbol);
            SymbolId id = table.find(symbol);
            keep(id);
          }
        }
        times[t] = since(start, 10 * Symbols);
      });
    }
    ready.arrive_and_wait();
    for (auto &thread : threads) {
      thread.join();
    }
    return (times[0] + times[1] + times[2] + times[3]) / 4;
  });
}
