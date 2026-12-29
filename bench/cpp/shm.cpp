// The cost of adding and filling symbols in a table in shared memory, in the C++ nodenative, next to the same table
// without: the same cases and the same harness as crates/shm/benches/shm.rs. Built and run by bench/compare.sh.
#include <native/engine/SharedMemory.hpp>
#include <native/engine/Symbol.hpp>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <string_view>
#include <unistd.h>
#include <utility>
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

struct BenchStock {
  NN_SYM("bench.Stock", 1)
  MainSymbol h;
  uint32_t currency;
  uint32_t lotSize;
};

/// A table of 3 levels: main, stock, option
struct BenchOption {
  NN_SYM("bench.Option", 1)
  BenchStock h;
  int64_t strike;
};

/// A store of info, in shm if not null
std::unique_ptr<SymbolStore> store(const RecordInfo &info, SharedMemory *shm) {
  const uint32_t dims[MaxDims] = {};
  return std::make_unique<SymbolStore>(info, Capacity, dims, shm);
}

/// The option of a name, with all its fields
BenchOption option(const MainSymbol &name) {
  BenchOption option{};
  option.h.h = name;
  option.h.currency = 840;
  option.h.lotSize = 100;
  option.strike = 150;
  return option;
}

template <typename F> void measure(const std::string &name, int samples, F sample) {
  const char *only = std::getenv("CASE");
  if (only != nullptr && name.find(only) == std::string::npos) {
    return;
  }
  sample(); // warm up
  std::vector<double> times;
  for (int i = 0; i < samples; ++i) {
    times.push_back(sample());
  }
  std::ranges::sort(times);
  std::printf("%s\t%.2f\t%.2f\t%.2f\n", name.c_str(), times[0], times[samples / 2], times[samples * 99 / 100]);
}

double since(Clock::time_point start, uint64_t count) {
  return double(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()) / double(count);
}

} // namespace

int main() {
  // In the default folder: /dev/shm on Linux, $TMPDIR on macOS
  SharedMemory memory("nn-bench-" + std::to_string(getpid()));
  const std::vector<MainSymbol> known = names(Symbols, "SYM");
  std::vector<BenchOption> optionKeys;
  for (const MainSymbol &symbol : known) {
    optionKeys.push_back(option(symbol));
  }
  for (auto [shared, shm] : {std::pair<const char *, SharedMemory *>{"", nullptr}, {", in shared memory", &memory}}) {
    measure(std::string("get_index of a new symbol") + shared, 51, [&] {
      auto fresh = store(symInfo<MainSymbol>(), shm);
      SymbolTable<MainSymbol> empty(*fresh);
      const auto start = Clock::now();
      for (const MainSymbol &symbol : known) {
        keep(symbol);
        SymbolId id = empty.getIndex(symbol);
        keep(id);
      }
      return since(start, Symbols);
    });
    measure(std::string("get_index that fills the levels a parent added") + shared, 51, [&] {
      auto fresh = store(symInfo<BenchOption>(), shm);
      SymbolTable<MainSymbol> names(*fresh);
      for (const MainSymbol &symbol : known) {
        names.getIndex(symbol);
      }
      SymbolTable<BenchOption> options(*fresh);
      const auto start = Clock::now();
      for (const BenchOption &key : optionKeys) {
        keep(key);
        SymbolId id = options.getIndex(key);
        keep(id);
      }
      return since(start, Symbols);
    });
  }
}
