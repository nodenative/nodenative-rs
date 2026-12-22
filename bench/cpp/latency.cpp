// The cost of measuring latencies on the hot path in the C++ nodenative: the same cases and the same harness as
// crates/core/benches/latency.rs. Built and run by bench/compare.sh.
#include <native/util/CpuTicks.hpp>
#include <native/util/LatencyReporter.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string_view>
#include <thread>
#include <vector>

using namespace native::util;

namespace {

constexpr uint64_t Operations = 100'000; // in a sample
constexpr int Samples = 201;
using Clock = std::chrono::steady_clock;

template <typename T> void keep(const T &value) { asm volatile("" : : "r"(&value) : "memory"); }

bool skip(const char *name) {
  const char *only = std::getenv("CASE");
  return only != nullptr && std::string_view(name).find(only) == std::string_view::npos;
}

template <typename F> void measure(const char *name, int samples, F sample) {
  if (skip(name)) {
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

/// The time of one of Operations calls of f, with the index of the call
template <typename F> double each(F f) {
  const auto start = Clock::now();
  for (uint64_t i = 0; i < Operations; ++i) {
    f(i);
  }
  return double(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()) /
         double(Operations);
}

/// Latencies from 100 ticks to 1 million, about log-normal, so that a record touches many buckets
std::unique_ptr<std::array<uint64_t, 4096>> latencies() {
  auto values = std::make_unique<std::array<uint64_t, 4096>>();
  uint64_t state = 88172645463325252ull;
  for (uint64_t &value : *values) {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    value = uint64_t(100) << (state % 14);
    value += state % value;
  }
  return values;
}

/// Records the latencies, while another thread collects every millisecond if collecting; checks that every latency
/// was collected
void record(const char *name, bool collecting) {
  if (skip(name)) {
    return;
  }
  const auto values = latencies();
  LatencyReporter reporter;
  std::atomic<bool> done{false};
  std::thread collector;
  if (collecting) {
    collector = std::thread([&] {
      while (!done.load(std::memory_order_relaxed)) {
        reporter.collect();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    });
  }
  uint64_t runs = 0;
  measure(name, Samples, [&] {
    ++runs;
    return each([&](uint64_t i) { reporter.record((*values)[i & 4095]); });
  });
  done = true;
  if (collector.joinable()) {
    collector.join();
  }
  // The last interval: this thread records, so it answers
  reporter.collect();
  reporter.service();
  reporter.collect();
  reporter.service();
  reporter.collect();
  if (reporter.collected() != runs * Operations) {
    std::fprintf(stderr, "%s: lost records, %llu of %llu\n", name, (unsigned long long)reporter.collected(),
                 (unsigned long long)(runs * Operations));
    std::exit(1);
  }
}

} // namespace

int main() {
  measure("read the cpu ticks", Samples, [] {
    return each([](uint64_t) {
      const uint64_t ticks = cpuTicks();
      keep(ticks);
    });
  });
  measure("read the monotonic clock", Samples, [] {
    return each([](uint64_t) {
      const auto now = Clock::now();
      keep(now);
    });
  });
  record("record", false);
  record("record, collect every 1 ms", true);
  const auto values = latencies();
  LatencyReporter nanos;
  measure("record nanos", Samples, [&] { return each([&](uint64_t i) { nanos.recordNanos((*values)[i & 4095] / 4); }); });
  LatencyReporter since;
  measure("record since cpu ticks", Samples, [&] { return each([&](uint64_t) { since.recordSince(cpuTicks()); }); });
  return 0;
}
