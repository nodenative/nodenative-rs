// The cost of matching URI templates on paths in the C++ nodenative: the same cases and the same harness as
// crates/http/benches/uri_template.rs. Built and run by bench/compare.sh, with RE2 as nodenative's CMake builds it.
#include <native/UriTemplate.hpp>
#include <native/UriTemplateFormat.hpp>
#include <native/UriTemplateValue.hpp>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <vector>

using native::UriTemplate;
using native::UriTemplateFormat;
using native::UriTemplateValue;
using End = UriTemplate::End;

namespace {

constexpr uint32_t Calls = 10'000;
using Clock = std::chrono::steady_clock;

template <typename T> void keep(const T &value) { asm volatile("" : : "r"(&value) : "memory"); }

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

/// The time of one call of f
template <typename F> double each(F f) {
  const auto start = Clock::now();
  for (uint32_t i = 0; i < Calls; ++i) {
    f();
  }
  return double(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()) / double(Calls);
}

void check(bool matched, const char *name) {
  if (!matched) {
    std::fprintf(stderr, "%s: no match\n", name);
    std::exit(1);
  }
}

/// Matches a template on a path, without values
void matching(const char *name, const UriTemplate &uriTemplate, std::string_view path, End end) {
  size_t length = 0;
  check(uriTemplate.match(path, end, length), name);
  measure(name, 201, [&] {
    return each([&] {
      keep(path);
      bool matched = uriTemplate.match(path, end, length);
      keep(matched);
      keep(length);
    });
  });
}

/// Matches a template on a path, with values: one value for all the calls, as a server keeps one per request
void extracting(const char *name, const UriTemplate &uriTemplate, std::string_view path, End end) {
  size_t length = 0;
  UriTemplateValue values;
  check(uriTemplate.match(path, end, length, &values), name);
  measure(name, 201, [&] {
    return each([&] {
      keep(path);
      bool matched = uriTemplate.match(path, end, length, &values);
      keep(matched);
      keep(values);
    });
  });
}

} // namespace

int main() {
  UriTemplateFormat::AddGlobalFormat("Airport", "[A-Z]{3}");
  UriTemplateFormat::AddGlobalFormat("Leg", "{from:Airport}-{to:Airport}");
  const UriTemplate literal("/api/orders"), users("/users/{id}/roles"), two("/{a}-{b}"), flights("/flights/{leg:Leg}");
  std::vector<UriTemplate> routes;
  for (int i = 0; i < 20; ++i) {
    routes.emplace_back("/r" + std::to_string(i) + "/{id}");
  }

  matching("literal, segments", literal, "/api/orders/42", End::Segments);
  matching("simple, match", users, "/users/42/roles", End::Whole);
  extracting("simple, extract", users, "/users/42/roles", End::Whole);
  extracting("simple, extract, backtracking", two, "/x-y-z", End::Whole);
  matching("regex, match", flights, "/flights/LHR-JFK", End::Whole);
  extracting("regex, extract", flights, "/flights/LHR-JFK", End::Whole);
  measure("20 routes on a path", 201, [&] {
    return each([&] {
      keep(routes);
      for (const UriTemplate &route : routes) {
        std::string_view path = "/r19/7";
        keep(path);
        size_t length = 0;
        bool matched = route.match(path, End::Whole, length);
        keep(matched);
      }
    });
  });
}
