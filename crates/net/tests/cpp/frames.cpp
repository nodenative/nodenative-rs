// Prints the frames that the C++ nodenative writes, in hex, one per line: crates/net/tests/wire.rs checks that the
// Rust frames are the same bytes. Build and run it from the root of this repo, with ../nodenative next to it:
//   clang++ -std=c++23 -I../nodenative/include crates/net/tests/cpp/frames.cpp ../nodenative/src/engine/Wire.cpp \
//     -o "$TMPDIR/frames" && "$TMPDIR/frames"
#include "native/engine/Wire.hpp"

#include <cstdio>

using namespace native::engine;

namespace {

void print(const char *what, const std::string &frame) {
  std::printf("%s ", what);
  for (const char c : frame) {
    std::printf("%02x", static_cast<unsigned char>(c));
  }
  std::printf("\n");
}

} // namespace

int main() {
  std::string out;
  wire::appendHello(out, 0x0102030405060708, "feed", 9002);
  print("hello", out);

  // With the levels of the publisher's symbol type: an option, a stock, the name, which tells the symbols apart
  const SymbolLevel levels[] = {
      {typeIdOf("h.Option"), 1, 96}, {typeIdOf("h.Stock"), 2, 88}, {typeIdOf("main"), 1, 64}};
  out.clear();
  wire::appendHello(out, 0x0102030405060708, "feed", 9002, levels, 2);
  print("hello-levels", out);

  // md.Book version 2: a struct of 40 bytes, 2 arrays with their descriptors at 8
  RecordInfo info{};
  info.id = typeIdOf("md.Book");
  info.type = "md.Book";
  info.version = 2;
  info.size = 40;
  info.dims = 2;
  info.dimsOffset = 8;
  out.clear();
  wire::appendName(out, 3, "Books", info);
  print("name", out);

  // With the tables of its SymbolRef fields: a stock in the struct, a fixed array of two links in the elements of its
  // first array; the links name links
  wire::NameRefsOut refs;
  refs.refs = {{8, 1, -1, 0}, {24, 2, 0, 1}};
  refs.tables = {{typeIdOf("h.Stock"), 0, 2, 1, 0, 0}, {wire::refFramesType(typeIdOf("x.Link")), 2, 2, 1, 0, 1}};
  refs.tableRefs = {{72, 1, -1, 1}};
  refs.levels = {levels[1], levels[2], {typeIdOf("x.Link"), 1, 80}, {typeIdOf("x.Node"), 1, 72}};
  out.clear();
  wire::appendName(out, 3, "Books", info, &refs);
  print("name-refs", out);

  const uint64_t record[3] = {7, 8, 9};
  out.clear();
  wire::appendSymbol(out, 12, info, record, 20);
  print("symbol", out);

  // Its struct filled up to 16 bytes, by a table that adds symbols by levels
  out.clear();
  wire::appendSymbol(out, 12, info, record, 20, 16);
  print("symbol-filled", out);

  // Of a table that only SymbolRef fields name
  out.clear();
  wire::appendSymbol(out, 12, info, record, 20, 16, wire::refFramesType(info.id));
  print("symbol-ref", out);

  out.clear();
  wire::appendMessage(out, 1000, 3, 12, record, 24, wire::Conflated);
  print("message", out);

  out.clear();
  wire::appendMessage(out, 1001, 3, wire::NoSymbol, record, 4);
  print("message-no-symbol", out);

  out.clear();
  wire::appendHeartbeat(out, 1001);
  print("heartbeat", out);

  out.clear();
  wire::appendSnapshot(out);
  print("snapshot", out);

  // The message from its byte 16, in a Part of at most 48 bytes: 16 bytes of it
  std::string whole;
  wire::appendMessage(whole, 1000, 3, 12, record, 24, wire::Conflated);
  out.clear();
  wire::appendPart(out, 5, std::as_bytes(std::span(whole)), 16, 48);
  print("part", out);
  return 0;
}
