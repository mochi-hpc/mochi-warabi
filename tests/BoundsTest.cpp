/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_all.hpp>
#include <warabi/Client.hpp>
#include <warabi/Provider.hpp>
#include <limits>
#include "defer.hpp"
#include "configs.hpp"

TEST_CASE("Accesses outside of a region are rejected", "[bounds]") {

    auto target_type = GENERATE(as<std::string>{}, "memory", "pmdk", "abtio");
    auto tm_type = GENERATE(as<std::string>{}, "__default__", "pipeline");

    CAPTURE(target_type);
    CAPTURE(tm_type);

    auto pr_config = makeConfigForProvider(target_type, tm_type);

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
    DEFER(engine.finalize());

    warabi::Provider provider(engine, 42, pr_config);

    warabi::Client client(engine);
    std::string addr = engine.self();

    auto th = client.makeTargetHandle(addr, 42);

    // a threshold of 0 forces the bulk path, 128 the eager path
    size_t eager_threshold = GENERATE(0, 128);
    CAPTURE(eager_threshold);
    th.setEagerReadThreshold(eager_threshold);
    th.setEagerWriteThreshold(eager_threshold);

    constexpr size_t region_size = 64;
    constexpr size_t huge = std::numeric_limits<size_t>::max() - 7;

    std::vector<char> a(region_size, 'a');
    std::vector<char> b(region_size, 'b');
    warabi::RegionID regionA, regionB;
    REQUIRE_NOTHROW(th.createAndWrite(&regionA, a.data(), a.size()));
    REQUIRE_NOTHROW(th.createAndWrite(&regionB, b.data(), b.size()));

    std::vector<char> in(16, 'z');
    std::vector<char> out(16, 'x');
    const std::vector<char> untouched = out;

    // Offsets that are out of bounds for every backend. pmdk only knows the
    // usable size of an allocation, which may be larger than what was requested,
    // hence the large offset.
    std::vector<size_t> offsets = {4096, huge};
    // memory and abtio know the exact size of the region: check accesses that
    // start right at its end or straddle it
    if(target_type != "pmdk") {
        offsets.push_back(region_size);
        offsets.push_back(region_size - 8);
    }

    for(auto offset : offsets) {
        CAPTURE(offset);
        REQUIRE_THROWS_AS(th.write(regionA, offset, in.data(), in.size()), warabi::Exception);
        REQUIRE_THROWS_AS(th.read(regionA, offset, out.data(), out.size()), warabi::Exception);
        REQUIRE(out == untouched);
        // only pmdk uses the offsets when persisting
        if(target_type == "pmdk")
            REQUIRE_THROWS_AS(th.persist(regionA, offset, in.size()), warabi::Exception);
    }

    // one bad segment causes the whole request to be rejected
    std::vector<std::pair<size_t, size_t>> segments = {{0, 8}, {4096, 8}};
    if(target_type == "pmdk")
        REQUIRE_THROWS_AS(th.persist(regionA, segments), warabi::Exception);
    if(tm_type == "__default__") {
        REQUIRE_THROWS_AS(th.write(regionA, segments, in.data()), warabi::Exception);
        REQUIRE_THROWS_AS(th.read(regionA, segments, out.data()), warabi::Exception);
        REQUIRE(out == untouched);
    }

    // neither region has been modified
    std::vector<char> content(region_size);
    REQUIRE_NOTHROW(th.read(regionA, 0, content.data(), content.size()));
    REQUIRE(content == a);
    REQUIRE_NOTHROW(th.read(regionB, 0, content.data(), content.size()));
    REQUIRE(content == b);

    // the end of a region remains accessible
    REQUIRE_NOTHROW(th.write(regionA, region_size - in.size(), in.data(), in.size()));
    REQUIRE_NOTHROW(th.read(regionA, region_size - out.size(), out.data(), out.size()));
    REQUIRE(out == in);

    // an erased memory region no longer has any content to access
    if(target_type == "memory") {
        REQUIRE_NOTHROW(th.erase(regionA));
        REQUIRE_THROWS_AS(th.read(regionA, 0, out.data(), out.size()), warabi::Exception);
        REQUIRE_THROWS_AS(th.write(regionA, 0, in.data(), in.size()), warabi::Exception);
    }
}

TEST_CASE("Requests larger than a region are rejected", "[bounds]") {

    auto target_type = GENERATE(as<std::string>{}, "memory", "pmdk", "abtio");
    auto tm_type = GENERATE(as<std::string>{}, "__default__", "pipeline");

    CAPTURE(target_type);
    CAPTURE(tm_type);

    auto pr_config = makeConfigForProvider(target_type, tm_type);

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
    DEFER(engine.finalize());

    warabi::Provider provider(engine, 42, pr_config);

    warabi::Client client(engine);
    std::string addr = engine.self();

    auto th = client.makeTargetHandle(addr, 42);

    constexpr size_t region_size = 64;
    constexpr size_t huge = std::numeric_limits<size_t>::max() / 2;
    // the largest possible threshold forces the eager path, 0 the bulk path
    constexpr size_t always_eager = std::numeric_limits<size_t>::max();

    std::vector<char> a(region_size, 'a');
    warabi::RegionID region;
    REQUIRE_NOTHROW(th.createAndWrite(&region, a.data(), a.size()));

    // pmdk only knows the usable size of an allocation, which may be larger
    // than what was requested
    const size_t too_many = target_type == "pmdk" ? 1024 : 2;
    std::vector<std::pair<size_t, size_t>> repeated(too_many, {0, region_size});
    // these sizes add up to 8 once truncated to a size_t
    std::vector<std::pair<size_t, size_t>> overflowing = {{0, huge}, {0, huge}, {0, 10}};
    std::vector<char> out(too_many * region_size, 'x');
    const std::vector<char> untouched = out;

    // eager read: the provider must not allocate a buffer for these
    th.setEagerReadThreshold(always_eager);
    REQUIRE_THROWS_AS(th.read(region, 0, out.data(), huge), warabi::Exception);
    REQUIRE_THROWS_AS(th.read(region, repeated, out.data()), warabi::Exception);
    REQUIRE_THROWS_AS(th.read(region, overflowing, out.data()), warabi::Exception);
    REQUIRE(out == untouched);

    // bulk read and write: the pipeline must not split these into chunks
    th.setEagerReadThreshold(0);
    th.setEagerWriteThreshold(0);
    auto bulk = engine.expose({{out.data(), out.size()}}, thallium::bulk_mode::read_write);
    REQUIRE_THROWS_AS(th.read(region, 0, bulk, "", 0, huge), warabi::Exception);
    REQUIRE_THROWS_AS(th.write(region, 0, bulk, "", 0, huge), warabi::Exception);
    REQUIRE_THROWS_AS(th.read(region, repeated, bulk, "", 0), warabi::Exception);
    REQUIRE_THROWS_AS(th.write(region, repeated, bulk, "", 0), warabi::Exception);
    REQUIRE(out == untouched);

    // the region remains accessible, including with several segments
    std::vector<std::pair<size_t, size_t>> halves = {{32, 32}, {0, 32}};
    std::vector<char> content(region_size);
    REQUIRE_NOTHROW(th.read(region, halves, content.data()));
    REQUIRE(content == a);
}
