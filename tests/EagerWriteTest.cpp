/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_all.hpp>
#include <warabi/Client.hpp>
#include <warabi/Provider.hpp>
#include <warabi/Result.hpp>
#include <thallium.hpp>
#include <thallium/serialization/stl/array.hpp>
#include <thallium/serialization/stl/pair.hpp>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/vector.hpp>
#include <algorithm>
#include <limits>
#include "defer.hpp"
#include "configs.hpp"

TEST_CASE("Eager writes with too little data are rejected", "[eager]") {

    auto target_type = GENERATE(as<std::string>{}, "memory", "pmdk", "abtio");
    CAPTURE(target_type);

    auto pr_config = makeConfigForProvider(target_type, "__default__");

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
    DEFER(engine.finalize());

    warabi::Provider provider(engine, 42, pr_config);

    warabi::Client client(engine);
    std::string addr = engine.self();

    auto th = client.makeTargetHandle(addr, 42);
    th.setEagerReadThreshold(128);
    th.setEagerWriteThreshold(128);

    std::vector<char> content(64, 'a');
    warabi::RegionID region;
    REQUIRE_NOTHROW(th.createAndWrite(&region, content.data(), content.size()));

    // The client library always sends as much data as the segments require,
    // so the RPC has to be sent by hand. A std::vector<char> has the same
    // representation on the wire as the buffer expected by the provider.
    auto rpc = engine.define("warabi_write_eager");
    auto ph = thallium::provider_handle{engine.lookup(addr), 42};
    const std::vector<char> data(8, 'b');
    using Segments = std::vector<std::pair<size_t, size_t>>;
    constexpr size_t huge = std::numeric_limits<size_t>::max() - 7;

    const std::vector<Segments> invalid = {
        {{0, 9}},
        {{0, 32}},
        {{0, 8}, {8, 8}},
        // the sum of these sizes overflows to 0
        {{0, huge}, {0, 8}}
    };
    for(const auto& segments : invalid) {
        CAPTURE(segments.size(), segments[0].second);
        warabi::Result<bool> result = rpc.on(ph)(region, segments, data, false);
        REQUIRE_FALSE(result.success());
    }

    // the region has not been modified
    std::vector<char> out(content.size());
    REQUIRE_NOTHROW(th.read(region, 0, out.data(), out.size()));
    REQUIRE(out == content);

    // a buffer covering all the segments is accepted
    warabi::Result<bool> result = rpc.on(ph)(region, Segments{{0, 4}, {8, 4}}, data, false);
    REQUIRE(result.success());
    std::fill(content.begin(), content.begin() + 4, 'b');
    std::fill(content.begin() + 8, content.begin() + 12, 'b');
    REQUIRE_NOTHROW(th.read(region, 0, out.data(), out.size()));
    REQUIRE(out == content);
}

TEST_CASE("Eager buffers declaring more data than sent are rejected", "[eager]") {

    auto target_type = GENERATE(as<std::string>{}, "memory", "pmdk", "abtio");
    auto remote      = GENERATE(false, true);
    CAPTURE(target_type, remote);

    auto pr_config = makeConfigForProvider(target_type, "__default__");

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE, true);
    DEFER(engine.finalize());
    auto other = thallium::engine("na+sm", THALLIUM_SERVER_MODE, true);
    DEFER(other.finalize());

    warabi::Provider provider(engine, 42, pr_config);

    // the client is either in the same margo instance or in a different one
    auto& client_engine = remote ? other : engine;
    warabi::Client client(client_engine);
    std::string addr = engine.self();

    auto th = client.makeTargetHandle(addr, 42);
    th.setEagerReadThreshold(1 << 20);
    th.setEagerWriteThreshold(1 << 20);

    // larger than Mercury's eager message size, so the request overflows it
    const std::vector<char> large(100000, 'c');
    std::vector<char> large_out(large.size());
    warabi::RegionID large_region;
    REQUIRE_NOTHROW(th.createAndWrite(&large_region, large.data(), large.size()));
    REQUIRE_NOTHROW(th.write(large_region, 0, large.data(), large.size()));
    REQUIRE_NOTHROW(th.read(large_region, 0, large_out.data(), large_out.size()));
    REQUIRE(large_out == large);

    std::vector<char> content(64, 'a');
    warabi::RegionID region;
    REQUIRE_NOTHROW(th.createAndWrite(&region, content.data(), content.size()));

    // Send the size of a buffer without (all of) its data.
    auto write_rpc  = client_engine.define("warabi_write_eager");
    auto create_rpc = client_engine.define("warabi_create_write_eager");
    auto ph = thallium::provider_handle{client_engine.lookup(addr), 42};
    using Segments = std::vector<std::pair<size_t, size_t>>;
    constexpr size_t huge = std::numeric_limits<size_t>::max() - 7;

    for(size_t size : {size_t{8}, size_t{64}, size_t{100000}, huge}) {
        CAPTURE(size);
        const Segments segments = {{0, std::min(size, content.size())}};
        warabi::Result<bool> result = write_rpc.on(ph)(region, segments, size, false);
        REQUIRE_FALSE(result.success());
        warabi::Result<warabi::RegionID> created = create_rpc.on(ph)(size, false);
        REQUIRE_FALSE(created.success());
    }

    // only part of the declared data is sent
    const uint64_t partial = 0;
    warabi::Result<bool> result = write_rpc.on(ph)(
        region, Segments{{0, 16}}, size_t{16}, partial, false);
    REQUIRE_FALSE(result.success());

    // the region has not been modified
    std::vector<char> out(content.size());
    REQUIRE_NOTHROW(th.read(region, 0, out.data(), out.size()));
    REQUIRE(out == content);
}
