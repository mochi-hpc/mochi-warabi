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
