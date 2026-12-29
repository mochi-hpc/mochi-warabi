/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_all.hpp>
#include <warabi/Client.hpp>
#include <warabi/Provider.hpp>
#include <nlohmann/json.hpp>
#include <limits>
#include "defer.hpp"
#include "configs.hpp"

using json = nlohmann::json;

TEST_CASE("The size of new regions can be limited", "[max_region_size]") {

    auto target_type = GENERATE(as<std::string>{}, "memory", "pmdk", "abtio");
    auto tm_type = GENERATE(as<std::string>{}, "__default__", "pipeline");

    CAPTURE(target_type);
    CAPTURE(tm_type);

    constexpr size_t limit = 64;
    auto pr_config = json::parse(makeConfigForProvider(target_type, tm_type));
    pr_config["max_region_size"] = limit;

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
    DEFER(engine.finalize());

    warabi::Provider provider(engine, 42, pr_config.dump());
    REQUIRE(json::parse(provider.getConfig())["max_region_size"] == limit);

    warabi::Client client(engine);
    std::string addr = engine.self();

    auto th = client.makeTargetHandle(addr, 42);

    // a threshold of 0 forces the bulk path, 128 the eager path
    size_t eager_threshold = GENERATE(0, 128);
    CAPTURE(eager_threshold);
    th.setEagerReadThreshold(eager_threshold);
    th.setEagerWriteThreshold(eager_threshold);

    std::vector<char> data(limit + 1, 'a');
    warabi::RegionID region;

    // a region of exactly the maximum size can be created
    REQUIRE_NOTHROW(th.create(&region, limit));
    REQUIRE_NOTHROW(th.write(region, 0, data.data(), limit));
    REQUIRE_NOTHROW(th.createAndWrite(&region, data.data(), limit));
    std::vector<char> out(limit);
    REQUIRE_NOTHROW(th.read(region, 0, out.data(), out.size()));
    REQUIRE(out == std::vector<char>(limit, 'a'));

    // anything larger is rejected
    const auto untouched = region;
    for(size_t size : {limit + 1, std::numeric_limits<size_t>::max()}) {
        CAPTURE(size);
        REQUIRE_THROWS_WITH(th.create(&region, size),
            Catch::Matchers::ContainsSubstring("max_region_size"));
        warabi::AsyncRequest req;
        REQUIRE_NOTHROW(th.create(&region, size, &req));
        REQUIRE_THROWS_AS(req.wait(), warabi::Exception);
        REQUIRE(region == untouched);
    }

    REQUIRE_THROWS_WITH(th.createAndWrite(&region, data.data(), data.size()),
        Catch::Matchers::ContainsSubstring("max_region_size"));
    warabi::AsyncRequest req;
    REQUIRE_NOTHROW(th.createAndWrite(&region, data.data(), data.size(), false, &req));
    REQUIRE_THROWS_AS(req.wait(), warabi::Exception);
    REQUIRE(region == untouched);
}

TEST_CASE("Region sizes are not limited by default", "[max_region_size]") {

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
    DEFER(engine.finalize());

    warabi::Provider provider(engine, 42, makeConfigForProvider("memory", "__default__"));
    REQUIRE(!json::parse(provider.getConfig()).contains("max_region_size"));

    warabi::Client client(engine);
    std::string addr = engine.self();
    auto th = client.makeTargetHandle(addr, 42);

    warabi::RegionID region;
    REQUIRE_NOTHROW(th.create(&region, 64*1024*1024));
}

TEST_CASE("Invalid values of max_region_size are rejected", "[max_region_size]") {

    auto value = GENERATE(as<std::string>{}, "0", "-1", "1.5", "\"64\"", "null");
    CAPTURE(value);

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
    DEFER(engine.finalize());

    auto config = R"({"target":{"type":"memory"},"max_region_size":)" + value + "}";
    REQUIRE_THROWS_AS(warabi::Provider(engine, 42, config), warabi::Exception);
}
