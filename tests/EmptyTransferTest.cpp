/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_all.hpp>
#include <warabi/Client.hpp>
#include <warabi/Provider.hpp>
#include "defer.hpp"
#include "configs.hpp"

TEST_CASE("Empty reads and writes", "[empty]") {

    auto target_type = GENERATE(as<std::string>{}, "memory", "pmdk", "abtio");
    auto tm_type = GENERATE(as<std::string>{}, "__default__", "pipeline");
    // with a threshold of 0 nothing is supposed to be sent eagerly
    auto threshold = GENERATE(0, 128);

    CAPTURE(target_type);
    CAPTURE(tm_type);
    CAPTURE(threshold);

    auto pr_config = makeConfigForProvider(target_type, tm_type);

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
    DEFER(engine.finalize());

    warabi::Provider provider(engine, 42, pr_config);

    warabi::Client client(engine);
    std::string addr = engine.self();

    auto th = client.makeTargetHandle(addr, 42);
    th.setEagerReadThreshold(threshold);
    th.setEagerWriteThreshold(threshold);

    std::vector<char> in(64, 'A');
    std::vector<char> out(64, 'B');

    warabi::RegionID regionID;
    REQUIRE_NOTHROW(th.create(&regionID, in.size()));
    REQUIRE_NOTHROW(th.write(regionID, 0, in.data(), in.size()));

    SECTION("From and to local memory") {
        REQUIRE_NOTHROW(th.write(regionID, 0, in.data(), 0, true));
        REQUIRE_NOTHROW(th.write(regionID, {}, in.data()));
        REQUIRE_NOTHROW(th.read(regionID, 0, out.data(), 0));
        REQUIRE_NOTHROW(th.read(regionID, {}, out.data()));

        warabi::AsyncRequest req;
        REQUIRE_NOTHROW(th.write(regionID, 0, in.data(), 0, false, &req));
        REQUIRE_NOTHROW(req.wait());
        REQUIRE_NOTHROW(th.read(regionID, 0, out.data(), 0, &req));
        REQUIRE_NOTHROW(req.wait());

        // pmdk cannot allocate empty regions
        if(target_type != "pmdk") {
            warabi::RegionID emptyID;
            REQUIRE_NOTHROW(th.createAndWrite(&emptyID, in.data(), 0));
        }
    }

    SECTION("With a bulk handle") {
        auto bulk = engine.expose({{out.data(), out.size()}},
                                  thallium::bulk_mode::read_write);
        REQUIRE_NOTHROW(th.write(regionID, 0, bulk, "", 0, 0, true));
        REQUIRE_NOTHROW(th.read(regionID, 0, bulk, "", 0, 0));
        REQUIRE_NOTHROW(th.write(regionID, {}, bulk, "", 0));
        REQUIRE_NOTHROW(th.read(regionID, {}, bulk, "", 0));

        if(target_type != "pmdk") {
            warabi::RegionID emptyID;
            REQUIRE_NOTHROW(th.createAndWrite(&emptyID, bulk, "", 0, 0));
        }
    }

    // nothing was transferred and the provider still works
    REQUIRE(out == std::vector<char>(64, 'B'));
    REQUIRE_NOTHROW(th.read(regionID, 0, out.data(), out.size()));
    REQUIRE(out == in);
}
