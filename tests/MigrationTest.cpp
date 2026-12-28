/*
 * (C) 2020 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_all.hpp>
#include <warabi/Client.hpp>
#include <warabi/Provider.hpp>
#include <remi/remi-server.h>
#include <remi/remi-client.h>
#include <filesystem>
#include "defer.hpp"
#include "configs.hpp"

TEST_CASE("Target migration test", "[migration]") {

    auto target_type = GENERATE(as<std::string>{}, "pmdk", "abtio");
    auto tm_type = std::string{"__default__"};

    CAPTURE(target_type);

    // The migrated target is kept when its provider stops, and REMI
    // refuses to overwrite it, so remove it before and after the test.
    std::filesystem::remove_all("/tmp/warabi-migrated-targets");
    DEFER(std::filesystem::remove_all("/tmp/warabi-migrated-targets"));

    auto pr_config = makeConfigForProvider(target_type, tm_type);

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
    DEFER(engine.finalize());

    remi_client_t remi_client;
    REQUIRE(REMI_SUCCESS == remi_client_init(engine.get_margo_instance(), ABT_IO_INSTANCE_NULL, &remi_client));
    DEFER(remi_client_finalize(remi_client));

    remi_provider_t remi_provider;
    REQUIRE(REMI_SUCCESS == remi_provider_register(engine.get_margo_instance(),
            ABT_IO_INSTANCE_NULL, 3, ABT_POOL_NULL, &remi_provider));

    warabi::Provider provider1(engine, 1, pr_config, engine.get_handler_pool(), remi_client, REMI_PROVIDER_NULL);
    warabi::Provider provider2(engine, 2, "{}", engine.get_handler_pool(), REMI_CLIENT_NULL, remi_provider);
    std::string addr = engine.self();

    SECTION("Fill target, migrate, and read") {
        warabi::Client client(engine);
        std::string addr = engine.self();

        // check that we can already create a TargetHandle for
        // provider 2 but that we cannot do anything with it yet
        auto th2 = client.makeTargetHandle(addr, 2);
        warabi::RegionID rid;
        REQUIRE_THROWS_AS(th2.createAndWrite(&rid, "abcd", 4),
                          warabi::Exception);

        // use provider 1 to create a bunch of regions
        auto data_size = 196;
        auto th1 = client.makeTargetHandle(addr, 1);
        std::vector<warabi::RegionID> regionIDs;
        for(unsigned i=0; i < 16; ++i) {
            std::vector<char> in(data_size);
            for(size_t j = 0; j < in.size(); ++j) in[j] = 'A' + (i+j % 26);

            warabi::RegionID regionID;
            REQUIRE_NOTHROW(th1.createAndWrite(&regionID, in.data(), in.size(), true));
            regionIDs.push_back(regionID);
        }

        // issue a migration from provider 1 to provider 2
        auto migrationOptions = R"({
            "new_root": "/tmp/warabi-migrated-targets",
            "transfer_size": 1024,
            "merge_config": {},
            "remove_source": true
        })";
        REQUIRE_NOTHROW(provider1.migrateTarget(addr, 2, migrationOptions));

        // check that we can read back all the regions from provider 2
        for(unsigned i=0; i < 16; ++i) {
            std::vector<char> out(data_size);
            const warabi::RegionID& regionID = regionIDs[i];
            REQUIRE_NOTHROW(th2.read(regionID, 0, out.data(), out.size()));
            for(size_t j = 0; j < out.size(); ++j)
                REQUIRE(out[j] == 'A' + (i+j % 26));
        }

        // check that we are now not allowed to access provider 1
        REQUIRE_THROWS_AS(th1.createAndWrite(&rid, "abcd", 4),
                          warabi::Exception);
    }
}

TEST_CASE("Migration after accessing the target", "[migration]") {

    // Migrating takes an exclusive lock on the target, so it can only
    // complete if every previous operation has released it exactly once.
    auto target_type = GENERATE(as<std::string>{}, "pmdk", "abtio");
    auto tm_type = GENERATE(as<std::string>{}, "__default__", "pipeline");
    auto operation = GENERATE(as<std::string>{},
            "create", "erase", "create and write", "small write", "large write",
            "large read", "persist", "empty write", "empty read", "failed write");

    CAPTURE(target_type);
    CAPTURE(tm_type);
    CAPTURE(operation);

    std::filesystem::remove_all("/tmp/warabi-migrated-targets");
    DEFER(std::filesystem::remove_all("/tmp/warabi-migrated-targets"));

    auto pr_config = makeConfigForProvider(target_type, tm_type);

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
    DEFER(engine.finalize());

    remi_client_t remi_client;
    REQUIRE(REMI_SUCCESS == remi_client_init(engine.get_margo_instance(), ABT_IO_INSTANCE_NULL, &remi_client));
    DEFER(remi_client_finalize(remi_client));

    remi_provider_t remi_provider;
    REQUIRE(REMI_SUCCESS == remi_provider_register(engine.get_margo_instance(),
            ABT_IO_INSTANCE_NULL, 3, ABT_POOL_NULL, &remi_provider));

    warabi::Provider provider1(engine, 1, pr_config, engine.get_handler_pool(), remi_client, REMI_PROVIDER_NULL);
    warabi::Provider provider2(engine, 2, "{}", engine.get_handler_pool(), REMI_CLIENT_NULL, remi_provider);
    std::string addr = engine.self();

    warabi::Client client(engine);
    auto th1 = client.makeTargetHandle(addr, 1);
    auto th2 = client.makeTargetHandle(addr, 2);
    // larger than the largest buffer of the pipeline transfer manager
    std::vector<char> data(10000, 'A');
    warabi::RegionID regionID;
    // set up a region using the eager path, then send all the
    // following data via bulk transfers
    th1.setEagerWriteThreshold(2*data.size());
    REQUIRE_NOTHROW(th1.createAndWrite(&regionID, data.data(), data.size()));
    th1.setEagerWriteThreshold(0);
    th1.setEagerReadThreshold(0);

    if(operation == "create") {
        warabi::RegionID otherID;
        REQUIRE_NOTHROW(th1.create(&otherID, data.size()));
    } else if(operation == "erase") {
        REQUIRE_NOTHROW(th1.erase(regionID));
    } else if(operation == "small write") {
        REQUIRE_NOTHROW(th1.write(regionID, 0, data.data(), 16));
    } else if(operation == "large write") {
        REQUIRE_NOTHROW(th1.write(regionID, 0, data.data(), data.size()));
    } else if(operation == "large read") {
        REQUIRE_NOTHROW(th1.read(regionID, 0, data.data(), data.size()));
    } else if(operation == "create and write") {
        REQUIRE_NOTHROW(th1.createAndWrite(&regionID, data.data(), data.size()));
    } else if(operation == "persist") {
        REQUIRE_NOTHROW(th1.persist(regionID, 0, data.size()));
    } else if(operation == "empty write" || operation == "empty read") {
        // the abtio backend aborts on empty requests with the default
        // transfer manager, which is unrelated to locking
        if(target_type == "abtio" && tm_type == "__default__") return;
        // request with no data to transfer (client-side pointers cannot
        // be used here, as they would require an empty bulk handle)
        auto bulk = engine.expose({{data.data(), data.size()}}, thallium::bulk_mode::read_write);
        std::vector<std::pair<size_t, size_t>> segments{{0, 0}};
        if(operation == "empty write")
            REQUIRE_NOTHROW(th1.write(regionID, segments, bulk, "", 0));
        else
            REQUIRE_NOTHROW(th1.read(regionID, segments, bulk, "", 0));
    } else if(operation == "failed write") {
        // out of bounds
        REQUIRE_THROWS_AS(th1.write(regionID, 1 << 20, data.data(), data.size()),
                          warabi::Exception);
    }

    auto migrationOptions = R"({
        "new_root": "/tmp/warabi-migrated-targets",
        "remove_source": true
    })";
    REQUIRE_NOTHROW(provider1.migrateTarget(addr, 2, migrationOptions));
    REQUIRE_NOTHROW(th2.create(&regionID, 16));
}
