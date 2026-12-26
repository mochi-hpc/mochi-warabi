/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_all.hpp>
#include <warabi/Client.hpp>
#include <warabi/Provider.hpp>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>
#include "defer.hpp"

TEST_CASE("Targets survive their provider", "[persistence]") {

    auto target_type = GENERATE(as<std::string>{}, "pmdk", "abtio");
    CAPTURE(target_type);

    const std::string path = "/tmp/warabi-persistence-test-" + target_type + ".dat";
    std::filesystem::remove(path);
    DEFER(std::filesystem::remove(path));

    const std::string create_option = target_type == "pmdk"
        ? R"("create_if_missing_with_size": 10485760)"
        : R"("create_if_missing": true)";
    const std::string create_config =
        R"({"target": {"type": ")" + target_type + R"(", "config": {"path": ")"
        + path + R"(", )" + create_option + "}}}";
    const std::string open_config =
        R"({"target": {"type": ")" + target_type + R"(", "config": {"path": ")"
        + path + R"("}}})";

    const std::string content = "this data must survive the provider";
    warabi::RegionID region_id;

    auto write = [&](const thallium::engine& engine) {
        warabi::Client client(engine);
        std::string addr = engine.self();
        auto th = client.makeTargetHandle(addr, 1);
        th.createAndWrite(&region_id, content.data(), content.size(), true);
    };

    auto check = [&](const thallium::engine& engine) {
        warabi::Client client(engine);
        std::string addr = engine.self();
        auto th = client.makeTargetHandle(addr, 1);
        std::vector<char> out(content.size());
        REQUIRE_NOTHROW(th.read(region_id, 0, out.data(), out.size()));
        REQUIRE(std::string(out.begin(), out.end()) == content);
    };

    SECTION("Destroying the provider") {
        auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
        DEFER(engine.finalize());
        {
            warabi::Provider provider(engine, 1, create_config);
            REQUIRE_NOTHROW(write(engine));
        }
        REQUIRE(std::filesystem::exists(path));

        warabi::Provider provider(engine, 1, open_config);
        check(engine);
    }

    SECTION("Finalizing the engine") {
        std::optional<warabi::Provider> provider;
        {
            auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
            DEFER(engine.finalize());
            provider.emplace(engine, 1, create_config);
            REQUIRE_NOTHROW(write(engine));
        }
        provider.reset();
        REQUIRE(std::filesystem::exists(path));

        auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE);
        DEFER(engine.finalize());
        warabi::Provider reopened(engine, 1, open_config);
        check(engine);
    }
}
