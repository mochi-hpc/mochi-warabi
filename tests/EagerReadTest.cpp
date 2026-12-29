/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_all.hpp>
#include <warabi/Client.hpp>
#include <warabi/Exception.hpp>
#include <thallium.hpp>
#include <thallium/serialization/stl/array.hpp>
#include <thallium/serialization/stl/pair.hpp>
#include <thallium/serialization/stl/vector.hpp>
#include <limits>
#include "defer.hpp"

namespace {

// Response to read_eager: a successful result, the declared size of
// the buffer, and the data actually sent, which may be of another size.
struct Response {

    size_t declared;
    size_t sent;

    template<typename Archive>
    void save(Archive& ar) const {
        bool success = true;
        ar & success;
        size_t size = declared;
        ar & size;
        std::vector<char> data(sent, 'b');
        if(sent) ar.write(data.data(), sent);
    }
};

}

TEST_CASE("Eager read responses of the wrong size are rejected", "[eager]") {

    constexpr size_t huge = std::numeric_limits<size_t>::max() - 7;

    // requested size, declared size, size of the data sent
    auto sizes = GENERATE_COPY(table<size_t, size_t, size_t>({
        {64, 64, 64},             // correct
        {100000, 100000, 100000}, // correct, overflows the eager message
        {64, 8, 8},
        {64, 0, 0},
        {64, 128, 128},
        {64, 64, 63},
        {64, 64, 0},
        {64, huge, 8},
        {100000, 100000, 99999}
    }));
    auto requested = std::get<0>(sizes);
    auto declared  = std::get<1>(sizes);
    auto sent      = std::get<2>(sizes);
    auto async     = GENERATE(false, true);
    CAPTURE(requested, declared, sent, async);

    auto engine = thallium::engine("na+sm", THALLIUM_SERVER_MODE, true);
    DEFER(engine.finalize());

    // a provider of read_eager that does not respect the requested size
    using Segments = std::vector<std::pair<size_t, size_t>>;
    auto rpc = engine.define("warabi_read_eager",
        std::function<void(const thallium::request&, const warabi::RegionID&, const Segments&)>(
            [declared, sent](const thallium::request& req,
                             const warabi::RegionID&, const Segments&) {
                req.respond(Response{declared, sent});
            }), 42);
    DEFER(rpc.deregister());

    warabi::Client client(engine);
    std::string addr = engine.self();
    auto th = client.makeTargetHandle(addr, 42);
    th.setEagerReadThreshold(1 << 20);

    const std::vector<char> untouched(requested, 'a');
    auto out = untouched;
    auto read = [&]() {
        warabi::RegionID region{};
        if(!async) {
            th.read(region, 0, out.data(), out.size());
        } else {
            warabi::AsyncRequest req;
            th.read(region, 0, out.data(), out.size(), &req);
            req.wait();
        }
    };

    if(declared == requested && sent == requested) {
        REQUIRE_NOTHROW(read());
        REQUIRE(out == std::vector<char>(requested, 'b'));
    } else {
        REQUIRE_THROWS_AS(read(), warabi::Exception);
        REQUIRE(out == untouched);
    }
}
