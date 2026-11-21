#include <gtest/gtest.h>

#include <stdexcept>

#include "store/redis_state_store.hpp"

using rfq::parse_redis_address;

TEST(RedisAddress, HostOnlyUsesDefaultPort) {
  EXPECT_EQ(parse_redis_address("127.0.0.1"), std::make_pair(std::string("127.0.0.1"), 6379));
}

TEST(RedisAddress, HostAndPort) {
  EXPECT_EQ(parse_redis_address("redis:6380"), std::make_pair(std::string("redis"), 6380));
}

TEST(RedisAddress, BadPortIsRejected) {
  for (const char* bad : {"redis:", "redis:abc", "redis:6379x", "redis:0", "redis:70000", ":6379"}) {
    EXPECT_THROW(parse_redis_address(bad), std::invalid_argument) << bad;
  }
}
