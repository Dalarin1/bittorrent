#ifndef INCLUDE_PEER_ENCRYPTION_HPP_
#define INCLUDE_PEER_ENCRYPTION_HPP_

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

enum class PeerEncryption { disabled, allowed, required };

// MSE uses RC4 with a separate stream per direction and discards the first 1024 bytes.
class MseCipher {
  public:
    explicit MseCipher(std::string_view key);
    void apply(void *data, size_t size);

  private:
    std::array<uint8_t, 256> state;
    uint8_t x = 0;
    uint8_t y = 0;
};

#endif
