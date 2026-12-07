#include "async.hpp"

#include <numeric>
#include <openssl/bn.h>
#include <openssl/crypto.h>
#include <openssl/rand.h>

MseCipher::MseCipher(std::string_view key) {
    std::iota(state.begin(), state.end(), uint8_t{0});
    uint8_t j = 0;
    for (size_t i = 0; i < state.size(); ++i) {
        j = static_cast<uint8_t>(j + state[i] + static_cast<uint8_t>(key[i % key.size()]));
        std::swap(state[i], state[j]);
    }
    std::array<uint8_t, 1024> discard{};
    apply(discard.data(), discard.size());
}

void MseCipher::apply(void *data, size_t size) {
    auto *bytes = static_cast<uint8_t *>(data);
    for (size_t i = 0; i < size; ++i) {
        ++x;
        y = static_cast<uint8_t>(y + state[x]);
        std::swap(state[x], state[y]);
        bytes[i] ^= state[static_cast<uint8_t>(state[x] + state[y])];
    }
}

namespace {
constexpr int key_size = 96;
constexpr int max_padding = 512;
constexpr uint32_t plaintext = 1;
constexpr uint32_t rc4 = 2;
const std::string verification(8, '\0');

using Number = std::unique_ptr<BIGNUM, decltype(&BN_clear_free)>;

std::string random_bytes(int n) {
    std::string bytes(n, '\0');
    if (n != 0 && RAND_bytes(reinterpret_cast<unsigned char *>(bytes.data()), n) != 1)
        throw std::runtime_error("MSE random generation failed");
    return bytes;
}

uint16_t read_u16(const uint8_t *p) {
    return static_cast<uint16_t>((uint16_t(p[0]) << 8) | p[1]);
}

uint32_t read_u32(const uint8_t *p) {
    return (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) | (uint32_t(p[2]) << 8) | p[3];
}

class KeyExchange {
  public:
    KeyExchange() {
        // Fixed group defined by MSE.
        BIGNUM *p = nullptr;
        const int parsed = BN_hex2bn(&p,
            "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC740"
            "20BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374"
            "FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563");
        prime.reset(p);
        if (!parsed || !secret || !context || !BN_priv_rand(secret.get(), 160, BN_RAND_TOP_ONE, BN_RAND_BOTTOM_ANY))
            throw std::runtime_error("MSE key generation failed");
    }

    std::string hello() {
        Number generator(BN_new(), BN_clear_free);
        if (!generator || !BN_set_word(generator.get(), 2))
            throw std::runtime_error("MSE key generation failed");
        const auto size = random_bytes(2);
        const auto pad = read_u16(reinterpret_cast<const uint8_t *>(size.data())) % (max_padding + 1);
        return exponentiate(generator.get()) + random_bytes(pad);
    }

    std::string agree(const std::vector<uint8_t> &public_key) {
        Number value(BN_bin2bn(public_key.data(), key_size, nullptr), BN_clear_free);
        Number max(BN_dup(prime.get()), BN_clear_free);
        if (!value || !max || !BN_sub_word(max.get(), 1) ||
            BN_cmp(value.get(), BN_value_one()) <= 0 || BN_cmp(value.get(), max.get()) >= 0)
            throw std::runtime_error("Invalid MSE public key");
        return exponentiate(value.get());
    }

  private:
    Number prime{nullptr, BN_clear_free};
    Number secret{BN_new(), BN_clear_free};
    std::unique_ptr<BN_CTX, decltype(&BN_CTX_free)> context{BN_CTX_new(), BN_CTX_free};

    std::string exponentiate(const BIGNUM *base) {
        Number result(BN_new(), BN_clear_free);
        std::string encoded(key_size, '\0');
        if (!result || !BN_mod_exp_mont_consttime(result.get(), base, secret.get(), prime.get(), context.get(), nullptr) ||
            BN_bn2binpad(result.get(), reinterpret_cast<unsigned char *>(encoded.data()), key_size) != key_size)
            throw std::runtime_error("MSE key exchange failed");
        return encoded;
    }
};

std::string key_token(const std::string &secret, const std::string &hash) {
    auto token = sha1("req2" + hash);
    const auto mask = sha1("req3" + secret);
    for (size_t i = 0; i < token.size(); ++i)
        token[i] ^= mask[i];
    return token;
}

awaitable<void> find_marker(AsyncConn &conn, const std::string &marker) {
    std::string window(marker.size(), '\0');
    co_await conn.recv_into(window.data(), window.size());
    for (int skipped = 0; window != marker; ++skipped) {
        if (skipped == max_padding)
            throw std::runtime_error("MSE synchronization failed");
        window.erase(0, 1);
        char next;
        co_await conn.recv_into(&next, 1);
        window.push_back(next);
    }
}

awaitable<void> discard_padding(AsyncConn &conn, uint16_t length) {
    if (length > max_padding)
        throw std::runtime_error("Invalid MSE padding length");
    if (length != 0)
        co_await conn.recv_exact(length);
}
} // namespace

awaitable<void> AsyncConn::start_mse(const std::string &hash, const std::string &initial, PeerEncryption policy) {
    KeyExchange dh;
    co_await send(dh.hello());
    const auto secret = dh.agree(co_await recv_exact(key_size));
    MseCipher receive(sha1("keyB" + secret + hash));
    auto marker = verification;
    receive.apply(marker.data(), marker.size());
    send_cipher.emplace(sha1("keyA" + secret + hash));
    const auto offer = policy == PeerEncryption::required ? rc4 : rc4 | plaintext;
    std::string negotiation = verification + u32_to_str(offer) + std::string(3, '\0');
    negotiation.push_back(static_cast<char>(initial.size()));
    negotiation += initial;
    send_cipher->apply(negotiation.data(), negotiation.size());
    const auto request = sha1("req1" + secret) + key_token(secret, hash) + negotiation;
    co_await asio::async_write(sock, asio::buffer(request), asio::use_awaitable);

    co_await find_marker(*this, marker);
    receive_cipher = std::move(receive);
    const auto selection = co_await recv_exact(6);
    const auto method = read_u32(selection.data());
    if (method != rc4 && (method != plaintext || policy == PeerEncryption::required))
        throw std::runtime_error("MSE peer selected unsupported encryption");
    co_await discard_padding(*this, read_u16(selection.data() + 4));
    if (method == plaintext) {
        receive_cipher.reset();
        send_cipher.reset();
    }
}

awaitable<void> AsyncConn::accept_mse(const std::string &hash, const std::vector<uint8_t> &first,
                                     PeerEncryption policy) {
    auto public_key = first;
    public_key.resize(key_size);
    co_await recv_into(public_key.data() + first.size(), key_size - first.size());
    KeyExchange dh;
    const auto secret = dh.agree(public_key);
    co_await send(dh.hello());
    co_await find_marker(*this, sha1("req1" + secret));
    const auto token = co_await recv_exact(20);
    const auto expected = key_token(secret, hash);
    if (CRYPTO_memcmp(token.data(), expected.data(), expected.size()) != 0)
        throw std::runtime_error("MSE torrent key mismatch");

    receive_cipher.emplace(sha1("keyA" + secret + hash));
    send_cipher.emplace(sha1("keyB" + secret + hash));
    const auto negotiation = co_await recv_exact(14);
    if (!std::equal(verification.begin(), verification.end(), negotiation.begin()))
        throw std::runtime_error("Invalid MSE verification constant");
    const auto offer = read_u32(negotiation.data() + 8);
    const auto method = (offer & rc4) != 0 ? rc4 : plaintext;
    if (method == plaintext && ((offer & plaintext) == 0 || policy == PeerEncryption::required))
        throw std::runtime_error("MSE peer did not offer compatible encryption");
    co_await discard_padding(*this, read_u16(negotiation.data() + 12));
    const auto length = co_await recv_exact(2);
    auto initial = co_await recv_exact(read_u16(length.data()));
    co_await send(verification + u32_to_str(method) + std::string(2, '\0'));
    if (method == plaintext) {
        receive_cipher.reset();
        send_cipher.reset();
    }
    buffered = std::move(initial);
}
