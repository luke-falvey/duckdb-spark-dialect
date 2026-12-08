//===----------------------------------------------------------------------===//
// Less common Spark functions with exact Spark output: aes_encrypt / aes_decrypt (ECB, CBC, GCM),
// count_min_sketch (Spark's CountMinSketchImpl serialization), to_char / to_number number formats,
// and the xpath family (a small XML reader and an XPath subset).
//===----------------------------------------------------------------------===//

#include "spark_dialect.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/operator/multiply.hpp"
#include "duckdb/common/operator/subtract.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "spark_keywords.hpp"

#include <cmath>
#include <random>

namespace duckdb {

//! Spark's Murmur3_x86_32.hashUnsafeBytes (spark_library.cpp)
uint32_t Murmur3Bytes(const string &bytes, uint32_t seed);

namespace {

//===----------------------------------------------------------------------===//
// AES (FIPS-197)
//===----------------------------------------------------------------------===//
const uint8_t SBOX[256] = {
    0x63, 0x7c, 0x77, 0x7b, 0xf2, 0x6b, 0x6f, 0xc5, 0x30, 0x01, 0x67, 0x2b, 0xfe, 0xd7, 0xab, 0x76, 0xca, 0x82, 0xc9,
    0x7d, 0xfa, 0x59, 0x47, 0xf0, 0xad, 0xd4, 0xa2, 0xaf, 0x9c, 0xa4, 0x72, 0xc0, 0xb7, 0xfd, 0x93, 0x26, 0x36, 0x3f,
    0xf7, 0xcc, 0x34, 0xa5, 0xe5, 0xf1, 0x71, 0xd8, 0x31, 0x15, 0x04, 0xc7, 0x23, 0xc3, 0x18, 0x96, 0x05, 0x9a, 0x07,
    0x12, 0x80, 0xe2, 0xeb, 0x27, 0xb2, 0x75, 0x09, 0x83, 0x2c, 0x1a, 0x1b, 0x6e, 0x5a, 0xa0, 0x52, 0x3b, 0xd6, 0xb3,
    0x29, 0xe3, 0x2f, 0x84, 0x53, 0xd1, 0x00, 0xed, 0x20, 0xfc, 0xb1, 0x5b, 0x6a, 0xcb, 0xbe, 0x39, 0x4a, 0x4c, 0x58,
    0xcf, 0xd0, 0xef, 0xaa, 0xfb, 0x43, 0x4d, 0x33, 0x85, 0x45, 0xf9, 0x02, 0x7f, 0x50, 0x3c, 0x9f, 0xa8, 0x51, 0xa3,
    0x40, 0x8f, 0x92, 0x9d, 0x38, 0xf5, 0xbc, 0xb6, 0xda, 0x21, 0x10, 0xff, 0xf3, 0xd2, 0xcd, 0x0c, 0x13, 0xec, 0x5f,
    0x97, 0x44, 0x17, 0xc4, 0xa7, 0x7e, 0x3d, 0x64, 0x5d, 0x19, 0x73, 0x60, 0x81, 0x4f, 0xdc, 0x22, 0x2a, 0x90, 0x88,
    0x46, 0xee, 0xb8, 0x14, 0xde, 0x5e, 0x0b, 0xdb, 0xe0, 0x32, 0x3a, 0x0a, 0x49, 0x06, 0x24, 0x5c, 0xc2, 0xd3, 0xac,
    0x62, 0x91, 0x95, 0xe4, 0x79, 0xe7, 0xc8, 0x37, 0x6d, 0x8d, 0xd5, 0x4e, 0xa9, 0x6c, 0x56, 0xf4, 0xea, 0x65, 0x7a,
    0xae, 0x08, 0xba, 0x78, 0x25, 0x2e, 0x1c, 0xa6, 0xb4, 0xc6, 0xe8, 0xdd, 0x74, 0x1f, 0x4b, 0xbd, 0x8b, 0x8a, 0x70,
    0x3e, 0xb5, 0x66, 0x48, 0x03, 0xf6, 0x0e, 0x61, 0x35, 0x57, 0xb9, 0x86, 0xc1, 0x1d, 0x9e, 0xe1, 0xf8, 0x98, 0x11,
    0x69, 0xd9, 0x8e, 0x94, 0x9b, 0x1e, 0x87, 0xe9, 0xce, 0x55, 0x28, 0xdf, 0x8c, 0xa1, 0x89, 0x0d, 0xbf, 0xe6, 0x42,
    0x68, 0x41, 0x99, 0x2d, 0x0f, 0xb0, 0x54, 0xbb, 0x16};

uint8_t InvSbox(uint8_t x) {
	static uint8_t inv[256];
	static bool init = false;
	if (!init) {
		for (int i = 0; i < 256; i++) {
			inv[SBOX[i]] = uint8_t(i);
		}
		init = true;
	}
	return inv[x];
}

uint8_t Xtime(uint8_t x) {
	return uint8_t((x << 1) ^ ((x & 0x80) ? 0x1b : 0));
}

uint8_t Mul(uint8_t a, uint8_t b) {
	uint8_t r = 0;
	while (b) {
		if (b & 1) {
			r ^= a;
		}
		a = Xtime(a);
		b >>= 1;
	}
	return r;
}

struct Aes {
	explicit Aes(const string &key) {
		if (key.size() != 16 && key.size() != 24 && key.size() != 32) {
			throw InvalidInputException("[INVALID_PARAMETER_VALUE.AES_KEY_LENGTH] The value of parameter(s) `key` in "
			                            "`aes_encrypt`/`aes_decrypt` is invalid: expects a binary value with 16, 24 or "
			                            "32 bytes, but got %llu bytes.",
			                            (unsigned long long)key.size());
		}
		int nk = int(key.size() / 4);
		rounds = nk + 6;
		int words = 4 * (rounds + 1);
		w.resize(words * 4);
		memcpy(w.data(), key.data(), key.size());
		uint8_t rcon = 1;
		for (int i = nk; i < words; i++) {
			uint8_t t[4] = {w[(i - 1) * 4], w[(i - 1) * 4 + 1], w[(i - 1) * 4 + 2], w[(i - 1) * 4 + 3]};
			if (i % nk == 0) {
				uint8_t tmp = t[0];
				t[0] = uint8_t(SBOX[t[1]] ^ rcon);
				t[1] = SBOX[t[2]];
				t[2] = SBOX[t[3]];
				t[3] = SBOX[tmp];
				rcon = Xtime(rcon);
			} else if (nk > 6 && i % nk == 4) {
				for (auto &b : t) {
					b = SBOX[b];
				}
			}
			for (int k = 0; k < 4; k++) {
				w[i * 4 + k] = uint8_t(w[(i - nk) * 4 + k] ^ t[k]);
			}
		}
	}
	int rounds;
	vector<uint8_t> w;

	void AddRoundKey(uint8_t *s, int round) const {
		for (int i = 0; i < 16; i++) {
			s[i] ^= w[round * 16 + i];
		}
	}
	void Encrypt(uint8_t *s) const {
		AddRoundKey(s, 0);
		for (int round = 1; round <= rounds; round++) {
			for (int i = 0; i < 16; i++) {
				s[i] = SBOX[s[i]];
			}
			uint8_t t[16];
			for (int c = 0; c < 4; c++) {
				for (int r = 0; r < 4; r++) {
					t[c * 4 + r] = s[((c + r) % 4) * 4 + r];
				}
			}
			memcpy(s, t, 16);
			if (round != rounds) {
				for (int c = 0; c < 4; c++) {
					uint8_t *col = s + c * 4;
					uint8_t a0 = col[0], a1 = col[1], a2 = col[2], a3 = col[3];
					col[0] = uint8_t(Mul(a0, 2) ^ Mul(a1, 3) ^ a2 ^ a3);
					col[1] = uint8_t(a0 ^ Mul(a1, 2) ^ Mul(a2, 3) ^ a3);
					col[2] = uint8_t(a0 ^ a1 ^ Mul(a2, 2) ^ Mul(a3, 3));
					col[3] = uint8_t(Mul(a0, 3) ^ a1 ^ a2 ^ Mul(a3, 2));
				}
			}
			AddRoundKey(s, round);
		}
	}
	void Decrypt(uint8_t *s) const {
		AddRoundKey(s, rounds);
		for (int round = rounds - 1; round >= 0; round--) {
			uint8_t t[16];
			for (int c = 0; c < 4; c++) {
				for (int r = 0; r < 4; r++) {
					t[((c + r) % 4) * 4 + r] = s[c * 4 + r];
				}
			}
			memcpy(s, t, 16);
			for (int i = 0; i < 16; i++) {
				s[i] = InvSbox(s[i]);
			}
			AddRoundKey(s, round);
			if (round != 0) {
				for (int c = 0; c < 4; c++) {
					uint8_t *col = s + c * 4;
					uint8_t a0 = col[0], a1 = col[1], a2 = col[2], a3 = col[3];
					col[0] = uint8_t(Mul(a0, 14) ^ Mul(a1, 11) ^ Mul(a2, 13) ^ Mul(a3, 9));
					col[1] = uint8_t(Mul(a0, 9) ^ Mul(a1, 14) ^ Mul(a2, 11) ^ Mul(a3, 13));
					col[2] = uint8_t(Mul(a0, 13) ^ Mul(a1, 9) ^ Mul(a2, 14) ^ Mul(a3, 11));
					col[3] = uint8_t(Mul(a0, 11) ^ Mul(a1, 13) ^ Mul(a2, 9) ^ Mul(a3, 14));
				}
			}
		}
	}
};

string RandomBytes(idx_t n) {
	static thread_local std::random_device device;
	string out(n, '\0');
	for (auto &c : out) {
		c = char(device() & 0xFF);
	}
	return out;
}

// GF(2^128) multiplication for GHASH (NIST SP 800-38D, algorithm 1)
void GfMul(uint8_t *x, const uint8_t *y) {
	uint8_t z[16] = {0};
	uint8_t v[16];
	memcpy(v, y, 16);
	for (int i = 0; i < 128; i++) {
		if (x[i / 8] & (0x80 >> (i % 8))) {
			for (int k = 0; k < 16; k++) {
				z[k] ^= v[k];
			}
		}
		bool lsb = v[15] & 1;
		for (int k = 15; k > 0; k--) {
			v[k] = uint8_t((v[k] >> 1) | (v[k - 1] << 7));
		}
		v[0] >>= 1;
		if (lsb) {
			v[0] ^= 0xe1;
		}
	}
	memcpy(x, z, 16);
}

string Ghash(const uint8_t *h, const string &aad, const string &cipher) {
	uint8_t y[16] = {0};
	auto absorb = [&](const string &data) {
		for (idx_t i = 0; i < data.size(); i += 16) {
			for (idx_t k = 0; k < 16 && i + k < data.size(); k++) {
				y[k] ^= uint8_t(data[i + k]);
			}
			GfMul(y, h);
		}
	};
	absorb(aad);
	absorb(cipher);
	uint8_t lengths[16];
	uint64_t a_bits = uint64_t(aad.size()) * 8, c_bits = uint64_t(cipher.size()) * 8;
	for (int k = 0; k < 8; k++) {
		lengths[k] = uint8_t(a_bits >> (56 - 8 * k));
		lengths[8 + k] = uint8_t(c_bits >> (56 - 8 * k));
	}
	for (int k = 0; k < 16; k++) {
		y[k] ^= lengths[k];
	}
	GfMul(y, h);
	return string(reinterpret_cast<char *>(y), 16);
}

string GcmCrypt(const Aes &aes, const string &iv, const string &input) {
	uint8_t counter[16] = {0};
	memcpy(counter, iv.data(), 12);
	counter[15] = 1;
	string out = input;
	for (idx_t i = 0; i < input.size(); i += 16) {
		// inc32
		for (int k = 15; k >= 12; k--) {
			if (++counter[k] != 0) {
				break;
			}
		}
		uint8_t block[16];
		memcpy(block, counter, 16);
		aes.Encrypt(block);
		for (idx_t k = 0; k < 16 && i + k < input.size(); k++) {
			out[i + k] = char(uint8_t(out[i + k]) ^ block[k]);
		}
	}
	return out;
}

string GcmTag(const Aes &aes, const string &iv, const string &aad, const string &cipher) {
	uint8_t h[16] = {0};
	aes.Encrypt(h);
	auto s = Ghash(h, aad, cipher);
	uint8_t j0[16] = {0};
	memcpy(j0, iv.data(), 12);
	j0[15] = 1;
	aes.Encrypt(j0);
	for (int k = 0; k < 16; k++) {
		s[k] = char(uint8_t(s[k]) ^ j0[k]);
	}
	return s;
}

string Pkcs7Pad(const string &input) {
	auto pad = 16 - input.size() % 16;
	return input + string(pad, char(pad));
}

bool Pkcs7Unpad(string &data) {
	if (data.empty() || data.size() % 16 != 0) {
		return false;
	}
	auto pad = uint8_t(data.back());
	if (pad == 0 || pad > 16 || pad > data.size()) {
		return false;
	}
	for (idx_t k = data.size() - pad; k < data.size(); k++) {
		if (uint8_t(data[k]) != pad) {
			return false;
		}
	}
	data.resize(data.size() - pad);
	return true;
}

string ResolveMode(const string &mode_p, const string &padding_p) {
	auto mode = StringUtil::Upper(mode_p);
	auto padding = StringUtil::Upper(padding_p);
	if (mode == "GCM" && (padding == "DEFAULT" || padding == "NONE")) {
		return "GCM";
	}
	if ((mode == "ECB" || mode == "CBC") && (padding == "DEFAULT" || padding == "PKCS")) {
		return mode;
	}
	throw InvalidInputException("[UNSUPPORTED_FEATURE.AES_MODE] The feature is not supported: AES-%s with the padding "
	                            "%s by the `aes_encrypt`/`aes_decrypt` function.",
	                            mode, padding);
}

string AesEncrypt(const string &input, const string &key, const string &mode_p, const string &padding,
                  const string &iv_p, const string &aad) {
	Aes aes(key);
	auto mode = ResolveMode(mode_p, padding);
	if (mode == "ECB") {
		auto data = Pkcs7Pad(input);
		for (idx_t i = 0; i < data.size(); i += 16) {
			aes.Encrypt(reinterpret_cast<uint8_t *>(&data[i]));
		}
		return data;
	}
	if (mode == "CBC") {
		string iv = iv_p.empty() ? RandomBytes(16) : iv_p;
		if (iv.size() != 16) {
			throw InvalidInputException("[INVALID_PARAMETER_VALUE.AES_IV_LENGTH] CBC requires a 16-byte IV");
		}
		auto data = Pkcs7Pad(input);
		string prev = iv;
		for (idx_t i = 0; i < data.size(); i += 16) {
			for (int k = 0; k < 16; k++) {
				data[i + k] = char(uint8_t(data[i + k]) ^ uint8_t(prev[k]));
			}
			aes.Encrypt(reinterpret_cast<uint8_t *>(&data[i]));
			prev = data.substr(i, 16);
		}
		return iv + data;
	}
	string iv = iv_p.empty() ? RandomBytes(12) : iv_p;
	if (iv.size() != 12) {
		throw InvalidInputException("[INVALID_PARAMETER_VALUE.AES_IV_LENGTH] GCM requires a 12-byte IV");
	}
	auto cipher = GcmCrypt(aes, iv, input);
	return iv + cipher + GcmTag(aes, iv, aad, cipher);
}

bool AesDecrypt(const string &input, const string &key, const string &mode_p, const string &padding, const string &aad,
                string &out) {
	Aes aes(key);
	auto mode = ResolveMode(mode_p, padding);
	if (mode == "ECB") {
		out = input;
		if (out.size() % 16 != 0) {
			return false;
		}
		for (idx_t i = 0; i < out.size(); i += 16) {
			aes.Decrypt(reinterpret_cast<uint8_t *>(&out[i]));
		}
		return Pkcs7Unpad(out);
	}
	if (mode == "CBC") {
		if (input.size() == 16) {
			out.clear(); // the IV alone: Spark decrypts no blocks (an empty binary)
			return true;
		}
		if (input.size() < 32 || input.size() % 16 != 0) {
			return false;
		}
		string prev = input.substr(0, 16);
		out = input.substr(16);
		for (idx_t i = 0; i < out.size(); i += 16) {
			auto block = out.substr(i, 16);
			aes.Decrypt(reinterpret_cast<uint8_t *>(&out[i]));
			for (int k = 0; k < 16; k++) {
				out[i + k] = char(uint8_t(out[i + k]) ^ uint8_t(prev[k]));
			}
			prev = block;
		}
		return Pkcs7Unpad(out);
	}
	if (input.size() < 28) {
		return false;
	}
	auto iv = input.substr(0, 12);
	auto cipher = input.substr(12, input.size() - 28);
	auto tag = input.substr(input.size() - 16);
	if (GcmTag(aes, iv, aad, cipher) != tag) {
		return false;
	}
	out = GcmCrypt(aes, iv, cipher);
	return true;
}

string ArgString(DataChunk &args, idx_t column, idx_t row) {
	auto value = args.data[column].GetValue(row);
	return value.IsNull() ? string() : StringValue::Get(value);
}

bool ArgNull(DataChunk &args, idx_t column, idx_t row) {
	return args.data[column].GetValue(row).IsNull();
}

void AesEncryptKernel(DataChunk &args, ExpressionState &, Vector &result) {
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	for (idx_t i = 0; i < args.size(); i++) {
		if (ArgNull(args, 0, i) || ArgNull(args, 1, i)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		auto encrypted = AesEncrypt(ArgString(args, 0, i), ArgString(args, 1, i), ArgString(args, 2, i),
		                            ArgString(args, 3, i), ArgString(args, 4, i), ArgString(args, 5, i));
		out[i] = StringVector::AddStringOrBlob(result, encrypted);
	}
}

//! spark_strict (decision D7): Spark 3.5.10's aes_decrypt lets two JDK exceptions through unclassified: a GCM input
//! under 12 bytes (new GCMParameterSpec(128, input, 0, 12): "Invalid buffer arguments") and a CBC input under 16 bytes
//! (new IvParameterSpec(input, 0, 16)); the catch at ExpressionImplUtils.java:238 takes only GeneralSecurityException
//! (Spark expert, live 3.5.10). Asked only when decryption has failed.
void ThrowStrictAesBufferError(ExpressionState &state, const string &input, const string &mode_p,
                               const string &padding) {
	if (!state.HasContext()) {
		return;
	}
	auto &dialect = ClientConfig::GetConfig(state.GetContext()).current_dialect;
	if (!dialect.has_value() || *dialect != "spark_strict") {
		return;
	}
	string mode;
	try {
		mode = ResolveMode(mode_p, padding);
	} catch (std::exception &) {
		return;
	}
	if (mode == "GCM" && input.size() < 12) {
		throw InvalidInputException("java.lang.IllegalArgumentException: Invalid buffer arguments");
	}
	if (mode == "GCM" && input.size() < 28) {
		// shorter than the IV and the tag: the JDK's GCM cipher (Java 17, the goldens' JVM) throws a
		// ProviderException, which the catch does not classify either
		throw InvalidInputException("java.security.ProviderException: the GCM input is shorter than its tag");
	}
	if (mode == "CBC" && input.size() < 16) {
		throw InvalidInputException(
		    "java.lang.IllegalArgumentException: IV buffer too short for given offset/length combination");
	}
}

template <bool TRY>
void AesDecryptKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	for (idx_t i = 0; i < args.size(); i++) {
		if (ArgNull(args, 0, i) || ArgNull(args, 1, i)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		string decrypted;
		bool ok;
		try {
			ok = AesDecrypt(ArgString(args, 0, i), ArgString(args, 1, i), ArgString(args, 2, i), ArgString(args, 3, i),
			                ArgString(args, 4, i), decrypted);
		} catch (std::exception &) {
			if (!TRY) {
				throw;
			}
			ok = false;
		}
		if (!ok) {
			if (TRY) {
				FlatVector::ValidityMutable(result).SetInvalid(i);
				continue;
			}
			ThrowStrictAesBufferError(state, ArgString(args, 0, i), ArgString(args, 2, i), ArgString(args, 3, i));
			throw InvalidInputException("[INVALID_PARAMETER_VALUE.AES_CRYPTO_ERROR] The value of parameter(s) `expr`, "
			                            "`key` in `aes_decrypt` is invalid: detail message: decryption failed");
		}
		out[i] = StringVector::AddStringOrBlob(result, decrypted);
	}
}

//===----------------------------------------------------------------------===//
// count_min_sketch: org.apache.spark.util.sketch.CountMinSketchImpl
//===----------------------------------------------------------------------===//
struct JavaRandom {
	explicit JavaRandom(int64_t seed) : state((uint64_t(seed) ^ 0x5DEECE66DULL) & ((1ULL << 48) - 1)) {
	}
	uint64_t state;
	int32_t Next(int bits) {
		state = (state * 0x5DEECE66DULL + 0xBULL) & ((1ULL << 48) - 1);
		return int32_t(int64_t(state) >> (48 - bits));
	}
	int32_t NextInt(int32_t bound) {
		if ((bound & -bound) == bound) {
			return int32_t((int64_t(bound) * int64_t(Next(31))) >> 31);
		}
		int32_t bits, val;
		do {
			bits = Next(31);
			val = bits % bound;
		} while (bits - val + (bound - 1) < 0);
		return val;
	}
};

void CountMinSketchKernel(DataChunk &args, ExpressionState &, Vector &result) {
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	for (idx_t row = 0; row < args.size(); row++) {
		auto items = args.data[0].GetValue(row);
		if (args.data[1].GetValue(row).IsNull() || args.data[2].GetValue(row).IsNull() ||
		    args.data[3].GetValue(row).IsNull()) {
			FlatVector::SetNull(result, row, true);
			continue;
		}
		double eps = args.data[1].GetValue(row).GetValue<double>();
		double confidence = args.data[2].GetValue(row).GetValue<double>();
		int32_t seed = args.data[3].GetValue(row).GetValue<int32_t>();
		int32_t width = int32_t(std::ceil(2 / eps));
		int32_t depth = int32_t(std::ceil(-std::log(1 - confidence) / std::log(2)));
		vector<int64_t> hash_a(depth);
		JavaRandom random(seed);
		for (int32_t i = 0; i < depth; i++) {
			hash_a[i] = random.NextInt(NumericLimits<int32_t>::Maximum());
		}
		vector<int64_t> table(size_t(depth) * width, 0);
		int64_t total = 0;
		if (!items.IsNull()) {
			for (auto &item : ListValue::GetChildren(items)) {
				if (item.IsNull()) {
					continue;
				}
				auto &type = item.type();
				if (type.id() == LogicalTypeId::VARCHAR || type.id() == LogicalTypeId::BLOB) {
					auto &bytes = StringValue::Get(item);
					auto h1 = int32_t(Murmur3Bytes(bytes, 0));
					auto h2 = int32_t(Murmur3Bytes(bytes, uint32_t(h1)));
					for (int32_t i = 0; i < depth; i++) {
						int32_t h = int32_t(uint32_t(h1) + uint32_t(i) * uint32_t(h2));
						if (h < 0) {
							h = ~h;
						}
						table[size_t(i) * width + h % width]++;
					}
				} else {
					auto value = item.GetValue<int64_t>();
					for (int32_t i = 0; i < depth; i++) {
						int64_t hash = int64_t(uint64_t(hash_a[i]) * uint64_t(value));
						hash += int64_t(uint64_t(hash) >> 32);
						hash &= (1LL << 31) - 1;
						table[size_t(i) * width + (int32_t(hash) % width)]++;
					}
				}
				total++;
			}
		}
		string bytes;
		auto put32 = [&](int32_t v) {
			for (int k = 3; k >= 0; k--) {
				bytes += char((uint32_t(v) >> (8 * k)) & 0xFF);
			}
		};
		auto put64 = [&](int64_t v) {
			for (int k = 7; k >= 0; k--) {
				bytes += char((uint64_t(v) >> (8 * k)) & 0xFF);
			}
		};
		put32(1);
		put64(total);
		put32(depth);
		put32(width);
		for (auto h : hash_a) {
			put64(h);
		}
		for (auto t : table) {
			put64(t);
		}
		out[row] = StringVector::AddStringOrBlob(result, bytes);
	}
}

//===----------------------------------------------------------------------===//
// to_char / to_number (Spark's ToNumberParser format strings)
//===----------------------------------------------------------------------===//
struct NumberFormat {
	string format;
	idx_t int_digits = 0, frac_digits = 0;
	bool has_point = false, leading_zero = false;
	string prefix_currency;
	bool sign_end = false, sign_start = false, mi_end = false, brackets = false;

	explicit NumberFormat(const string &fmt) : format(StringUtil::Upper(fmt)) {
		bool after_point = false;
		for (idx_t i = 0; i < format.size(); i++) {
			char c = format[i];
			if (c == '0' || c == '9') {
				if (after_point) {
					frac_digits++;
				} else {
					if (int_digits == 0 && c == '0') {
						leading_zero = true;
					}
					int_digits++;
				}
			} else if (c == '.' || c == 'D') {
				after_point = true;
				has_point = true;
			} else if (c == 'S') {
				if (i == 0) {
					sign_start = true;
				} else {
					sign_end = true;
				}
			} else if (format.compare(i, 2, "MI") == 0) {
				mi_end = true;
				i++;
			} else if (format.compare(i, 2, "PR") == 0) {
				brackets = true;
				i++;
			}
		}
	}

	//! digits of `value` rendered into the format, or nullopt if they do not fit
	bool Format(const string &number, string &out) const {
		bool negative = !number.empty() && number[0] == '-';
		string v = negative ? number.substr(1) : number;
		auto point = v.find('.');
		string int_part = point == string::npos ? v : v.substr(0, point);
		string frac = point == string::npos ? "" : v.substr(point + 1);
		// only digits are rendered: text that is not a number (a date, or '日本語' when the optimizer folds the
		// branch of to_char that its CASE never takes) would be copied byte by byte between the separators,
		// splitting multi-byte characters into invalid UTF-8
		auto is_digits = [](const string &s) { return s.find_first_not_of("0123456789") == string::npos; };
		if (!is_digits(int_part) || !is_digits(frac)) {
			return false;
		}
		while (int_part.size() > 1 && int_part[0] == '0') {
			int_part = int_part.substr(1);
		}
		if (int_part == "0" && int_digits == 0) {
			int_part.clear(); // to_char(0.5BD, '.9') = '.5'
		}
		// Spark compares the digits without trailing zeros after the point: more than the format has is an overflow
		// too (to_char(1.5BD, '999') = '###'), they are not rounded away
		while (!frac.empty() && frac.back() == '0') {
			frac.pop_back();
		}
		if (int_part.size() > int_digits || frac.size() > frac_digits) {
			out.clear();
			for (auto c : format) {
				out += (c == '0' || c == '9') ? '#' : c;
			}
			return true;
		}
		while (frac.size() < frac_digits) {
			frac += '0';
		}
		frac = frac.substr(0, frac_digits);
		// ToNumberParser.format: the integer digit positions filled from the right, the unused ones spaces; a sign or
		// '<' written before them moves right past those spaces, one written after them moves left
		string padded = string(int_digits - int_part.size(), ' ') + int_part;
		idx_t int_index = 0, frac_index = 0;
		bool after_point = false;
		out.clear();
		auto space_after_sign = [&]() { // addSpaceCheckingTrailingCharacters
			out += ' ';
			for (idx_t k = out.size() - 1;
			     k >= 1 && (out[k - 1] == '+' || out[k - 1] == '-' || out[k - 1] == '<') && out[k] == ' '; k--) {
				std::swap(out[k], out[k - 1]);
			}
		};
		auto char_after_spaces = [&](char sign) { // addCharacterCheckingTrailingSpaces
			out += sign;
			for (idx_t k = out.size() - 1; k >= 1 && out[k - 1] == ' ' && out[k] == sign; k--) {
				std::swap(out[k], out[k - 1]);
			}
		};
		auto strip_lone_point = [&]() { // stripTrailingLoneDecimalPoint
			auto at = out.find('.');
			if (at != string::npos && (at + 1 == out.size() || out[at + 1] == ' ')) {
				out[at] = ' ';
			}
		};
		if (brackets && negative) {
			out += '<'; // OpeningAngleBracket, prepended to the tokens
		}
		for (idx_t i = 0; i < format.size(); i++) {
			char c = format[i];
			if (c == '0' || c == '9') {
				if (after_point) {
					out += frac[frac_index++];
				} else {
					char d = padded[int_index++];
					if (d == ' ' && (c == '0' || leading_zero)) {
						out += '0';
					} else if (d == ' ') {
						space_after_sign();
					} else {
						out += d;
					}
				}
			} else if (c == '.' || c == 'D') {
				if (!out.empty() && out.back() == ' ') {
					out.back() = '0';
				}
				out += '.';
				after_point = true;
			} else if (c == ',' || c == 'G') {
				if (!out.empty() && isdigit((unsigned char)out.back())) {
					out += ',';
				} else {
					space_after_sign();
				}
			} else if (c == '$') {
				out += '$';
			} else if (c == 'S') {
				strip_lone_point();
				char_after_spaces(negative ? '-' : '+');
			} else if (format.compare(i, 2, "MI") == 0) {
				if (negative) {
					strip_lone_point();
					char_after_spaces('-');
				} else {
					out += ' ';
				}
				i++;
			} else if (format.compare(i, 2, "PR") == 0) {
				strip_lone_point();
				if (negative) {
					char_after_spaces('>');
				} else {
					out += "  ";
				}
				i++;
			} else {
				out += c;
			}
		}
		strip_lone_point();
		if (out.empty() || out == "+" || out == "-") {
			out = "0";
		}
		// without S / MI / PR in the format, Spark prints the absolute value
		return true;
	}

	//! parses `input` like Spark's ToNumberParser.parse; the result is the digits with a sign and a point
	bool Parse(const string &input, string &number) const {
		// the format's tokens, digit runs and thousands separators grouped (formatTokens)
		enum Kind { EXACT, AT_MOST, POINT, SEP, DOLLAR, SIGN, MINUS, OPEN, CLOSE, OTHER, GROUP };
		struct Token {
			Kind kind;
			idx_t num;
			vector<pair<Kind, idx_t>> digits; // a GROUP: its digit runs, last first
		};
		vector<Token> tokens;
		bool reached_point = false;
		for (idx_t i = 0; i < format.size();) {
			char c = format[i];
			if (c == '0' || c == '9') {
				auto prev = i;
				do {
					i++;
				} while (i < format.size() && (format[i] == '0' || format[i] == '9'));
				tokens.push_back({c == '0' && !reached_point ? EXACT : AT_MOST, i - prev, {}});
				continue;
			}
			if (c == '.' || c == 'D') {
				tokens.push_back({POINT, 0, {}});
				reached_point = true;
			} else if (c == ',' || c == 'G') {
				tokens.push_back({SEP, 0, {}});
			} else if (c == '$') {
				tokens.push_back({DOLLAR, 0, {}});
			} else if (c == 'S') {
				tokens.push_back({SIGN, 0, {}});
			} else if (c == 'M' && i + 1 < format.size() && format[i + 1] == 'I') {
				tokens.push_back({MINUS, 0, {}});
				i++;
			} else if (c == 'P' && i + 1 < format.size() && format[i + 1] == 'R') {
				tokens.insert(tokens.begin(), Token {OPEN, 0, {}});
				tokens.push_back({CLOSE, 0, {}});
				i++;
			} else {
				tokens.push_back({OTHER, 0, {}});
			}
			i++;
		}
		vector<Token> grouped;
		Token group {GROUP, 0, {}};
		bool in_group = false;
		for (auto &token : tokens) {
			if (token.kind == EXACT || token.kind == AT_MOST || token.kind == SEP) {
				in_group = true;
				if (token.kind != SEP) {
					group.digits.insert(group.digits.begin(), {token.kind, token.num});
				}
				continue;
			}
			if (in_group) {
				grouped.push_back(group);
				group.digits.clear();
				in_group = false;
			}
			grouped.push_back(token);
		}
		if (in_group) {
			grouped.push_back(group);
		}
		idx_t scale = 0;
		bool seen_point = false;
		for (auto &token : grouped) {
			seen_point = seen_point || token.kind == POINT;
			if (seen_point && token.kind == GROUP) {
				for (auto &d : token.digits) {
					scale += d.second;
				}
			}
		}
		string before, after;
		bool reached_decimal = false, opened = false, closed = false, negate = false;
		idx_t at = 0;
		auto is_space = [](char c) {
			return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v' || (c >= 0x1C && c <= 0x1F);
		};
		for (auto &token : grouped) {
			bool has_char = at < input.size();
			char c = has_char ? input[at] : '\0';
			switch (token.kind) {
			case GROUP: {
				// parseDigitGroups: the sizes of the input's digit groups, last first
				vector<idx_t> sizes;
				idx_t current = 0;
				while (at < input.size()) {
					char ch = input[at];
					if (is_space(ch)) {
					} else if (ch >= '0' && ch <= '9') {
						current++;
						(reached_decimal ? after : before) += ch;
					} else if (ch == ',') {
						sizes.insert(sizes.begin(), current);
						current = 0;
					} else {
						sizes.insert(sizes.begin(), current);
						break;
					}
					at++;
				}
				if (at == input.size()) {
					sizes.insert(sizes.begin(), current);
				}
				if (sizes.size() > token.digits.size()) {
					return false;
				}
				for (idx_t k = 0; k < token.digits.size(); k++) {
					auto actual = k < sizes.size() ? sizes[k] : 0;
					auto &expected = token.digits[k];
					if (expected.first == EXACT ? actual != expected.second : actual > expected.second) {
						return false;
					}
				}
				break;
			}
			case POINT:
				if (has_char && c == '.') {
					reached_decimal = true;
					at++;
				}
				break;
			case DOLLAR:
				if (has_char) {
					if (c != '$') {
						return false;
					}
					at++;
				}
				break;
			case SIGN:
				if (has_char && (c == '+' || c == '-')) {
					negate = c == '-' ? !negate : negate;
					at++;
				}
				break;
			case MINUS:
				if (has_char && c == '-') {
					negate = !negate;
					at++;
				}
				break;
			case OPEN:
				if (has_char && c == '<') {
					if (opened) {
						return false;
					}
					opened = true;
					at++;
				}
				break;
			case CLOSE:
				if (has_char && c == '>') {
					if (!opened) {
						return false;
					}
					closed = true;
					negate = !negate;
					at++;
				}
				break;
			default:
				break;
			}
		}
		if (at < input.size() || opened != closed) {
			return false;
		}
		if (before.empty() && after.empty()) {
			return false;
		}
		while (after.size() < scale) {
			after += '0';
		}
		number = (negate ? "-" : "") + (before.empty() ? "0" : before) + "." + after;
		return true;
	}
};

} // namespace

//! Spark's ToNumberParser.checkInputDataTypes: a to_number / try_to_number / to_char format is validated when the
//! call is analyzed ([INVALID_FORMAT.*]); `format` is the format as written (Spark checks it in upper case)
void CheckSparkNumberFormat(const string &format_p) {
	auto format = StringUtil::Upper(format_p);
	auto fail = [&](const char *sub, const string &detail) {
		throw BinderException("[INVALID_FORMAT.%s] The format is invalid: '%s'.%s", sub, format, detail);
	};
	if (format.empty()) {
		fail("EMPTY", " The number format string cannot be empty.");
	}
	// the format's tokens (ToNumberParser.formatTokens); digit runs and thousands separators make digit groups
	enum Kind { DIGITS, POINT, SEP, DOLLAR, SIGN, MINUS, OPEN, CLOSE, OTHER, GROUP };
	struct Token {
		Kind kind;
		char c;
		vector<Kind> members; // a GROUP: its DIGITS / SEP tokens in order
	};
	vector<Token> tokens;
	for (idx_t i = 0; i < format.size();) {
		char c = format[i];
		if (c == '0' || c == '9') {
			while (i < format.size() && (format[i] == '0' || format[i] == '9')) {
				i++;
			}
			tokens.push_back({DIGITS, c, {}});
			continue;
		}
		if (c == '.' || c == 'D') {
			tokens.push_back({POINT, c, {}});
		} else if (c == ',' || c == 'G') {
			tokens.push_back({SEP, c, {}});
		} else if (c == '$') {
			tokens.push_back({DOLLAR, c, {}});
		} else if (c == 'S') {
			tokens.push_back({SIGN, c, {}});
		} else if (c == 'M' && i + 1 < format.size() && format[i + 1] == 'I') {
			tokens.push_back({MINUS, c, {}});
			i++;
		} else if (c == 'P' && i + 1 < format.size() && format[i + 1] == 'R') {
			tokens.insert(tokens.begin(), Token {OPEN, '<', {}});
			tokens.push_back({CLOSE, '>', {}});
			i++;
		} else {
			tokens.push_back({OTHER, c, {}});
		}
		i++;
	}
	vector<Token> grouped;
	Token group {GROUP, 0, {}};
	for (auto &token : tokens) {
		if (token.kind == DIGITS || token.kind == SEP) {
			group.members.push_back(token.kind);
			continue;
		}
		if (!group.members.empty()) {
			grouped.push_back(group);
			group.members.clear();
		}
		grouped.push_back(token);
	}
	if (!group.members.empty()) {
		grouped.push_back(group);
	}
	auto index_of = [&](Kind kind) -> int64_t {
		for (idx_t i = 0; i < grouped.size(); i++) {
			if (grouped[i].kind == kind) {
				return int64_t(i);
			}
		}
		return -1;
	};
	auto first_dollar = index_of(DOLLAR), first_digit = index_of(GROUP), first_point = index_of(POINT);
	if (first_digit == -1) {
		fail("WRONG_NUM_DIGIT", " The format string requires at least one number digit.");
	}
	if (first_digit < first_dollar) {
		fail("CUR_MUST_BEFORE_DIGIT", " Currency characters must appear before any digits in the number format.");
	}
	if (first_point != -1 && first_point < first_dollar) {
		fail("CUR_MUST_BEFORE_DEC", " Currency characters must appear before any decimal point in the number format.");
	}
	for (idx_t i = 0; i < grouped.size(); i++) {
		if (grouped[i].kind != GROUP) {
			continue;
		}
		// Spark reverses the group's tokens; the checks are symmetric
		auto &m = grouped[i].members;
		bool before_point = first_point == -1 || int64_t(i) < first_point;
		if (before_point) {
			for (idx_t j = 0; j < m.size(); j++) {
				if (m[j] == SEP && (j == 0 || j + 1 == m.size() || m[j - 1] == SEP || m[j + 1] == SEP)) {
					fail("CONT_THOUSANDS_SEPS", " Thousands separators (, or G) must have digits in between them in the "
					                            "number format.");
				}
			}
		} else if (int64_t(i) > first_point) {
			for (auto kind : m) {
				if (kind == SEP) {
					fail("THOUSANDS_SEPS_MUST_BEFORE_DEC", " Thousands separators (, or G) may not appear after the "
					                                       "decimal point in the number format.");
				}
			}
		}
	}
	for (auto kind : {POINT, SIGN, MINUS, DOLLAR, CLOSE}) {
		idx_t count = 0;
		for (auto &token : grouped) {
			count += token.kind == kind;
		}
		if (count > 1) {
			static const char *const NAMES[] = {"digit sequence", ". or D", ", or G", "$", "S", "MI", "PR", "PR"};
			fail("WRONG_NUM_TOKEN", StringUtil::Format(" At most one %s is allowed in the number format.", NAMES[kind]));
		}
	}
	// [PR] [MI | S] [$] [digits] [. | D] [digits] [$] [PR | MI | S]
	const vector<vector<Kind>> allowed = {{OPEN}, {MINUS, SIGN}, {DOLLAR}, {GROUP}, {POINT}, {GROUP}, {DOLLAR},
	                                      {MINUS, SIGN, CLOSE}};
	idx_t at = 0;
	for (auto &kinds : allowed) {
		if (at < grouped.size() && std::find(kinds.begin(), kinds.end(), grouped[at].kind) != kinds.end()) {
			at++;
		}
	}
	if (at < grouped.size()) {
		auto &token = grouped[at];
		string name;
		switch (token.kind) {
		case GROUP:
			name = "digit sequence";
			break;
		case POINT:
			name = ". or D";
			break;
		case DOLLAR:
			name = "$";
			break;
		case SIGN:
			name = "S";
			break;
		case MINUS:
			name = "MI";
			break;
		case OPEN:
		case CLOSE:
			name = "PR";
			break;
		default:
			name = string("character '") + token.c + "''";
		}
		fail("UNEXPECTED_TOKEN", " Found the unexpected " + name + " in the format string; the structure of the valid "
		                         "format is [MI|S] [$] [0|9|G|,]* [.|D] [0|9]* [$] [PR|MI|S].");
	}
}

namespace {

//! to_char_impl(text, format): a foldable format is validated when the call is bound, as Spark's ToCharacter does
unique_ptr<FunctionData> ToCharBind(BindScalarFunctionInput &input) {
	auto &format = *input.GetArguments()[1];
	Value value;
	if (format.IsFoldable() && !format.HasParameter() &&
	    ExpressionExecutor::TryEvaluateScalar(input.GetClientContext(), format, value) && !value.IsNull()) {
		CheckSparkNumberFormat(value.ToString());
	}
	return nullptr;
}

void ToCharKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t number, string_t fmt) -> optional<string_t> {
		    NumberFormat format(fmt.GetString());
		    string out;
		    if (!format.Format(number.GetString(), out)) {
			    return optional<string_t>();
		    }
		    return StringVector::AddString(result, out);
	    });
}

template <bool TRY>
void ToNumberKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t input, string_t fmt) -> optional<string_t> {
		    NumberFormat format(fmt.GetString());
		    string number;
		    if (!format.Parse(input.GetString(), number)) {
			    if (TRY) {
				    return optional<string_t>();
			    }
			    throw InvalidInputException("[INVALID_FORMAT.MISMATCH_INPUT] The input '%s' does not match the format "
			                                "'%s'.",
			                                input.GetString(), fmt.GetString());
		    }
		    // Spark builds Decimal(digits, precision, scale) of the format: digits before the point past
		    // precision - scale do not fit, an error also for try_to_number (Decimal.set, not a format mismatch)
		    auto point = number.find('.');
		    auto integral = number.substr(number[0] == '-' ? 1 : 0, point - (number[0] == '-' ? 1 : 0));
		    while (integral.size() > 1 && integral[0] == '0') {
			    integral.erase(0, 1);
		    }
		    if (integral != "0" && integral.size() > format.int_digits) {
			    throw InvalidInputException("[NUMERIC_VALUE_OUT_OF_RANGE] %s cannot be represented as Decimal(%llu, "
			                                "%llu). If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass "
			                                "this error, and return NULL instead.",
			                                number, (unsigned long long)(format.int_digits + format.frac_digits),
			                                (unsigned long long)format.frac_digits);
		    }
		    return StringVector::AddString(result, number);
	    });
}

//===----------------------------------------------------------------------===//
// XML + XPath subset: location paths (/, //, *, text(), @attr, [n]), sum(), count()
//===----------------------------------------------------------------------===//
struct XmlNode {
	string name; // element name, "#text" or "@attr"
	string value;
	vector<unique_ptr<XmlNode>> children;
	vector<unique_ptr<XmlNode>> attributes;

	string StringValue() const {
		if (name == "#text" || (!name.empty() && name[0] == '@')) {
			return value;
		}
		string out;
		for (auto &child : children) {
			out += child->StringValue();
		}
		return out;
	}
};

struct XmlParser {
	explicit XmlParser(const string &s) : text(s) {
	}
	const string &text;
	idx_t pos = 0;

	static string Decode(const string &s) {
		string out;
		for (idx_t i = 0; i < s.size(); i++) {
			if (s[i] == '&') {
				auto end = s.find(';', i);
				if (end != string::npos) {
					auto entity = s.substr(i + 1, end - i - 1);
					if (entity == "lt") {
						out += '<';
					} else if (entity == "gt") {
						out += '>';
					} else if (entity == "amp") {
						out += '&';
					} else if (entity == "quot") {
						out += '"';
					} else if (entity == "apos") {
						out += '\'';
					} else {
						out += s.substr(i, end - i + 1);
					}
					i = end;
					continue;
				}
			}
			out += s[i];
		}
		return out;
	}

	unique_ptr<XmlNode> ParseDocument() {
		auto root = make_uniq<XmlNode>();
		root->name = "#document";
		while (pos < text.size()) {
			SkipMisc();
			if (pos >= text.size()) {
				break;
			}
			if (text[pos] != '<') {
				throw InvalidInputException("Invalid XML document");
			}
			root->children.push_back(ParseElement());
			SkipMisc();
		}
		if (root->children.empty()) {
			throw InvalidInputException("Invalid XML document");
		}
		return root;
	}
	void SkipMisc() {
		while (pos < text.size()) {
			if (isspace((unsigned char)text[pos])) {
				pos++;
			} else if (text.compare(pos, 2, "<?") == 0) {
				pos = text.find("?>", pos) + 2;
			} else if (text.compare(pos, 4, "<!--") == 0) {
				pos = text.find("-->", pos) + 3;
			} else {
				break;
			}
		}
	}
	unique_ptr<XmlNode> ParseElement() {
		pos++; // '<'
		auto node = make_uniq<XmlNode>();
		while (pos < text.size() && !isspace((unsigned char)text[pos]) && text[pos] != '>' && text[pos] != '/') {
			node->name += text[pos++];
		}
		while (true) {
			while (pos < text.size() && isspace((unsigned char)text[pos])) {
				pos++;
			}
			if (pos >= text.size()) {
				throw InvalidInputException("Invalid XML document");
			}
			if (text[pos] == '/') {
				pos += 2;
				return node;
			}
			if (text[pos] == '>') {
				pos++;
				break;
			}
			string attr;
			while (pos < text.size() && text[pos] != '=' && !isspace((unsigned char)text[pos])) {
				attr += text[pos++];
			}
			while (pos < text.size() && text[pos] != '"' && text[pos] != '\'') {
				pos++;
			}
			char quote = text[pos++];
			auto end = text.find(quote, pos);
			auto attribute = make_uniq<XmlNode>();
			attribute->name = "@" + attr;
			attribute->value = Decode(text.substr(pos, end - pos));
			node->attributes.push_back(std::move(attribute));
			pos = end + 1;
		}
		while (pos < text.size()) {
			if (text.compare(pos, 2, "</") == 0) {
				pos = text.find('>', pos) + 1;
				return node;
			}
			if (text.compare(pos, 4, "<!--") == 0) {
				pos = text.find("-->", pos) + 3;
				continue;
			}
			if (text.compare(pos, 9, "<![CDATA[") == 0) {
				auto end = text.find("]]>", pos);
				auto t = make_uniq<XmlNode>();
				t->name = "#text";
				t->value = text.substr(pos + 9, end - pos - 9);
				node->children.push_back(std::move(t));
				pos = end + 3;
				continue;
			}
			if (text[pos] == '<') {
				node->children.push_back(ParseElement());
				continue;
			}
			auto end = text.find('<', pos);
			auto t = make_uniq<XmlNode>();
			t->name = "#text";
			t->value = Decode(text.substr(pos, end - pos));
			node->children.push_back(std::move(t));
			pos = end;
		}
		throw InvalidInputException("Invalid XML document");
	}
};

using NodeSet = vector<const XmlNode *>;

void Descendants(const XmlNode &node, NodeSet &out) {
	for (auto &child : node.children) {
		out.push_back(child.get());
		Descendants(*child, out);
	}
}

NodeSet EvaluatePath(const XmlNode &document, const string &path_p) {
	string path = path_p;
	StringUtil::Trim(path);
	NodeSet current = {&document};
	idx_t i = 0;
	bool descendant = false;
	if (StringUtil::StartsWith(path, "//")) {
		descendant = true;
		i = 2;
	} else if (StringUtil::StartsWith(path, "/")) {
		i = 1;
	}
	while (i <= path.size()) {
		auto end = path.find('/', i);
		string step = path.substr(i, end == string::npos ? string::npos : end - i);
		int64_t index = -1;
		auto bracket = step.find('[');
		if (bracket != string::npos) {
			index = std::stoll(step.substr(bracket + 1, step.find(']') - bracket - 1));
			step = step.substr(0, bracket);
		}
		NodeSet next;
		for (auto node : current) {
			NodeSet candidates;
			if (descendant) {
				Descendants(*node, candidates);
			} else {
				for (auto &child : node->children) {
					candidates.push_back(child.get());
				}
			}
			NodeSet matched;
			if (!step.empty() && step[0] == '@') {
				NodeSet owners = descendant ? candidates : NodeSet {node};
				for (auto owner : owners) {
					for (auto &attr : owner->attributes) {
						if (step == "@*" || attr->name == step) {
							matched.push_back(attr.get());
						}
					}
				}
			} else {
				for (auto candidate : candidates) {
					bool is_text = candidate->name == "#text";
					if ((step == "text()" && is_text) || (step == "node()") ||
					    (!is_text && (step == "*" || candidate->name == step))) {
						matched.push_back(candidate);
					}
				}
			}
			if (index > 0) {
				if (idx_t(index) <= matched.size()) {
					next.push_back(matched[index - 1]);
				}
			} else {
				next.insert(next.end(), matched.begin(), matched.end());
			}
		}
		current = next;
		descendant = false;
		if (end == string::npos) {
			break;
		}
		i = end + 1;
		if (i < path.size() && path[i] == '/') {
			descendant = true;
			i++;
		}
	}
	return current;
}

double ToNumber(const string &s) {
	string v = s;
	StringUtil::Trim(v);
	char *end;
	double d = strtod(v.c_str(), &end);
	if (v.empty() || *end != '\0') {
		return std::nan("");
	}
	return d;
}

//! An XPath expression of number literals and + / - ("1", "-2.5", ".5", "2024-01-01" = 2022): its value
bool XPathNumberLiteral(const string &expr_p, double &out) {
	string expr = expr_p;
	StringUtil::Trim(expr);
	if (expr.empty() || !(isdigit((unsigned char)expr[0]) || expr[0] == '-' || expr[0] == '.')) {
		return false;
	}
	for (auto c : expr) {
		if (!isdigit((unsigned char)c) && c != '.' && c != '-' && c != '+' && c != ' ') {
			return false;
		}
	}
	idx_t pos = 0;
	auto skip = [&]() {
		while (pos < expr.size() && expr[pos] == ' ') {
			pos++;
		}
	};
	// Number ::= Digits ('.' Digits?)? | '.' Digits, after any unary minus signs
	auto unary = [&](double &value) {
		bool negative = false;
		skip();
		while (pos < expr.size() && expr[pos] == '-') {
			negative = !negative;
			pos++;
			skip();
		}
		idx_t start = pos;
		while (pos < expr.size() && isdigit((unsigned char)expr[pos])) {
			pos++;
		}
		bool digits = pos > start;
		if (pos < expr.size() && expr[pos] == '.') {
			pos++;
			idx_t fraction = pos;
			while (pos < expr.size() && isdigit((unsigned char)expr[pos])) {
				pos++;
			}
			digits = digits || pos > fraction;
		}
		if (!digits) {
			return false;
		}
		value = strtod(expr.substr(start, pos - start).c_str(), nullptr);
		value = negative ? -value : value;
		return true;
	};
	double total;
	if (!unary(total)) {
		return false;
	}
	skip();
	while (pos < expr.size()) {
		char op = expr[pos++];
		double operand;
		if ((op != '+' && op != '-') || !unary(operand)) {
			return false;
		}
		total = op == '+' ? total + operand : total - operand;
		skip();
	}
	out = total;
	return true;
}

//! XPath's string() of a number: an integral value without a fraction, otherwise the shortest decimal form
string XPathNumberString(double value) {
	if (std::isnan(value)) {
		return "NaN";
	}
	if (value == std::floor(value) && std::fabs(value) < 1e18) {
		return std::to_string((long long)value);
	}
	char buffer[64];
	for (int precision = 1; precision <= 17; precision++) {
		snprintf(buffer, sizeof(buffer), "%.*g", precision, value);
		if (strtod(buffer, nullptr) == value) {
			break;
		}
	}
	return buffer;
}

static bool XPathSupportedPath(const string &path_p);
[[noreturn]] static void XPathUnsupported(const string &path);

//! evaluates an XPath expression to a number (sum(), count(), or the first node's value)
double EvaluateNumber(const XmlNode &document, const string &expr_p) {
	string expr = expr_p;
	StringUtil::Trim(expr);
	double literal;
	if (XPathNumberLiteral(expr, literal)) {
		return literal;
	}
	auto check = [](const string &path) {
		if (!XPathSupportedPath(path)) {
			XPathUnsupported(path);
		}
	};
	if (StringUtil::StartsWith(expr, "sum(") && expr.back() == ')') {
		check(expr.substr(4, expr.size() - 5));
		double total = 0;
		for (auto node : EvaluatePath(document, expr.substr(4, expr.size() - 5))) {
			total += ToNumber(node->StringValue());
		}
		return total;
	}
	if (StringUtil::StartsWith(expr, "count(") && expr.back() == ')') {
		check(expr.substr(6, expr.size() - 7));
		return double(EvaluatePath(document, expr.substr(6, expr.size() - 7)).size());
	}
	check(expr);
	auto nodes = EvaluatePath(document, expr);
	if (nodes.empty()) {
		return std::nan("");
	}
	return ToNumber(nodes[0]->StringValue());
}

//! An XPath expression whose value is a number, a string or a boolean, not a node set (a number, a string literal, a
//! numeric or string function): xpath() raises for it (javax.xml's "Can not convert #NUMBER to a NodeList")
bool XPathIsScalarExpression(const string &path) {
	auto expr = path;
	StringUtil::Trim(expr);
	if (expr.empty()) {
		return false;
	}
	char c = expr[0];
	if (isdigit((unsigned char)c) || c == '-' || c == '\'' || c == '"' ||
	    (c == '.' && expr.size() > 1 && isdigit((unsigned char)expr[1]))) {
		return true;
	}
	for (auto name : {"count(", "sum(", "number(", "string(", "boolean(", "concat(", "contains(", "starts-with(",
	                  "string-length(", "normalize-space(", "substring(", "substring-before(", "substring-after(",
	                  "translate(", "not(", "true(", "false(", "floor(", "ceiling(", "round(", "name(", "local-name(",
	                  "position(", "last("}) {
		if (StringUtil::StartsWith(expr, name)) {
			return true;
		}
	}
	return false;
}

//! The forms of an invalid XPath that Xalan (Spark's XPath engine) rejects wherever they appear, checked live in Spark
//! 3.5.10; Xalan's tokenizer accepts much that XPath 1.0 does not (a%b, a{b, a~b, a&b, a#b, a;b, a? are names), so
//! only these are raised: a backslash, a comma outside parentheses, a number followed by a letter (1e3, 2a), two names
//! separated by blanks without an operator (a b), '!' not before '=', '^', an unbalanced '(' / '[', an unterminated
//! quote, and '%', '{' or '\\' where a location step starts
static void XPathCheckSyntax(const string &text) {
	auto fail = [&](const string &reason) {
		throw InvalidInputException("java.lang.RuntimeException: Invalid XPath '%s'javax.xml.transform."
		                            "TransformerException: %s",
		                            text, reason);
	};
	auto is_name = [](unsigned char c) {
		return isalnum(c) || c == '_' || c == '-' || c == '.' || c >= 0x80;
	};
	static const unordered_set<string> OPERATORS = {"and", "or", "div", "mod"};
	vector<char> open;
	bool step_start = true; // a location step may start here
	string last_word;       // the previous name token at depth 0, when only blanks follow it
	bool after_blank = false;
	for (idx_t i = 0; i < text.size(); i++) {
		auto c = (unsigned char)text[i];
		if (c == '\'' || c == '"') {
			auto end = text.find(char(c), i + 1);
			if (end == string::npos) {
				fail(c == '"' ? "misquoted literal... expected double quote!" : "misquoted literal... expected single quote!");
			}
			i = end;
			step_start = false;
			last_word.clear();
			continue;
		}
		if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
			after_blank = !last_word.empty();
			continue;
		}
		if (c == '\\') {
			fail("Extra illegal tokens: '\\'");
		}
		if (step_start && (c == '%' || c == '{')) {
			fail("A location path was expected, but the following token was encountered:  " + text.substr(i));
		}
		if (c == '^' || (c == '!' && (i + 1 >= text.size() || text[i + 1] != '='))) {
			fail(string("Extra illegal tokens: '") + char(c) + "'");
		}
		if (c == ',' && open.empty()) {
			fail("Extra illegal tokens: ','");
		}
		if (c == '(' || c == '[') {
			open.push_back(char(c));
		} else if (c == ')' || c == ']') {
			if (open.empty() || open.back() != (c == ')' ? '(' : '[')) {
				fail(string("Extra illegal tokens: '") + char(c) + "'");
			}
			open.pop_back();
		}
		if (is_name(c) && c != '-') {
			idx_t j = i;
			while (j < text.size() && (is_name((unsigned char)text[j]) || text[j] == ':' || text[j] == '*')) {
				j++;
			}
			auto word = text.substr(i, j - i);
			if (isdigit((unsigned char)word[0]) || (word[0] == '.' && word.size() > 1 && isdigit((unsigned char)word[1]))) {
				for (auto ch : word) {
					if (isalpha((unsigned char)ch)) {
						fail(word + " could not be formatted to a number!");
					}
				}
			}
			bool is_operator = OPERATORS.count(word) > 0;
			if (after_blank && open.empty() && !is_operator && !OPERATORS.count(last_word) &&
			    !(j < text.size() && text[j] == '(')) {
				fail("Extra illegal tokens: '" + word + "'");
			}
			last_word = word;
			after_blank = false;
			step_start = is_operator;
			i = j - 1;
			continue;
		}
		last_word.clear();
		after_blank = false;
		step_start = c == '/' || c == '(' || c == '[' || c == '|' || c == ',' || c == '=' || c == '<' || c == '>' ||
		             c == '+' || c == '!' || c == '-';
	}
	if (!open.empty()) {
		fail(open.back() == '(' ? "Expected ), but found: " : "A location path was expected, but the end of the XPath "
		                                                       "expression was found instead.");
	}
}

//! The XPath the dialect evaluates: a location path ('/' or '//' first, steps joined by '/' or '//', a step a name, '*',
//! text(), node(), @name or @*, with at most one [n] predicate of a positive integer), and for the number functions
//! sum(path) / count(path); a number expression (1 + 2) is handled by the callers. Anything else (operators, other
//! functions, axes, '.', '..', other predicates) raises SPARK_DIALECT_UNSUPPORTED_XPATH rather than giving a wrong value
static bool XPathSupportedPath(const string &path_p) {
	string path = path_p;
	StringUtil::Trim(path);
	idx_t i = 0;
	if (StringUtil::StartsWith(path, "//")) {
		i = 2;
	} else if (StringUtil::StartsWith(path, "/")) {
		i = 1;
	}
	if (i >= path.size()) {
		return false;
	}
	while (true) {
		auto end = path.find('/', i);
		auto step = path.substr(i, end == string::npos ? string::npos : end - i);
		auto bracket = step.find('[');
		if (bracket != string::npos) {
			auto close = step.find(']', bracket);
			if (close != step.size() - 1) {
				return false;
			}
			auto index = step.substr(bracket + 1, close - bracket - 1);
			if (index.empty() || index.size() > 18 || index.find_first_not_of("0123456789") != string::npos ||
			    index.find_first_not_of('0') == string::npos) {
				return false;
			}
			step = step.substr(0, bracket);
		}
		if (step.empty()) {
			return false;
		}
		if (step != "*" && step != "text()" && step != "node()" && step != "@*") {
			auto name = step[0] == '@' ? step.substr(1) : step;
			if (name.empty() || name == "." || name == ".." || isdigit((unsigned char)name[0]) || name[0] == '-') {
				return false;
			}
			for (auto ch : name) {
				auto c = (unsigned char)ch;
				// Xalan's tokenizer also takes these into a name (a%b, a{b, a~b, a&b, a`b, a#b, a;b, a? in Spark 3.5.10)
				if (!(isalnum(c) || c >= 0x80 || strchr("_-.%{~&`#;?", c))) {
					return false;
				}
			}
		}
		if (end == string::npos) {
			return true;
		}
		i = end + 1;
		if (i < path.size() && path[i] == '/') {
			i++;
		}
		if (i >= path.size()) {
			return false;
		}
	}
}

[[noreturn]] static void XPathUnsupported(const string &path) {
	throw InvalidInputException("[SPARK_DIALECT_UNSUPPORTED_XPATH] The XPath expression '%s' is beyond what spark_dialect "
	                            "evaluates (location paths of names, *, @attributes, text(), node() and [n]; sum() and "
	                            "count() of one in the number functions). A class of the dialect, not of Spark: Spark "
	                            "evaluates it; SQLSTATE 0A000",
	                            path);
}

//! UDFXPathUtil.eval: a zero-length document or path is NULL before anything is parsed (whitespace is not empty)
static bool XPathEmptyInput(const string_t &xml, const string_t &path) {
	if (xml.GetSize() == 0 || path.GetSize() == 0) {
		return true;
	}
	// a path of only whitespace compiles to no expression (Xalan's XPath parser)
	auto text = path.GetString();
	if (text.find_first_not_of(" \t\n\r") == string::npos) {
		throw InvalidInputException("java.lang.RuntimeException: Invalid XPath '%s'javax.xml.transform."
		                            "TransformerException: Empty expression!",
		                            text);
	}
	XPathCheckSyntax(text);
	return false;
}

void XPathListKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto entries = FlatVector::GetDataMutable<list_entry_t>(result);
	vector<vector<pair<bool, string>>> rows(count);
	vector<bool> valid(count, true);
	idx_t total = 0;
	for (idx_t i = 0; i < count; i++) {
		auto xml = args.data[0].GetValue(i);
		auto path = args.data[1].GetValue(i);
		if (xml.IsNull() || path.IsNull() ||
		    XPathEmptyInput(string_t(StringValue::Get(xml)), string_t(StringValue::Get(path)))) {
			valid[i] = false;
			continue;
		}
		auto document = XmlParser(StringValue::Get(xml)).ParseDocument();
		if (XPathIsScalarExpression(StringValue::Get(path))) {
			const char *kind = isdigit((unsigned char)StringValue::Get(path)[0]) ? "#NUMBER" : "#STRING";
			throw InvalidInputException("java.lang.RuntimeException: Invalid XML document: "
			                            "com.sun.org.apache.xpath.internal.XPathException: Can not convert %s to a "
			                            "NodeList! %s",
			                            kind, StringValue::Get(xml));
		}
		if (!XPathSupportedPath(StringValue::Get(path))) {
			XPathUnsupported(StringValue::Get(path));
		}
		for (auto node : EvaluatePath(*document, StringValue::Get(path))) {
			// org.w3c.dom.Node.getNodeValue(): null for elements
			bool has_value = node->name == "#text" || node->name[0] == '@';
			rows[i].emplace_back(has_value, node->value);
		}
		total += rows[i].size();
	}
	ListVector::Reserve(result, total);
	auto &child = ListVector::GetChildMutable(result);
	auto data = FlatVector::GetDataMutable<string_t>(child);
	idx_t offset = 0;
	for (idx_t i = 0; i < count; i++) {
		if (!valid[i]) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			entries[i] = list_entry_t(offset, 0);
			continue;
		}
		entries[i] = list_entry_t(offset, rows[i].size());
		for (auto &item : rows[i]) {
			if (item.first) {
				data[offset] = StringVector::AddString(child, item.second);
			} else {
				FlatVector::ValidityMutable(child).SetInvalid(offset);
			}
			offset++;
		}
	}
	ListVector::SetListSize(result, total);
}

void XPathStringKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t xml, string_t path) -> optional<string_t> {
		    if (XPathEmptyInput(xml, path)) {
			    return optional<string_t>();
		    }
		    auto document = XmlParser(xml.GetString()).ParseDocument();
		    double literal;
		    if (XPathNumberLiteral(path.GetString(), literal)) {
			    return StringVector::AddString(result, XPathNumberString(literal));
		    }
		    if (!XPathSupportedPath(path.GetString())) {
			    XPathUnsupported(path.GetString());
		    }
		    auto nodes = EvaluatePath(*document, path.GetString());
		    string value = nodes.empty() ? "" : nodes[0]->StringValue();
		    return StringVector::AddString(result, value);
	    });
}

void XPathBooleanKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, bool>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t xml, string_t path) -> optional<bool> {
		    if (XPathEmptyInput(xml, path)) {
			    return optional<bool>();
		    }
		    auto document = XmlParser(xml.GetString()).ParseDocument();
		    double literal;
		    if (XPathNumberLiteral(path.GetString(), literal)) {
			    return literal != 0 && !std::isnan(literal); // boolean()
		    }
		    if (!XPathSupportedPath(path.GetString())) {
			    XPathUnsupported(path.GetString());
		    }
		    return !EvaluatePath(*document, path.GetString()).empty();
	    });
}

void XPathNumberKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, double>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t xml, string_t path) -> optional<double> {
		    if (XPathEmptyInput(xml, path)) {
			    return optional<double>();
		    }
		    auto document = XmlParser(xml.GetString()).ParseDocument();
		    return EvaluateNumber(*document, path.GetString());
	    });
}

//! locate(sub, s, p) (StringLocate): 1-based position of sub in s at or after character p; 0 when p is NULL or
//! below 1 (even when sub or s is NULL), NULL when sub or s is NULL, 1 for an empty sub. A kernel rather than a SQL
//! macro so that each argument is evaluated (and bound) once: a macro repeating p made nested calls k^depth.
int32_t LocateFrom(const string_t &sub, const string_t &s, int32_t start) {
	if (sub.GetSize() == 0) {
		return 1;
	}
	auto data = s.GetData();
	auto size = s.GetSize();
	// byte offset of character `start` (characters are code points, like UTF8String)
	idx_t offset = 0;
	int64_t position = 1;
	while (position < start && offset < size) {
		offset++;
		while (offset < size && (data[offset] & 0xC0) == 0x80) {
			offset++;
		}
		position++;
	}
	if (position < start) {
		return 0;
	}
	auto found = std::string_view(data, size).find(std::string_view(sub.GetData(), sub.GetSize()), offset);
	if (found == std::string_view::npos) {
		return 0;
	}
	for (auto i = offset; i < found; i++) {
		if ((data[i] & 0xC0) != 0x80) {
			position++;
		}
	}
	return int32_t(position);
}

void LocateFromKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	UnifiedVectorFormat subs, strings, starts;
	args.data[0].ToUnifiedFormat(subs);
	args.data[1].ToUnifiedFormat(strings);
	args.data[2].ToUnifiedFormat(starts);
	auto sub_data = UnifiedVectorFormat::GetData<string_t>(subs);
	auto string_data = UnifiedVectorFormat::GetData<string_t>(strings);
	auto start_data = UnifiedVectorFormat::GetData<int32_t>(starts);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<int32_t>(result);
	for (idx_t i = 0; i < count; i++) {
		auto si = subs.sel->get_index(i), ti = strings.sel->get_index(i), pi = starts.sel->get_index(i);
		if (!starts.validity.RowIsValid(pi) || start_data[pi] < 1) {
			out[i] = 0;
		} else if (!subs.validity.RowIsValid(si) || !strings.validity.RowIsValid(ti)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
		} else {
			out[i] = LocateFrom(sub_data[si], string_data[ti], start_data[pi]);
		}
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! next_day(d, w) is next_day_from(d, day of week of w, 1 = Monday): the first date after d on that day. A kernel so
//! that d is evaluated (and bound) once
void NextDayFromKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<date_t, int32_t, date_t>(args.data[0], args.data[1], result, args.size(),
	                                                 [](date_t d, int32_t dow) {
		                                                 if (d == date_t::infinity() || d == date_t::ninfinity()) {
			                                                 return d;
		                                                 }
		                                                 auto days = (dow - Date::ExtractISODayOfTheWeek(d) + 6) % 7 + 1;
		                                                 return date_t(d.days + days);
	                                                 });
}

//! time_bucket(width, ts, TIMESTAMP '1970-01-01') of DuckDB (time_bucket.cpp), for the window kernels below
timestamp_t BucketStart(interval_t width, timestamp_t ts) {
	if (width.months == 0) {
		auto width_micros = Interval::GetMicro(width);
		if (width_micros <= 0) {
			throw NotImplementedException("Period must be greater than 0");
		}
		if (!Value::IsFinite(ts)) {
			return ts;
		}
		auto micros = Timestamp::GetEpochMicroSeconds(ts);
		auto result = (micros / width_micros) * width_micros;
		if (micros < 0 && micros % width_micros != 0) {
			result = SubtractOperatorOverflowCheck::Operation<int64_t, int64_t, int64_t>(result, width_micros);
		}
		return Timestamp::FromEpochMicroSeconds(result);
	}
	if (width.days != 0 || width.micros != 0) {
		throw NotImplementedException("Month intervals cannot have day or time component");
	}
	if (width.months < 0) {
		throw NotImplementedException("Period must be greater than 0");
	}
	if (!Value::IsFinite(ts)) {
		return ts;
	}
	auto date = Timestamp::GetDate(ts);
	int32_t months = (Date::ExtractYear(date) - 1970) * 12 + Date::ExtractMonth(date) - 1;
	int32_t result = (months / width.months) * width.months;
	if (months < 0 && months % width.months != 0) {
		result -= width.months;
	}
	int32_t year = (result < 0 && result % 12 != 0) ? 1970 + result / 12 - 1 : 1970 + result / 12;
	int32_t month = (result < 0 && result % 12 != 0) ? result % 12 + 13 : result % 12 + 1;
	return Timestamp::FromDatetime(Date::FromDate(year, month, 1), dtime_t(0));
}

//! window(t, d) (the tumbling window of the time-window grouping): {'start': time_bucket(d, t, epoch), 'end':
//! start + d}; NULL fields (not a NULL struct) when t or d is NULL. A kernel so that t and d are evaluated (and bound)
//! once: the macro repeated them
void SparkWindowKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	UnifiedVectorFormat ts, widths;
	args.data[0].ToUnifiedFormat(ts);
	args.data[1].ToUnifiedFormat(widths);
	auto ts_data = UnifiedVectorFormat::GetData<timestamp_t>(ts);
	auto width_data = UnifiedVectorFormat::GetData<interval_t>(widths);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto &entries = StructVector::GetEntries(result);
	auto starts = FlatVector::GetDataMutable<timestamp_t>(entries[0]);
	auto ends = FlatVector::GetDataMutable<timestamp_t>(entries[1]);
	for (idx_t i = 0; i < count; i++) {
		auto ti = ts.sel->get_index(i), wi = widths.sel->get_index(i);
		if (!ts.validity.RowIsValid(ti) || !widths.validity.RowIsValid(wi)) {
			FlatVector::ValidityMutable(entries[0]).SetInvalid(i);
			FlatVector::ValidityMutable(entries[1]).SetInvalid(i);
			continue;
		}
		starts[i] = BucketStart(width_data[wi], ts_data[ti]);
		ends[i] = AddOperator::Operation<timestamp_t, interval_t, timestamp_t>(starts[i], width_data[wi]);
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! sliding_windows(t, d, s): the windows of length d, sliding by s, that contain t: start = time_bucket(s, t, epoch)
//! - k * s for k in [0, ceil(epoch(d) / epoch(s))), end = start + d, kept when start <= t < end. Empty for a NULL t,
//! NULL for a NULL d or s
void SlidingWindowsKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	UnifiedVectorFormat ts, durations, slides;
	args.data[0].ToUnifiedFormat(ts);
	args.data[1].ToUnifiedFormat(durations);
	args.data[2].ToUnifiedFormat(slides);
	auto ts_data = UnifiedVectorFormat::GetData<timestamp_t>(ts);
	auto duration_data = UnifiedVectorFormat::GetData<interval_t>(durations);
	auto slide_data = UnifiedVectorFormat::GetData<interval_t>(slides);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto list_entries = FlatVector::GetDataMutable<list_entry_t>(result);
	auto epoch = [](interval_t i) {
		int64_t years = i.months / Interval::MONTHS_PER_YEAR;
		int64_t days = Interval::DAYS_PER_YEAR * years + Interval::DAYS_PER_MONTH * (i.months % Interval::MONTHS_PER_YEAR) +
		               i.days;
		int64_t seconds = days * Interval::SECS_PER_DAY + years * (Interval::SECS_PER_DAY / 4);
		return double(seconds) + double(i.micros) / double(Interval::MICROS_PER_SEC);
	};
	vector<pair<timestamp_t, timestamp_t>> windows;
	idx_t offset = 0;
	for (idx_t i = 0; i < count; i++) {
		auto ti = ts.sel->get_index(i), di = durations.sel->get_index(i), si = slides.sel->get_index(i);
		list_entries[i].offset = offset;
		list_entries[i].length = 0;
		if (!durations.validity.RowIsValid(di) || !slides.validity.RowIsValid(si)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		auto d = duration_data[di], s = slide_data[si];
		auto n = int64_t(std::ceil(epoch(d) / epoch(s)));
		if (!ts.validity.RowIsValid(ti)) {
			continue;
		}
		auto t = ts_data[ti];
		auto bucket = BucketStart(s, t);
		windows.clear();
		for (int64_t k = 0; k < n; k++) {
			auto start = SubtractOperator::Operation<timestamp_t, interval_t, timestamp_t>(
			    bucket, MultiplyOperator::Operation<interval_t, int64_t, interval_t>(s, k));
			auto end = AddOperator::Operation<timestamp_t, interval_t, timestamp_t>(start, d);
			if (start <= t && t < end) {
				windows.emplace_back(start, end);
			}
		}
		if (windows.empty()) {
			continue;
		}
		ListVector::Reserve(result, offset + windows.size());
		auto &child = ListVector::GetChildMutable(result);
		auto &fields = StructVector::GetEntries(child);
		auto starts = FlatVector::GetDataMutable<timestamp_t>(fields[0]);
		auto ends = FlatVector::GetDataMutable<timestamp_t>(fields[1]);
		for (auto &w : windows) {
			starts[offset] = w.first;
			ends[offset] = w.second;
			offset++;
		}
		list_entries[i].length = windows.size();
		ListVector::SetListSize(result, offset);
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! width_bucket(v, min, max, n) (WidthBucket.computeBucketNumberNotNull): NULL for a NULL argument, n <= 0 or
//! Long.MaxValue, a NaN v, min = max or a NaN / infinite bound. A kernel so that each argument is evaluated (and
//! bound) once: the macro used min and max nine times each
void WidthBucketKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	UnifiedVectorFormat formats[4];
	for (idx_t c = 0; c < 4; c++) {
		args.data[c].ToUnifiedFormat(formats[c]);
	}
	auto values = UnifiedVectorFormat::GetData<double>(formats[0]);
	auto mins = UnifiedVectorFormat::GetData<double>(formats[1]);
	auto maxs = UnifiedVectorFormat::GetData<double>(formats[2]);
	auto buckets = UnifiedVectorFormat::GetData<int64_t>(formats[3]);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<int64_t>(result);
	for (idx_t i = 0; i < count; i++) {
		idx_t idx[4];
		bool valid = true;
		for (idx_t c = 0; c < 4; c++) {
			idx[c] = formats[c].sel->get_index(i);
			valid = valid && formats[c].validity.RowIsValid(idx[c]);
		}
		if (!valid) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		double value = values[idx[0]], min = mins[idx[1]], max = maxs[idx[2]];
		int64_t n = buckets[idx[3]];
		if (n <= 0 || n == NumericLimits<int64_t>::Maximum() || std::isnan(value) || min == max || !std::isfinite(min) ||
		    !std::isfinite(max)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		double lower = std::min(min, max), upper = std::max(min, max);
		if (min < max) {
			out[i] = value < lower ? 0 : value >= upper ? n + 1 : int64_t(double(n) * (value - lower) / (max - min)) + 1;
		} else {
			out[i] = value > upper ? 0 : value <= lower ? n + 1 : int64_t(double(n) * (upper - value) / (min - max)) + 1;
		}
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! exists(a, f) / forall(a, f) over the list of f's results (list_transform(a, f)), so that a and f appear once:
//! NULL for a NULL array; exists: true if any element is true, else NULL if any is NULL and three-valued logic is on
//! (spark.sql.legacy.followThreeValuedLogicInArrayExists), else false; forall: false if any element is false, else
//! NULL if any is NULL, else true
template <bool FORALL>
void ArrayQuantifierKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	auto &lists = args.data[0];
	UnifiedVectorFormat list_format, child_format, flag_format;
	lists.ToUnifiedFormat(list_format);
	ListVector::GetChild(lists).ToUnifiedFormat(child_format);
	args.data[1].ToUnifiedFormat(flag_format);
	auto entries = UnifiedVectorFormat::GetData<list_entry_t>(list_format);
	auto values = UnifiedVectorFormat::GetData<bool>(child_format);
	auto flags = UnifiedVectorFormat::GetData<bool>(flag_format);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<bool>(result);
	for (idx_t i = 0; i < count; i++) {
		auto li = list_format.sel->get_index(i);
		if (!list_format.validity.RowIsValid(li)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		auto fi = flag_format.sel->get_index(i);
		bool three_valued = flag_format.validity.RowIsValid(fi) && flags[fi];
		bool decided = false, any_null = false;
		auto &entry = entries[li];
		for (idx_t j = 0; j < entry.length && !decided; j++) {
			auto ci = child_format.sel->get_index(entry.offset + j);
			if (!child_format.validity.RowIsValid(ci)) {
				any_null = true;
			} else if (values[ci] != FORALL) {
				decided = true;
			}
		}
		if (decided) {
			out[i] = !FORALL;
		} else if (any_null && three_valued) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
		} else {
			out[i] = FORALL;
		}
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! A time zone argument as a zone id DuckDB's ICU accepts: Spark's offset forms (+05:30, -0800, GMT+5, UTC-07:00,
//! UT+1, Z) become custom ids (GMT+05:30), short ids (PST, IST, ...) their regions; an offset Java rejects is an
//! error; anything else (region ids) is passed on as it is
struct ZoneIdBindData : public FunctionData {
	explicit ZoneIdBindData(bool strict_p) : strict(strict_p) {
	}
	bool strict;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<ZoneIdBindData>(strict);
	}
	bool Equals(const FunctionData &other) const override {
		return strict == other.Cast<ZoneIdBindData>().strict;
	}
};

//! spark_strict rejects the zone ids ZoneId.of rejects because of their case: decided once, when the call is bound
unique_ptr<FunctionData> ZoneIdBind(BindScalarFunctionInput &input) {
	auto &dialect = ClientConfig::GetConfig(input.GetClientContext()).current_dialect;
	return make_uniq<ZoneIdBindData>(dialect.has_value() && *dialect == "spark_strict");
}

void ZoneIdKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	// Spark implicitly casts any atomic zone argument to STRING; the invalid id is then rejected at run time
	Vector text(LogicalType::VARCHAR);
	if (args.data[0].GetType().id() != LogicalTypeId::VARCHAR) {
		VectorOperations::DefaultCast(args.data[0], text, args.size());
	}
	auto &source = args.data[0].GetType().id() == LogicalTypeId::VARCHAR ? args.data[0] : text;
	// consecutive rows often repeat a zone: the previous answer is reused
	string previous_id;
	string_t previous_result;
	bool has_previous = false;
	UnaryExecutor::Execute<string_t, string_t>(source, result, args.size(), [&](string_t s) {
		if (has_previous && s.GetSize() == previous_id.size() && memcmp(s.GetData(), previous_id.data(), previous_id.size()) == 0) {
			return previous_result;
		}
		auto id = s.GetString();
		// the answer for an id is fixed, so ids seen before on this thread are looked up
		thread_local std::unordered_map<string, string> known;
		auto cached = known.find(id);
		if (cached != known.end()) {
			previous_id = id;
			previous_result = StringVector::AddString(result, cached->second);
			has_previous = true;
			return previous_result;
		}
		auto answer = [&](string_t value) {
			previous_id = id;
			previous_result = value;
			has_previous = true;
			if (known.size() < 4096) {
				known.emplace(id, value.GetString());
			}
			return value;
		};
		if (id == "Z" || id == "UT") {
			return answer(StringVector::AddString(result, "UTC"));
		}
		string canonical;
		switch (SparkParseZoneOffset(id, canonical)) {
		case ZoneOffsetForm::VALID:
			return answer(StringVector::AddString(result, canonical));
		case ZoneOffsetForm::INVALID:
			throw InvalidInputException("Invalid ID for offset-based ZoneId: %s", id);
		default:
			break;
		}
		auto mapped = SparkNormalizeTimeZone(id);
		if (mapped.empty() && SparkZoneIdCaseMismatch(id)) {
			// java.time's ZoneId.of is case-sensitive: Spark raises at run time in both dialects
			throw InvalidInputException("Unknown time-zone ID: %s", id);
		}
		return answer(mapped.empty() ? StringVector::AddString(result, id) : StringVector::AddString(result, mapped));
	});
}

unique_ptr<Expression> BindZoneId(FunctionBindExpressionInput &input) {
	switch (input.children[0]->GetReturnType().id()) {
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY:
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::MAP:
	case LogicalTypeId::UNION:
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve the time zone argument due to "
		                      "data type mismatch: the input type %s is not \"STRING\".",
		                      input.children[0]->GetReturnType().ToString());
	default:
		return nullptr;
	}
}

} // namespace

void RegisterSparkExtras(ExtensionLoader &loader) {
	{
		ScalarFunction zone_id(Identifier("zone_id"), {LogicalType::ANY}, LogicalType::VARCHAR, ZoneIdKernel);
		zone_id.SetBindCallback(ZoneIdBind);
		zone_id.SetBindExpressionCallback(BindZoneId);
		RegisterFallible(loader, std::move(zone_id));
	}
	{
		string values;
		for (auto &entry : SPARK_SQL_KEYWORDS) {
			bool reserved = entry.reserved || SparkAnsiReservedKeyword(entry.keyword);
			values += string(values.empty() ? "" : ", ") + "('" + entry.keyword + "', " + (reserved ? "true" : "false") + ")";
		}
		// a keyword is reserved under ANSI mode with spark.sql.ansi.enforceReservedKeywords
		auto parser = Parser::GetBuiltinParser();
		parser.ParseQuery("CREATE MACRO sql_keywords() AS TABLE SELECT keyword, reserved AND "
		                  "coalesce(TRY_CAST(current_setting('spark_ansi_enabled') AS BOOLEAN), false) AND "
		                  "lower(system.spark.spark_conf_get('spark.sql.ansi.enforceReservedKeywords')) = 'true' "
		                  "AS reserved FROM (VALUES " + values + ") AS t(keyword, reserved)");
		auto &create = parser.statements[0]->Cast<CreateStatement>();
		auto &info = create.info->Cast<CreateMacroInfo>();
		info.SetQualifiedName(QualifiedName({Identifier(SPARK_SCHEMA)}, Identifier("sql_keywords")));
		info.internal = true;
		loader.RegisterFunction(info);
	}
	// Spark's range() table function: one BIGINT column named id (DuckDB's is named range); one macro per
	// argument count (the tokenizer picks it), the optional 4th argument (numPartitions) is ignored.
	// A range of 2^63 elements or more is empty in Spark 3.5.10 (an emulated defect, known_differences.md:
	// RangeExec's whole-stage codegen passes numElements.toLong, which wraps negative, so every partition gets no
	// row; independent of the partitioning): the end becomes the start
	auto wrapped_end = [](const string &start, const string &end, const string &step) {
		auto diff = "(CAST(" + end + " AS HUGEINT) - CAST(" + start + " AS HUGEINT))";
		return "CASE WHEN sign(" + diff + ") = sign(" + step + ") AND abs(" + diff +
		       ") > CAST(9223372036854775807 AS HUGEINT) * abs(CAST(" + step + " AS HUGEINT)) THEN " + start +
		       " ELSE " + end + " END";
	};
	string a = "system.spark.range_bound(a, 1)", b = "system.spark.range_bound(b, 2)",
	       c = "system.spark.range_bound(c, 3)";
	for (auto &def : vector<pair<string, string>> {
	         {"spark_range_1(a)", "range(system.spark.range_bound(a, 2))"},
	         {"spark_range_2(a, b)", "range(" + a + ", " + wrapped_end(a, b, "1") + ")"},
	         {"spark_range_3(a, b, c)", "range(" + a + ", " + wrapped_end(a, b, c) + ", " + c + ")"},
	         {"spark_range_4(a, b, c, d)", "range(" + a + ", " + wrapped_end(a, b, c) + ", " + c + ")"}}) {
		auto parser = Parser::GetBuiltinParser();
		parser.ParseQuery("CREATE MACRO " + def.first + " AS TABLE SELECT range AS id FROM " + def.second);
		auto &create = parser.statements[0]->Cast<CreateStatement>();
		auto &info = create.info->Cast<CreateMacroInfo>();
		info.SetQualifiedName(QualifiedName({Identifier(SPARK_SCHEMA)}, Identifier(def.first.substr(0, 13))));
		info.internal = true;
		loader.RegisterFunction(info);
	}
	auto blob = LogicalType::BLOB;
	auto varchar = LogicalType::VARCHAR;
	ScalarFunction encrypt(Identifier("aes_encrypt_impl"), {blob, blob, varchar, varchar, blob, blob}, blob,
	                       AesEncryptKernel);
	encrypt.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	encrypt.SetVolatile();
	RegisterFallible(loader, encrypt);
	ScalarFunction decrypt(Identifier("aes_decrypt_impl"), {blob, blob, varchar, varchar, blob}, blob,
	                       AesDecryptKernel<false>);
	decrypt.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	RegisterFallible(loader, decrypt);
	ScalarFunction try_decrypt(Identifier("try_aes_decrypt_impl"), {blob, blob, varchar, varchar, blob}, blob,
	                           AesDecryptKernel<true>);
	try_decrypt.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	RegisterFallible(loader, try_decrypt);
	// a NULL list (the aggregate's input over no rows, also where a correlated subquery matched none) is an empty sketch
	ScalarFunction count_min_sketch_impl(Identifier("count_min_sketch_impl"),
	                                     {LogicalType::LIST(LogicalType::ANY), LogicalType::DOUBLE, LogicalType::DOUBLE,
	                                      LogicalType::INTEGER},
	                                     blob, CountMinSketchKernel);
	count_min_sketch_impl.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	RegisterFallible(loader, count_min_sketch_impl);
	ScalarFunction to_char_impl(Identifier("to_char_impl"), {varchar, varchar}, varchar, ToCharKernel);
	to_char_impl.SetBindCallback(ToCharBind);
	RegisterFallible(loader, to_char_impl);
	RegisterFallible(loader, 
	    ScalarFunction(Identifier("to_number_impl"), {varchar, varchar}, varchar, ToNumberKernel<false>));
	RegisterFallible(loader, 
	    ScalarFunction(Identifier("try_to_number_impl"), {varchar, varchar}, varchar, ToNumberKernel<true>));
	RegisterFallible(loader, ScalarFunction(Identifier("xpath"), {varchar, varchar}, LogicalType::LIST(varchar),
	                                       XPathListKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("xpath_string"), {varchar, varchar}, varchar, XPathStringKernel));
	RegisterFallible(loader, 
	    ScalarFunction(Identifier("xpath_boolean"), {varchar, varchar}, LogicalType::BOOLEAN, XPathBooleanKernel));
	RegisterFallible(loader, 
	    ScalarFunction(Identifier("xpath_number_impl"), {varchar, varchar}, LogicalType::DOUBLE, XPathNumberKernel));
	for (auto name : {"xpath", "xpath_string", "xpath_boolean"}) {
		AddSparkOverride(name);
	}
	ScalarFunction locate_from(Identifier("locate_from"), {varchar, varchar, LogicalType::INTEGER}, LogicalType::INTEGER,
	                           LocateFromKernel);
	locate_from.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	RegisterFallible(loader, locate_from);
	auto window_type = LogicalType::STRUCT({{"start", LogicalType::TIMESTAMP}, {"end", LogicalType::TIMESTAMP}});
	ScalarFunction spark_window(Identifier("window_bounds"), {LogicalType::TIMESTAMP, LogicalType::INTERVAL}, window_type,
	                            SparkWindowKernel);
	spark_window.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	RegisterFallible(loader, spark_window);
	ScalarFunction sliding(Identifier("sliding_windows_impl"),
	                       {LogicalType::TIMESTAMP, LogicalType::INTERVAL, LogicalType::INTERVAL},
	                       LogicalType::LIST(window_type), SlidingWindowsKernel);
	sliding.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	RegisterFallible(loader, sliding);
	loader.RegisterFunction(ScalarFunction(Identifier("width_bucket_value"),
	                                       {LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::BIGINT},
	                                       LogicalType::BIGINT, WidthBucketKernel));
	loader.RegisterFunction(ScalarFunction(Identifier("next_day_from"), {LogicalType::DATE, LogicalType::INTEGER},
	                                       LogicalType::DATE, NextDayFromKernel));
	auto booleans = LogicalType::LIST(LogicalType::BOOLEAN);
	ScalarFunction exists_result(Identifier("exists_result"), {booleans, LogicalType::BOOLEAN}, LogicalType::BOOLEAN,
	                             ArrayQuantifierKernel<false>);
	exists_result.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	RegisterFallible(loader, exists_result);
	ScalarFunction forall_result(Identifier("forall_result"), {booleans, LogicalType::BOOLEAN}, LogicalType::BOOLEAN,
	                             ArrayQuantifierKernel<true>);
	forall_result.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	RegisterFallible(loader, forall_result);
}

} // namespace duckdb

//===----------------------------------------------------------------------===//
// ANSI intervals: Spark's year-month and day-time intervals are both DuckDB INTERVALs here
//===----------------------------------------------------------------------===//
namespace duckdb {

string FormatDatetimeValue(timestamp_t ts, const string &pattern);
string SparkScalarString(const Value &v);

namespace {

bool IsYearMonth(const interval_t &i) {
	return i.days == 0 && i.micros == 0;
}

//! a number for an interval: months for year-month intervals, microseconds for day-time intervals
double IntervalNumber(const interval_t &i) {
	if (IsYearMonth(i)) {
		return double(i.months);
	}
	return double(i.days) * 86400e6 + double(i.micros) + double(i.months) * 30 * 86400e6;
}

void IntervalDivKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<interval_t, interval_t, int64_t>(
	    args.data[0], args.data[1], result, args.size(), [](interval_t a, interval_t b) -> optional<int64_t> {
		    double d = IntervalNumber(b);
		    if (d == 0) {
			    return optional<int64_t>();
		    }
		    return int64_t(std::trunc(IntervalNumber(a) / d));
	    });
}

//! INTEGRAL: the divisor is an integral number (DivideYMInterval / DivideDTInterval.checkDivideOverflow: the minimum
//! value divided by an integral -1 is INTERVAL_ARITHMETIC_OVERFLOW; other overflows have no class)
template <bool TRY, bool INTEGRAL = false>
void IntervalDivideKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<interval_t, double, interval_t>(
	    args.data[0], args.data[1], result, args.size(), [](interval_t a, double n) -> optional<interval_t> {
		    if (INTEGRAL && !TRY && n == -1 &&
		        (IsYearMonth(a) ? a.months == NumericLimits<int32_t>::Minimum()
		                        : __int128(a.days) * Interval::MICROS_PER_DAY + a.micros ==
		                              __int128(NumericLimits<int64_t>::Minimum()))) {
			    throw InvalidInputException("[INTERVAL_ARITHMETIC_OVERFLOW] Interval value overflows after being divided "
			                                "by -1. Use 'try_divide' to tolerate overflow and return NULL instead.");
		    }
		    if (n == 0) {
			    if (TRY) {
				    return optional<interval_t>();
			    }
			    throw InvalidInputException("[INTERVAL_DIVIDED_BY_ZERO] Division by zero. Use `try_divide` to tolerate "
			                                "divisor being 0 and return NULL instead.");
		    }
		    interval_t r;
		    // Spark's year-month interval is an INT of months, a day-time interval a LONG of microseconds
		    if (IsYearMonth(a)) {
			    double months = std::round(double(a.months) / n);
			    if (!(months >= double(NumericLimits<int32_t>::Minimum()) &&
			          months <= double(NumericLimits<int32_t>::Maximum()))) {
				    if (TRY) {
					    return optional<interval_t>();
				    }
				    // Spark: BigDecimal.intValueExact / longValueExact in DivideYMInterval / DivideDTInterval, an
				    // ArithmeticException without an error class
				    throw InvalidInputException("Overflow");
			    }
			    r.months = int32_t(months);
			    r.days = 0;
			    r.micros = 0;
		    } else {
			    double micros;
			    if (n == std::trunc(n) && std::fabs(n) < 9.0e15) {
				    // an integral divisor: LongMath.divide(micros, n, HALF_UP), exact also past 2^53 microseconds
				    __int128 total = __int128(a.days) * Interval::MICROS_PER_DAY + a.micros, divisor = __int128(n);
				    __int128 quotient = total / divisor, remainder = total % divisor;
				    __int128 abs_remainder = remainder < 0 ? -remainder : remainder;
				    __int128 abs_divisor = divisor < 0 ? -divisor : divisor;
				    if (2 * abs_remainder >= abs_divisor) {
					    quotient += (total < 0) != (divisor < 0) ? -1 : 1;
				    }
				    if (quotient >= __int128(NumericLimits<int64_t>::Minimum()) &&
				        quotient <= __int128(NumericLimits<int64_t>::Maximum())) {
					    r.months = 0;
					    r.days = 0;
					    r.micros = int64_t(quotient);
					    return r;
				    }
				    micros = std::numeric_limits<double>::infinity();
			    } else {
				    micros = std::round((double(a.days) * 86400e6 + double(a.micros)) / n);
			    }
			    if (!(micros >= -9.223372036854775808e18 && micros < 9.223372036854775808e18)) {
				    if (TRY) {
					    return optional<interval_t>();
				    }
				    // Spark: BigDecimal.intValueExact / longValueExact in DivideYMInterval / DivideDTInterval, an
				    // ArithmeticException without an error class
				    throw InvalidInputException("Overflow");
			    }
			    r.months = 0;
			    r.days = 0;
			    r.micros = int64_t(micros);
		    }
		    return r;
	    });
}

//! interval * number: a year-month interval stays an INT of months, a day-time interval a LONG of microseconds (a
//! CalendarInterval field by field); out of range is Spark's ArithmeticException "Overflow"
template <bool TRY>
void IntervalMultiplyKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<interval_t, double, interval_t>(
	    args.data[0], args.data[1], result, args.size(), [](interval_t a, double n) -> optional<interval_t> {
		    auto fits = [](double v, double lo, double hi) { return v >= lo && v <= hi; };
		    interval_t r {0, 0, 0};
		    bool ok;
		    if (IsYearMonth(a)) {
			    double months = std::round(double(a.months) * n);
			    ok = fits(months, -2147483648.0, 2147483647.0);
			    r.months = ok ? int32_t(months) : 0;
		    } else if (a.months == 0) {
			    double micros = std::round((double(a.days) * 86400e6 + double(a.micros)) * n);
			    ok = fits(micros, -9.223372036854775808e18, 9.2233720368547748e18);
			    if (ok) {
				    // whole days stay days (DATE + the product is still a DATE)
				    auto total = int64_t(micros);
				    r.days = int32_t(total / Interval::MICROS_PER_DAY);
				    r.micros = total % Interval::MICROS_PER_DAY;
			    }
		    } else {
			    double months = std::round(double(a.months) * n), days = std::round(double(a.days) * n);
			    double micros = std::round(double(a.micros) * n);
			    ok = fits(months, -2147483648.0, 2147483647.0) && fits(days, -2147483648.0, 2147483647.0) &&
			         fits(micros, -9.223372036854775808e18, 9.2233720368547748e18);
			    if (ok) {
				    r.months = int32_t(months);
				    r.days = int32_t(days);
				    r.micros = int64_t(micros);
			    }
		    }
		    if (!ok) {
			    if (TRY) {
				    return optional<interval_t>();
			    }
			    // Spark's Math.toIntExact / multiplyExact message: a year-month interval is an INT, a day-time one a LONG
			    throw InvalidInputException(IsYearMonth(a) ? "integer overflow" : "long overflow");
		    }
		    return r;
	    });
}

//! make_ym_interval(years, months): an INT of months (Spark: Math.addExact / multiplyExact, "integer overflow")
void YmIntervalCheckedKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<int32_t, int32_t, interval_t>(
	    args.data[0], args.data[1], result, args.size(), [](int32_t years, int32_t months) {
		    int64_t total = int64_t(years) * 12 + int64_t(months);
		    if (total > NumericLimits<int32_t>::Maximum() || total < NumericLimits<int32_t>::Minimum()) {
			    throw InvalidInputException("integer overflow");
		    }
		    return interval_t {int32_t(total), 0, 0};
	    });
}

//! interval +/- interval: months and days are INTs, the day-time part (days and microseconds) a LONG of microseconds;
//! an overflow is INTERVAL_ARITHMETIC_OVERFLOW (also without ANSI), NULL for try_add / try_subtract
template <bool SUBTRACT, bool TRY>
void IntervalAddKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<interval_t, interval_t, interval_t>(
	    args.data[0], args.data[1], result, args.size(), [](interval_t a, interval_t b) -> optional<interval_t> {
		    int64_t sign = SUBTRACT ? -1 : 1;
		    int64_t months = int64_t(a.months) + sign * int64_t(b.months);
		    int64_t days = int64_t(a.days) + sign * int64_t(b.days);
		    int64_t micros;
		    const char *overflow = nullptr;
		    if (months > NumericLimits<int32_t>::Maximum() || months < NumericLimits<int32_t>::Minimum() ||
		        days > NumericLimits<int32_t>::Maximum() || days < NumericLimits<int32_t>::Minimum()) {
			    overflow = "integer";
		    } else if (__builtin_add_overflow(a.micros, sign * b.micros, &micros)) {
			    overflow = "long";
		    } else {
			    // the day-time part as one LONG of microseconds
			    __int128 total = __int128(days) * Interval::MICROS_PER_DAY + micros;
			    if (months == 0 && (total > NumericLimits<int64_t>::Maximum() || total < NumericLimits<int64_t>::Minimum())) {
				    overflow = "long";
			    }
		    }
		    if (overflow) {
			    if (TRY) {
				    return optional<interval_t>();
			    }
			    throw InvalidInputException("[INTERVAL_ARITHMETIC_OVERFLOW] %s overflow. Use '%s' to tolerate overflow "
			                                "and return NULL instead.",
			                                overflow, SUBTRACT ? "try_subtract" : "try_add");
		    }
		    return interval_t {int32_t(months), int32_t(days), micros};
	    });
}

//! a day-time interval must fit Spark's LONG of microseconds (make_dt_interval: Math.multiplyExact / addExact)
void DayTimeIntervalCheckKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<interval_t, interval_t>(args.data[0], result, args.size(), [](interval_t i) {
		int64_t day_micros, total;
		if (__builtin_mul_overflow(int64_t(i.days), Interval::MICROS_PER_DAY, &day_micros) ||
		    __builtin_add_overflow(day_micros, i.micros, &total)) {
			throw InvalidInputException("long overflow");
		}
		return i;
	});
}

void IntervalNumberKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<interval_t, double>(args.data[0], result, args.size(),
	                                           [](interval_t i) { return IntervalNumber(i); });
}

//! back from IntervalNumber, using `sample` to tell year-month from day-time
//! Spark's percentile of an interval: the fraction is dropped (Percentile: toInt / toLong of the double)
void NumberToIntervalKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<double, interval_t, interval_t>(args.data[0], args.data[1], result, args.size(),
	                                                        [](double n, interval_t sample) {
		                                                        interval_t r;
		                                                        if (IsYearMonth(sample)) {
			                                                        r.months = int32_t(std::trunc(n));
			                                                        r.days = 0;
			                                                        r.micros = 0;
		                                                        } else {
			                                                        r.months = 0;
			                                                        r.days = 0;
			                                                        r.micros = int64_t(std::trunc(n));
		                                                        }
		                                                        return r;
	                                                        });
}

void NumbersToIntervalsKernel(DataChunk &args, ExpressionState &, Vector &result) {
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto count = args.size();
	auto entries = FlatVector::GetDataMutable<list_entry_t>(result);
	vector<vector<Value>> rows(count);
	vector<bool> valid(count, true);
	idx_t total = 0;
	for (idx_t i = 0; i < count; i++) {
		auto list = args.data[0].GetValue(i);
		auto sample = args.data[1].GetValue(i);
		if (list.IsNull()) {
			valid[i] = false;
			continue;
		}
		bool year_month = !sample.IsNull() && IsYearMonth(sample.GetValue<interval_t>());
		for (auto &n : ListValue::GetChildren(list)) {
			if (n.IsNull()) {
				rows[i].emplace_back(LogicalType::INTERVAL);
				continue;
			}
			auto d = n.GetValue<double>();
			interval_t r;
			r.months = year_month ? int32_t(std::trunc(d)) : 0;
			r.days = 0;
			r.micros = year_month ? 0 : int64_t(std::trunc(d));
			rows[i].push_back(Value::INTERVAL(r));
		}
		total += rows[i].size();
	}
	ListVector::Reserve(result, total);
	auto &child = ListVector::GetChildMutable(result);
	idx_t offset = 0;
	for (idx_t i = 0; i < count; i++) {
		if (!valid[i]) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			entries[i] = list_entry_t(offset, 0);
			continue;
		}
		entries[i] = list_entry_t(offset, rows[i].size());
		for (auto &v : rows[i]) {
			child.SetValue(offset++, v);
		}
	}
	ListVector::SetListSize(result, total);
}

void IntervalIsYearMonthKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<interval_t, bool>(args.data[0], result, args.size(),
	                                         [](interval_t i) { return IsYearMonth(i) && i.months != 0; });
}

void IntervalSignKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<interval_t, double>(args.data[0], result, args.size(), [](interval_t i) {
		auto n = IntervalNumber(i);
		return n > 0 ? 1.0 : (n < 0 ? -1.0 : 0.0);
	});
}

void IntervalAbsKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<interval_t, interval_t>(args.data[0], result, args.size(), [](interval_t i) {
		if (IntervalNumber(i) < 0) {
			i.months = -i.months;
			i.days = -i.days;
			i.micros = -i.micros;
		}
		return i;
	});
}

//===----------------------------------------------------------------------===//
// to_json with Spark's formatting (timestamps, null fields dropped, options)
//===----------------------------------------------------------------------===//
//! Appends the JSON string literal for [data, data + size); runs without characters to escape are copied at once.
void AppendJsonString(string &out, const char *data, idx_t size) {
	out += '"';
	idx_t run = 0;
	for (idx_t i = 0; i < size; i++) {
		auto c = static_cast<unsigned char>(data[i]);
		if (c >= 0x20 && c != '"' && c != '\\') {
			continue;
		}
		out.append(data + run, i - run);
		run = i + 1;
		switch (c) {
		case '"':
			out += "\\\"";
			break;
		case '\\':
			out += "\\\\";
			break;
		case '\n':
			out += "\\n";
			break;
		case '\r':
			out += "\\r";
			break;
		case '\t':
			out += "\\t";
			break;
		default: {
			static const char HEX[] = "0123456789abcdef";
			out += "\\u00";
			out += HEX[c >> 4];
			out += HEX[c & 15];
		}
		}
	}
	out.append(data + run, size - run);
	out += '"';
}

void AppendJsonString(string &out, const string &s) {
	AppendJsonString(out, s.data(), s.size());
}

//! spark.sql.jsonGenerator.ignoreNullFields = false: the date format argument carries a leading \x01 and struct fields
//! that are NULL are written as null (set by ToJsonKernel for the duration of a chunk)
thread_local bool json_keep_null_fields = false;

void AppendJson(string &out, const Value &v, const string &ts_format, const string &date_format) {
	if (v.IsNull()) {
		out += "null";
		return;
	}
	auto &type = v.type();
	switch (type.id()) {
	case LogicalTypeId::STRUCT: {
		out += '{';
		auto &children = StructValue::GetChildren(v);
		auto &fields = StructType::GetChildTypes(type);
		bool first = true;
		for (idx_t i = 0; i < children.size(); i++) {
			if (children[i].IsNull() && !json_keep_null_fields) {
				continue;
			}
			if (!first) {
				out += ',';
			}
			AppendJsonString(out, SparkVisibleName(fields[i].first.GetIdentifierName()));
			out += ':';
			AppendJson(out, children[i], ts_format, date_format);
			first = false;
		}
		out += '}';
		return;
	}
	case LogicalTypeId::MAP: {
		out += '{';
		bool first = true;
		for (auto &entry : ListValue::GetChildren(v)) {
			auto &kv = StructValue::GetChildren(entry);
			string key;
			if (kv[0].type().id() == LogicalTypeId::STRUCT) {
				key = "[";
				auto &kc = StructValue::GetChildren(kv[0]);
				for (idx_t i = 0; i < kc.size(); i++) {
					key += (i > 0 ? "," : "") + SparkScalarString(kc[i]);
				}
				key += "]";
			} else {
				key = SparkScalarString(kv[0]);
			}
			if (!first) {
				out += ',';
			}
			AppendJsonString(out, key);
			out += ':';
			AppendJson(out, kv[1], ts_format, date_format);
			first = false;
		}
		out += '}';
		return;
	}
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY: {
		out += '[';
		auto &children = ListValue::GetChildren(v);
		for (idx_t i = 0; i < children.size(); i++) {
			if (i > 0) {
				out += ',';
			}
			AppendJson(out, children[i], ts_format, date_format);
		}
		out += ']';
		return;
	}
	case LogicalTypeId::VARCHAR:
		AppendJsonString(out, StringValue::Get(v));
		return;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		if (v.type().GetAlias() == "spark_timestamp_ntz") {
			// Spark writes a TIMESTAMP_NTZ with timestampNTZFormat (default yyyy-MM-dd'T'HH:mm:ss[.SSS]): no zone
			AppendJsonString(out, FormatDatetimeValue(v.GetValue<timestamp_t>(), "yyyy-MM-dd'T'HH:mm:ss.SSS"));
			return;
		}
		AppendJsonString(out, FormatDatetimeValue(v.GetValue<timestamp_t>(), ts_format));
		return;
	case LogicalTypeId::DATE:
		AppendJsonString(out, FormatDatetimeValue(Timestamp::FromDatetime(v.GetValue<date_t>(), dtime_t(0)), date_format));
		return;
	case LogicalTypeId::BOOLEAN:
		out += v.GetValue<bool>() ? "true" : "false";
		return;
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE: {
		// Jackson writes NaN and the infinities as strings
		auto d = v.GetValue<double>();
		if (!std::isfinite(d)) {
			AppendJsonString(out, SparkScalarString(v));
			return;
		}
		out += SparkScalarString(v);
		return;
	}
	case LogicalTypeId::BLOB:
		// a binary value is its base64 text
		AppendJsonString(out, Blob::ToBase64(string_t(StringValue::Get(v))));
		return;
	case LogicalTypeId::INTERVAL:
		// JacksonGenerator writes every interval as a JSON string: INTERVAL '05' HOUR, a CalendarInterval as 1 days
		AppendJsonString(out, SparkScalarString(v));
		return;
	default:
		out += SparkScalarString(v);
	}
}

//! Appends the decimal text of a signed integer
void AppendInteger(string &out, int64_t value) {
	char buffer[24];
	char *end = buffer + sizeof(buffer);
	char *p = end;
	uint64_t magnitude = value < 0 ? uint64_t(0) - uint64_t(value) : uint64_t(value);
	do {
		*--p = char('0' + magnitude % 10);
		magnitude /= 10;
	} while (magnitude);
	if (value < 0) {
		*--p = '-';
	}
	out.append(p, size_t(end - p));
}

bool IsSimpleJsonType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		return true;
	default:
		return false;
	}
}

//! to_json of a struct whose fields are all strings, booleans or integers, straight from the vectors: no Value
//! objects. Rows and field order / NULL handling match AppendJson (NULL fields are dropped).
void ToJsonSimpleStruct(Vector &input, idx_t count, Vector &result) {
	auto &type = input.GetType();
	auto &fields = StructType::GetChildTypes(type);
	auto &entries = StructVector::GetEntries(input);
	UnifiedVectorFormat sf;
	input.ToUnifiedFormat(sf);
	vector<UnifiedVectorFormat> cf(fields.size());
	vector<string> names;
	for (idx_t f = 0; f < fields.size(); f++) {
		entries[f].ToUnifiedFormat(cf[f]);
		string name;
		AppendJsonString(name, SparkVisibleName(fields[f].first.GetIdentifierName()));
		name += ':';
		names.push_back(std::move(name));
	}
	auto out = FlatVector::GetDataMutable<string_t>(result);
	string text;
	for (idx_t i = 0; i < count; i++) {
		auto row = sf.sel->get_index(i);
		if (!sf.validity.RowIsValid(row)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		text.clear();
		text += '{';
		bool first = true;
		for (idx_t f = 0; f < fields.size(); f++) {
			auto ci = cf[f].sel->get_index(row);
			if (!cf[f].validity.RowIsValid(ci)) {
				continue;
			}
			if (!first) {
				text += ',';
			}
			first = false;
			text += names[f];
			switch (fields[f].second.id()) {
			case LogicalTypeId::VARCHAR: {
				auto &str = UnifiedVectorFormat::GetData<string_t>(cf[f])[ci];
				AppendJsonString(text, str.GetData(), str.GetSize());
				break;
			}
			case LogicalTypeId::BOOLEAN:
				text += UnifiedVectorFormat::GetData<bool>(cf[f])[ci] ? "true" : "false";
				break;
			case LogicalTypeId::TINYINT:
				AppendInteger(text, UnifiedVectorFormat::GetData<int8_t>(cf[f])[ci]);
				break;
			case LogicalTypeId::SMALLINT:
				AppendInteger(text, UnifiedVectorFormat::GetData<int16_t>(cf[f])[ci]);
				break;
			case LogicalTypeId::INTEGER:
				AppendInteger(text, UnifiedVectorFormat::GetData<int32_t>(cf[f])[ci]);
				break;
			default:
				AppendInteger(text, UnifiedVectorFormat::GetData<int64_t>(cf[f])[ci]);
				break;
			}
		}
		text += '}';
		out[i] = StringVector::AddString(result, text);
	}
}

void ToJsonKernel(DataChunk &args, ExpressionState &, Vector &result) {
	result.SetVectorType(VectorType::FLAT_VECTOR);
	bool keep_nulls = false;
	if (args.size() > 0) {
		auto first_format = args.data[2].GetValue(0);
		keep_nulls = !first_format.IsNull() && !StringValue::Get(first_format).empty() &&
		             StringValue::Get(first_format)[0] == '\x01';
	}
	json_keep_null_fields = keep_nulls;
	if (!keep_nulls) {
		auto &type = args.data[0].GetType();
		bool simple = type.id() == LogicalTypeId::STRUCT && !StructType::GetChildTypes(type).empty();
		if (simple) {
			for (auto &child : StructType::GetChildTypes(type)) {
				simple = simple && IsSimpleJsonType(child.second);
			}
		}
		if (simple) {
			ToJsonSimpleStruct(args.data[0], args.size(), result);
			return;
		}
	}
	auto out = FlatVector::GetDataMutable<string_t>(result);
	// the datetime formats are almost always constants: read them once per chunk, not once per row
	UnifiedVectorFormat f1, f2;
	args.data[1].ToUnifiedFormat(f1);
	args.data[2].ToUnifiedFormat(f2);
	auto formats1 = UnifiedVectorFormat::GetData<string_t>(f1);
	auto formats2 = UnifiedVectorFormat::GetData<string_t>(f2);
	string ts_format, date_format;
	idx_t last1 = DConstants::INVALID_INDEX, last2 = DConstants::INVALID_INDEX;
	string text;
	for (idx_t i = 0; i < args.size(); i++) {
		auto value = args.data[0].GetValue(i);
		if (value.IsNull()) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		auto i1 = f1.sel->get_index(i), i2 = f2.sel->get_index(i);
		if (i1 != last1) {
			ts_format = formats1[i1].GetString();
			last1 = i1;
		}
		if (i2 != last2) {
			date_format = formats2[i2].GetString();
			if (!date_format.empty() && date_format[0] == '\x01') {
				date_format.erase(0, 1);
			}
			last2 = i2;
		}
		text.clear();
		AppendJson(text, value, ts_format, date_format);
		out[i] = StringVector::AddString(result, text);
	}
}

} // namespace

void RegisterSparkIntervals(ExtensionLoader &loader) {
	auto interval = LogicalType::INTERVAL;
	RegisterFallible(loader, 
	    ScalarFunction(Identifier("interval_div"), {interval, interval}, LogicalType::BIGINT, IntervalDivKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("interval_divide"), {interval, LogicalType::DOUBLE}, interval,
	                                       IntervalDivideKernel<false>));
	RegisterFallible(loader, ScalarFunction(Identifier("try_interval_divide"), {interval, LogicalType::DOUBLE}, interval,
	                                       IntervalDivideKernel<true>));
	RegisterFallible(loader, ScalarFunction(Identifier("interval_divide_integral"), {interval, LogicalType::DOUBLE},
	                                       interval, IntervalDivideKernel<false, true>));
	RegisterFallible(loader, ScalarFunction(Identifier("interval_multiply"), {interval, LogicalType::DOUBLE}, interval,
	                                       IntervalMultiplyKernel<false>));
	RegisterFallible(loader, ScalarFunction(Identifier("try_interval_multiply"), {interval, LogicalType::DOUBLE},
	                                       interval, IntervalMultiplyKernel<true>));
	RegisterFallible(loader, ScalarFunction(Identifier("day_time_interval_check"), {interval}, interval,
	                                       DayTimeIntervalCheckKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("ym_interval_checked"), {LogicalType::INTEGER, LogicalType::INTEGER},
	                                       interval, YmIntervalCheckedKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("interval_add"), {interval, interval}, interval,
	                                       IntervalAddKernel<false, false>));
	RegisterFallible(loader, ScalarFunction(Identifier("try_interval_add"), {interval, interval}, interval,
	                                       IntervalAddKernel<false, true>));
	RegisterFallible(loader, ScalarFunction(Identifier("interval_subtract"), {interval, interval}, interval,
	                                       IntervalAddKernel<true, false>));
	RegisterFallible(loader, ScalarFunction(Identifier("try_interval_subtract"), {interval, interval}, interval,
	                                       IntervalAddKernel<true, true>));
	RegisterFallible(loader, 
	    ScalarFunction(Identifier("interval_number"), {interval}, LogicalType::DOUBLE, IntervalNumberKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("number_to_interval"), {LogicalType::DOUBLE, interval}, interval,
	                                       NumberToIntervalKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("numbers_to_intervals"),
	                                       {LogicalType::LIST(LogicalType::DOUBLE), interval}, LogicalType::LIST(interval),
	                                       NumbersToIntervalsKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("interval_is_year_month"), {interval}, LogicalType::BOOLEAN,
	                                       IntervalIsYearMonthKernel));
	RegisterFallible(loader, 
	    ScalarFunction(Identifier("interval_sign"), {interval}, LogicalType::DOUBLE, IntervalSignKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("interval_abs"), {interval}, interval, IntervalAbsKernel));
	ScalarFunction to_json(Identifier("to_json_impl"), {LogicalType::ANY, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                       LogicalType::VARCHAR, ToJsonKernel);
	to_json.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	RegisterFallible(loader, to_json);
}

} // namespace duckdb

//===----------------------------------------------------------------------===//
// Casts: positional STRUCT casts (Spark matches fields by position) and CHAR(n) columns
//===----------------------------------------------------------------------===//
#include "duckdb/function/cast/default_casts.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/type_constructor.hpp"
#include <mutex>
#include <unordered_set>
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/config.hpp"

namespace duckdb {
namespace {

//! CHAR(n): blank-padded to n characters on write; longer values are an error like in Spark
struct CharCastData : public BoundCastData {
	explicit CharCastData(idx_t length_p) : length(length_p) {
	}
	idx_t length;
	unique_ptr<BoundCastData> Copy() const override {
		return make_uniq<CharCastData>(length);
	}
};

idx_t Utf8Chars(const string &s) {
	idx_t n = 0;
	for (auto c : s) {
		if ((uint8_t(c) & 0xC0) != 0x80) {
			n++;
		}
	}
	return n;
}

bool VarcharToChar(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto length = parameters.cast_data->Cast<CharCastData>().length;
	UnaryExecutor::Execute<string_t, string_t>(source, result, count, [&](string_t s) {
		auto str = s.GetString();
		while (!str.empty() && str.back() == ' ' && Utf8Chars(str) > length) {
			str.pop_back();
		}
		auto chars = Utf8Chars(str);
		if (chars > length) {
			throw InvalidInputException("[EXCEED_LIMIT_LENGTH] Exceeds char/varchar type length limitation: %llu",
			                            (unsigned long long)length);
		}
		str += string(length - chars, ' ');
		return StringVector::AddString(result, str);
	});
	return true;
}

//! VARCHAR(n): like CHAR(n) without the padding (trailing spaces beyond n are trimmed, longer values are an error)
bool VarcharToSparkVarchar(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto length = parameters.cast_data->Cast<CharCastData>().length;
	UnaryExecutor::Execute<string_t, string_t>(source, result, count, [&](string_t s) {
		auto str = s.GetString();
		if (Utf8Chars(str) <= length) {
			return StringVector::AddString(result, str);
		}
		while (!str.empty() && str.back() == ' ' && Utf8Chars(str) > length) {
			str.pop_back();
		}
		if (Utf8Chars(str) > length) {
			throw InvalidInputException("[EXCEED_LIMIT_LENGTH] Exceeds char/varchar type length limitation: %llu",
			                            (unsigned long long)length);
		}
		return StringVector::AddString(result, str);
	});
	return true;
}

} // namespace

LogicalType SparkVarcharType(idx_t length) {
	return LogicalType(LogicalTypeId::VARCHAR, make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO,
	                                                                     "spark_varchar_" + to_string(length)));
}

LogicalType SparkCharType(idx_t length) {
	return LogicalType(LogicalTypeId::VARCHAR,
	                   make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO, "spark_char_" + to_string(length)));
}

namespace {

void RegisterCharCasts(CastFunctionSet &casts, idx_t n, const LogicalType &char_type) {
	casts.RegisterCastFunction(LogicalType::VARCHAR, char_type, BoundCastInfo(VarcharToChar, make_uniq<CharCastData>(n)),
	                           1000);
	casts.RegisterCastFunction(char_type, LogicalType::VARCHAR, BoundCastInfo(DefaultCasts::ReinterpretCast), 1);
}

void RegisterVarcharCasts(CastFunctionSet &casts, idx_t n, const LogicalType &varchar_type) {
	casts.RegisterCastFunction(LogicalType::VARCHAR, varchar_type,
	                           BoundCastInfo(VarcharToSparkVarchar, make_uniq<CharCastData>(n)), 1000);
	casts.RegisterCastFunction(varchar_type, LogicalType::VARCHAR, BoundCastInfo(DefaultCasts::ReinterpretCast), 1);
}

//! the length modifier of spark_char(n) / spark_varchar(n)
idx_t CharLengthModifier(BindLogicalTypeInput &input, const char *name) {
	if (input.modifiers.size() != 1 || input.modifiers[0].GetValue().IsNull() ||
	    !input.modifiers[0].GetValue().type().IsIntegral()) {
		throw InvalidInputException("[PARSE_SYNTAX_ERROR] %s requires one integer length", name);
	}
	auto length = input.modifiers[0].GetValue().GetValue<int64_t>();
	if (length < 0 || length > NumericLimits<int32_t>::Maximum()) {
		// Spark's parser takes only a non-negative integer here: CHAR(-1) is a syntax error
		throw InvalidInputException("[PARSE_SYNTAX_ERROR] %s length %lld is out of range", name, (long long)length);
	}
	return idx_t(length);
}

//! spark_varchar(n): the type of a VARCHAR(n) column (registered like spark_char)
LogicalType BindSparkVarchar(BindLogicalTypeInput &input) {
	auto n = CharLengthModifier(input, "VARCHAR");
	auto type = SparkVarcharType(n);
	if (n > 255 && input.context) {
		static mutex registered_lock;
		static unordered_set<idx_t> registered;
		lock_guard<mutex> guard(registered_lock);
		if (registered.insert(n).second) {
			RegisterVarcharCasts(CastFunctionSet::Get(*input.context), n, type);
		}
	}
	return type;
}

//! spark_char(n): the type of a CHAR(n) column. Types up to 255 characters are registered with their casts at load
//! time (and keep the names older databases stored); longer ones get their casts the first time they are used.
LogicalType BindSparkChar(BindLogicalTypeInput &input) {
	if (input.modifiers.size() != 1 || input.modifiers[0].GetValue().IsNull() ||
	    !input.modifiers[0].GetValue().type().IsIntegral()) {
		throw InvalidInputException("[PARSE_SYNTAX_ERROR] CHAR requires one integer length");
	}
	auto length = input.modifiers[0].GetValue().GetValue<int64_t>();
	if (length < 0 || length > NumericLimits<int32_t>::Maximum()) {
		throw InvalidInputException("[PARSE_SYNTAX_ERROR] CHAR length %lld is out of range", (long long)length);
	}
	auto n = idx_t(length);
	auto type = SparkCharType(n);
	if (n > 255 && input.context) {
		static mutex registered_lock;
		static unordered_set<idx_t> registered;
		lock_guard<mutex> guard(registered_lock);
		if (registered.insert(n).second) {
			RegisterCharCasts(CastFunctionSet::Get(*input.context), n, type);
		}
	}
	return type;
}

} // namespace

static const char *const INTERVAL_FIELD_NAMES[] = {"year", "month", "day", "hour", "minute", "second"};

static bool ValidIntervalRange(int start, int end) {
	return start >= 0 && start <= end && end <= 5 && (start < 2) == (end < 2);
}

string SparkIntervalAlias(int start, int end) {
	string name = string("spark_interval_") + INTERVAL_FIELD_NAMES[start];
	if (end != start) {
		name += string("_to_") + INTERVAL_FIELD_NAMES[end];
	}
	return name;
}

LogicalType SparkIntervalType(int start, int end) {
	D_ASSERT(ValidIntervalRange(start, end));
	return LogicalType(LogicalTypeId::INTERVAL,
	                   make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO, SparkIntervalAlias(start, end)));
}

static constexpr const char *CALENDAR_INTERVAL_ALIAS = "spark_calendar_interval";

LogicalType SparkCalendarIntervalType() {
	return LogicalType(LogicalTypeId::INTERVAL,
	                   make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO, CALENDAR_INTERVAL_ALIAS));
}

bool IsCalendarInterval(const LogicalType &type) {
	return type.id() == LogicalTypeId::INTERVAL && type.GetAlias() == CALENDAR_INTERVAL_ALIAS;
}

bool SparkIntervalRange(const LogicalType &type, int &start, int &end) {
	if (type.id() != LogicalTypeId::INTERVAL || !type.HasAlias()) {
		return false;
	}
	auto alias = type.GetAlias();
	if (!StringUtil::StartsWith(alias, "spark_interval_")) {
		return false;
	}
	for (int s = 0; s <= 5; s++) {
		for (int e = s; e <= 5; e++) {
			if (ValidIntervalRange(s, e) && alias == SparkIntervalAlias(s, e)) {
				start = s;
				end = e;
				return true;
			}
		}
	}
	return false;
}

string SparkIntervalRangeName(int start, int end) {
	string name = INTERVAL_FIELD_NAMES[start];
	if (end != start) {
		name += string(" to ") + INTERVAL_FIELD_NAMES[end];
	}
	return name;
}

string SparkIntervalTypeName(int start, int end) {
	return "interval " + SparkIntervalRangeName(start, end);
}

//! An interval alias -> JSON as the JSON extension's cast from INTERVAL writes it (a JSON string): DuckDB looks the cast
//! up by the alias, which the JSON extension does not know
static bool IntervalToJsonCast(Vector &source, Vector &result, idx_t count, CastParameters &) {
	UnaryExecutor::Execute<interval_t, string_t>(source, result, count, [&](interval_t value) {
		return StringVector::AddString(result, "\"" + Interval::ToString(value) + "\"");
	});
	return true;
}

//! A cast between an interval alias (or the TIMESTAMP_NTZ alias) and a type DuckDB has no cast for
//! (IntervalAliasRejectedTargets): DuckDB's own null cast (NULLs convert, anything else is an "Unimplemented type for
//! cast" error when it is evaluated), under a name of the extension. Spark's analyzer rejects these casts (a UNION / IN /
//! comparison / WHERE of an interval with a boolean, a date, a number, ...): the Spark dialects find the casts by this
//! function in the bound plan and raise DATATYPE_MISMATCH there (RejectedAliasCastPlan), after the INSERT store
//! assignment replaced its own; TRY_CAST keeps the NULL.
bool SparkRejectedAliasCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	bool success = true;
	if (VectorOperations::HasNotNull(source)) {
		HandleCastError::AssignError(TryCast::UnimplementedCastMessage(source.GetType(), result.GetType()), parameters);
		success = false;
	}
	ConstantVector::SetNull(result, count_t(count));
	return success;
}

//! A cast into an interval range alias (from INTERVAL, the calendar interval, another range or a string): the value is
//! kept, but it must belong to the range's family, as a value of Spark's type always does (a day-time range has no
//! months, a year-month range no days or microseconds). The dialect's own CAST(x AS INTERVAL <range>) truncates and
//! never reaches this; these are the casts DuckDB inserts itself (an INSERT, COPY FROM, UPDATE, a DuckDB-dialect query
//! over a table that stores the range). A value of the other family is a conversion error (NULL for TRY_CAST).
template <bool YEAR_MONTH>
static bool IntervalFamilyCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	UnifiedVectorFormat format;
	source.ToUnifiedFormat(count, format);
	auto values = UnifiedVectorFormat::GetData<interval_t>(format);
	auto foreign = [&](const interval_t &v) {
		return YEAR_MONTH ? (v.days != 0 || v.micros != 0) : v.months != 0;
	};
	bool clean = true;
	for (idx_t i = 0; i < count && clean; i++) {
		auto index = format.sel->get_index(i);
		clean = !format.validity.RowIsValid(index) || !foreign(values[index]);
	}
	if (clean) {
		result.Reinterpret(source);
		return true;
	}
	// a value of the other family: an error (TRY_CAST: NULL for that row)
	bool success = true;
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<interval_t>(result);
	auto &mask = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < count; i++) {
		auto index = format.sel->get_index(i);
		if (!format.validity.RowIsValid(index)) {
			mask.SetInvalid(i);
			continue;
		}
		auto value = values[index];
		if (foreign(value)) {
			auto message = StringUtil::Format("Could not convert interval '%s' to %s: a %s interval has no %s",
			                                  Interval::ToString(value), result.GetType().ToString(),
			                                  YEAR_MONTH ? "year-month" : "day-time",
			                                  YEAR_MONTH ? "days or seconds" : "months");
			HandleCastError::AssignError(message, parameters);
			success = false;
			mask.SetInvalid(i);
			continue;
		}
		out[i] = value;
	}
	return success;
}

//! VARCHAR -> interval range alias: the text as Spark reads it for the range (its own CAST to STRING writes the literal,
//! INTERVAL '1' DAY), else DuckDB's interval text; then the family check. Unreadable text is a conversion error (NULL
//! for TRY_CAST).
static bool StringToIntervalFamilyCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	int start, end;
	SparkIntervalRange(result.GetType(), start, end);
	bool year_month = end < 2;
	UnifiedVectorFormat format;
	source.ToUnifiedFormat(count, format);
	auto strings = UnifiedVectorFormat::GetData<string_t>(format);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<interval_t>(result);
	auto &mask = FlatVector::ValidityMutable(result);
	bool success = true;
	for (idx_t i = 0; i < count; i++) {
		auto index = format.sel->get_index(i);
		if (!format.validity.RowIsValid(index)) {
			mask.SetInvalid(i);
			continue;
		}
		auto text = strings[index].GetString();
		interval_t value;
		string message;
		if (SparkParseIntervalRangeString(text, start, end, value) || Interval::FromString(text, value)) {
			if (year_month ? (value.days != 0 || value.micros != 0) : value.months != 0) {
				message = StringUtil::Format("Could not convert interval '%s' to %s: a %s interval has no %s",
				                             Interval::ToString(value), result.GetType().ToString(),
				                             year_month ? "year-month" : "day-time",
				                             year_month ? "days or seconds" : "months");
			}
		} else {
			message = StringUtil::Format("Could not convert string '%s' to %s", text, result.GetType().ToString());
		}
		if (!message.empty()) {
			HandleCastError::AssignError(message, parameters);
			success = false;
			mask.SetInvalid(i);
			continue;
		}
		out[i] = value;
	}
	return success;
}

static BoundCastInfo StringToIntervalFamilyBind(BindCastInput &, const LogicalType &, const LogicalType &) {
	return BoundCastInfo(StringToIntervalFamilyCast);
}

static BoundCastInfo IntervalFamilyBind(BindCastInput &, const LogicalType &source, const LogicalType &target) {
	return SparkIntervalAliasCastInfo(source, target);
}

BoundCastInfo SparkIntervalAliasCastInfo(const LogicalType &source, const LogicalType &target) {
	int start, end, source_start, source_end;
	if (!SparkIntervalRange(target, start, end) ||
	    (SparkIntervalRange(source, source_start, source_end) && (source_end < 2) == (end < 2))) {
		// not into a range, or from a range of the same family: the value always fits
		return BoundCastInfo(DefaultCasts::ReinterpretCast);
	}
	return BoundCastInfo(end < 2 ? IntervalFamilyCast<true> : IntervalFamilyCast<false>);
}

//! The types SparkRejectedAliasCast is registered for: the types DuckDB has no cast from INTERVAL to (an implicit cast to one of
//! them costs -1 either way)
static vector<LogicalType> IntervalAliasRejectedTargets() {
	vector<LogicalType> targets {LogicalType::BOOLEAN,      LogicalType::TINYINT,   LogicalType::SMALLINT,
	                             LogicalType::INTEGER,      LogicalType::BIGINT,    LogicalType::HUGEINT,
	                             LogicalType::UTINYINT,     LogicalType::USMALLINT, LogicalType::UINTEGER,
	                             LogicalType::UBIGINT,      LogicalType::UHUGEINT,  LogicalType::FLOAT,
	                             LogicalType::DOUBLE,       LogicalType(LogicalTypeId::DECIMAL),
	                             LogicalType::DATE,         LogicalType::TIMESTAMP, LogicalType::TIMESTAMP_TZ,
	                             LogicalType::TIMESTAMP_S,  LogicalType::TIMESTAMP_MS, LogicalType::TIMESTAMP_NS,
	                             LogicalType::TIME,         LogicalType::BLOB,      LogicalType::UUID,
	                             LogicalType::LIST(LogicalType::ANY),
	                             LogicalType::STRUCT({{"any", LogicalType::ANY}}),
	                             LogicalType::MAP(LogicalType::ANY, LogicalType::ANY)};
	targets.push_back(LogicalType(LogicalTypeId::TIMESTAMP,
	                              make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO, "spark_timestamp_ntz")));
	return targets;
}

void RegisterSparkCasts(ExtensionLoader &loader) {
	{
		// Spark's interval ranges: every alias converts to and from INTERVAL and the other ranges without changing the
		// value (the dialect's CAST(x AS INTERVAL <range>) truncates; these casts are the implicit widenings)
		vector<LogicalType> types;
		types.push_back(SparkCalendarIntervalType());
		loader.RegisterType(CALENDAR_INTERVAL_ALIAS, types.back());
		for (int s = 0; s <= 5; s++) {
			for (int e = s; e <= 5; e++) {
				if (ValidIntervalRange(s, e)) {
					types.push_back(SparkIntervalType(s, e));
					loader.RegisterType(SparkIntervalAlias(s, e), types.back());
				}
			}
		}
		for (auto &type : types) {
			// not keyed on ANY: that entry would also make every implicit cast of the alias to an ANY parameter invalid
			for (auto &other : IntervalAliasRejectedTargets()) {
				loader.RegisterCastFunction(type, other, SparkRejectedAliasCast);
				loader.RegisterCastFunction(other, type, SparkRejectedAliasCast);
			}
			loader.RegisterCastFunction(type, LogicalType::JSON(), IntervalToJsonCast);
			loader.RegisterCastFunction(type, LogicalType::INTERVAL, DefaultCasts::ReinterpretCast, 1);
			// into a range: the value must belong to its family (IntervalFamilyBind); into the calendar interval: kept
			loader.RegisterCastFunction(LogicalType::INTERVAL, type, IntervalFamilyBind, 1000);
			if (!IsCalendarInterval(type)) {
				loader.RegisterCastFunction(LogicalType::VARCHAR, type, StringToIntervalFamilyBind);
			}
			for (auto &other : types) {
				if (other != type) {
					loader.RegisterCastFunction(type, other, IntervalFamilyBind, 1000);
				}
			}
		}
	}
	{
		// TIMESTAMP_NTZ table columns: a TIMESTAMP that remembers it is a TIMESTAMP_NTZ (unix_timestamp reads it as UTC)
		auto ntz_type = LogicalType(LogicalTypeId::TIMESTAMP,
		                            make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO, "spark_timestamp_ntz"));
		loader.RegisterType("spark_timestamp_ntz", ntz_type);
		loader.RegisterCastFunction(LogicalType::TIMESTAMP, ntz_type, DefaultCasts::ReinterpretCast, 1000);
		loader.RegisterCastFunction(ntz_type, LogicalType::TIMESTAMP, SparkNtzToTimestampBind, 1);
		// the types DuckDB has no cast between TIMESTAMP and (the interval aliases register theirs above): Spark's
		// analyzer rejects a UNION / CASE / AND of an NTZ with them, DuckDB would fail on the first non-NULL value
		for (auto &other : IntervalAliasRejectedTargets()) {
			auto id = other.id();
			if (id == LogicalTypeId::DATE || id == LogicalTypeId::TIME || id == LogicalTypeId::TIMESTAMP ||
			    id == LogicalTypeId::TIMESTAMP_TZ || id == LogicalTypeId::TIMESTAMP_SEC ||
			    id == LogicalTypeId::TIMESTAMP_MS || id == LogicalTypeId::TIMESTAMP_NS) {
				continue;
			}
			loader.RegisterCastFunction(ntz_type, other, SparkRejectedAliasCast);
			loader.RegisterCastFunction(other, ntz_type, SparkRejectedAliasCast);
		}
		// to JSON as the TIMESTAMP is (a quoted string): the JSON extension's casts are keyed on the plain type
		loader.RegisterCastFunction(ntz_type, LogicalType::JSON(),
		                            [](BindCastInput &input, const LogicalType &, const LogicalType &target) {
			                            return input.GetCastFunction(LogicalType::TIMESTAMP, target);
		                            });
	}
	for (idx_t n = 0; n <= 255; n++) {
		auto char_type = SparkCharType(n);
		loader.RegisterType("spark_char_" + to_string(n), char_type);
		loader.RegisterCastFunction(LogicalType::VARCHAR, char_type,
		                            BoundCastInfo(VarcharToChar, make_uniq<CharCastData>(n)), 1000);
		loader.RegisterCastFunction(char_type, LogicalType::VARCHAR, DefaultCasts::ReinterpretCast, 1);
	}
	loader.RegisterType("spark_char", SparkCharType(0), BindSparkChar);
	for (idx_t n = 0; n <= 255; n++) {
		auto varchar_type = SparkVarcharType(n);
		loader.RegisterType("spark_varchar_" + to_string(n), varchar_type);
		loader.RegisterCastFunction(LogicalType::VARCHAR, varchar_type,
		                            BoundCastInfo(VarcharToSparkVarchar, make_uniq<CharCastData>(n)), 1000);
		loader.RegisterCastFunction(varchar_type, LogicalType::VARCHAR, DefaultCasts::ReinterpretCast, 1);
	}
	loader.RegisterType("spark_varchar", SparkVarcharType(0), BindSparkVarchar);
}

} // namespace duckdb
