package rpcserver

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/mr-tron/base58"
)

type programFilter struct {
	size   *uint64
	token  bool
	offset uint64
	match  []byte
}

func parseProgramFilters(raw json.RawMessage) ([]programFilter, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var inputs []json.RawMessage
	if json.Unmarshal(raw, &inputs) != nil || len(inputs) > 4 {
		return nil, &InvalidParamsError{Message: "filters must be an array of at most 4 filters"}
	}
	filters := make([]programFilter, len(inputs))
	for i, input := range inputs {
		f := &filters[i]
		var name string
		if input[0] == '"' && json.Unmarshal(input, &name) == nil && name == "tokenAccountState" {
			f.token = true
			continue
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(input, &fields) != nil || len(fields) != 1 {
			return nil, &InvalidParamsError{Message: "expected a single program account filter"}
		}
		switch {
		case fields["dataSize"] != nil:
			if json.Unmarshal(fields["dataSize"], &f.size) != nil || f.size == nil {
				return nil, &InvalidParamsError{Message: "dataSize must be an unsigned integer"}
			}
		case fields["memcmp"] != nil:
			var cmp struct {
				Offset   json.RawMessage
				Bytes    json.RawMessage
				Encoding *string
			}
			if json.Unmarshal(fields["memcmp"], &cmp) != nil || !decodeUint64Param(cmp.Offset, &f.offset) {
				return nil, &InvalidParamsError{Message: "memcmp requires an unsigned offset"}
			}
			var ok bool
			f.match, ok = programMemcmpBytes(cmp.Bytes, cmp.Encoding)
			if !ok {
				return nil, &InvalidParamsError{Message: "memcmp requires at most 128 bytes as base58, base64 or a byte array"}
			}
		case string(fields["tokenAccountState"]) == "null":
			f.token = true
		default:
			return nil, &InvalidParamsError{Message: "unknown program account filter"}
		}
	}
	return filters, nil
}

func programMemcmpBytes(raw json.RawMessage, encoding *string) ([]byte, bool) {
	const maxBytes = 128
	if len(raw) == 0 || (encoding != nil && *encoding != "bytes" && *encoding != "base58" && *encoding != "base64") {
		return nil, false
	}
	// Arrays are raw regardless of encoding. Reject null rather than
	// letting the JSON decoder treat it as a zero byte.
	if raw[0] == '[' {
		var values []*byte
		if json.Unmarshal(raw, &values) != nil || len(values) > maxBytes {
			return nil, false
		}
		data := make([]byte, len(values))
		for i, value := range values {
			if value == nil {
				return nil, false
			}
			data[i] = *value
		}
		return data, true
	}
	var encoded string
	if raw[0] != '"' || json.Unmarshal(raw, &encoded) != nil {
		return nil, false
	}
	if encoding != nil && *encoding == "base64" {
		if len(encoded) > base64.StdEncoding.EncodedLen(maxBytes) || strings.ContainsAny(encoded, "\r\n") {
			return nil, false
		}
		data, err := base64.StdEncoding.Strict().DecodeString(encoded)
		return data, err == nil && len(data) <= maxBytes
	}
	// For strings, "bytes" is a legacy spelling of base58.
	if len(encoded) > 175 {
		return nil, false
	}
	if encoded == "" {
		return nil, true
	}
	data, err := base58.Decode(encoded)
	return data, err == nil && len(data) <= maxBytes
}

func matchesProgramFilters(filters []programFilter, a *accounts.Account) bool {
	for _, f := range filters {
		switch {
		case f.size != nil:
			if *f.size != uint64(len(a.Data)) {
				return false
			}
		case f.token:
			// The caller checks program ownership. This filter tests the
			// layout only, including both classic and extended accounts.
			if !sealevel.IsInitializedTokenAccountData(solana.Token2022ProgramID, a.Lamports, a.Data) {
				return false
			}
		default:
			if f.offset > uint64(len(a.Data)) || !bytes.HasPrefix(a.Data[f.offset:], f.match) {
				return false
			}
		}
	}
	return true
}
