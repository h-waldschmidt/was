// Package artifact defines the build identity shared by the CLI and scheduler.
package artifact

import "strings"

// Build describes a worker generation. A Pin can omit the contract digest.
type Build struct {
	SHA256   string `json:"sha256"`
	Contract string `json:"contract_sha256"`
}

func ValidDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !(c >= 'a' && c <= 'f' || c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}

type Pin struct {
	SHA256   string
	Contract string
}

// Parse accepts the optional segment of /build/{build}. An empty value
// represents the original unpinned route. Never normalize a malformed pin.
func Parse(token string) (Pin, bool) {
	if token == "" {
		return Pin{}, true
	}
	digest, contract, hasContract := strings.Cut(token, ".")
	if !ValidDigest(digest) || (hasContract && !ValidDigest(contract)) {
		return Pin{}, false
	}
	return Pin{SHA256: digest, Contract: contract}, true
}

func (p Pin) Suffix() string {
	if p.SHA256 == "" {
		return ""
	}
	if p.Contract == "" {
		return "/build/" + p.SHA256
	}
	return "/build/" + p.SHA256 + "." + p.Contract
}

func (p Pin) Matches(b Build) bool {
	return b.SHA256 == p.SHA256 && (p.Contract == "" || p.Contract == b.Contract)
}
