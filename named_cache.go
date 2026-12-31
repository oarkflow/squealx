package squealx

import (
	"sync"
	"unicode"
	"unicode/utf8"
)

const (
	namedCacheMaxEntries  = 2048
	namedCacheMaxQueryLen = 8 << 10

	// The cache is sharded so parallel compile lookups do not contend on a
	// single RWMutex. Eviction is approximate FIFO per shard: each shard
	// holds namedCacheMaxEntries/namedCacheShards entries and evicts its
	// own oldest insertion, so the total bound is preserved but a hot
	// shard can evict while another still has room.
	namedCacheShards     = 16
	namedCacheShardCap   = namedCacheMaxEntries / namedCacheShards
	namedCacheShardShift = 60 // top bits of the hash pick the shard
)

type namedCacheKey struct {
	q string
	b int
}

type namedCacheVal struct {
	bound string
	names []string
}

type namedCacheShard struct {
	sync.RWMutex
	m     map[namedCacheKey]namedCacheVal
	order [namedCacheShardCap]namedCacheKey
	next  int
}

var namedCacheShardsArr [namedCacheShards]namedCacheShard

// namedCache aliases shard 0. It is retained for in-package tests/tools
// that inspect cache size; production lookups go through the shards.
var namedCache = &namedCacheShardsArr[0]

func init() {
	for i := range namedCacheShardsArr {
		namedCacheShardsArr[i].m = make(map[namedCacheKey]namedCacheVal, 64)
	}
}

// namedCacheHash is FNV-1a over the query and bind type, allocation-free.
func namedCacheHash(query string, bindType int) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(query); i++ {
		h ^= uint64(query[i])
		h *= 1099511628211
	}
	h ^= uint64(bindType + 1)
	h *= 1099511628211
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

// compileNamedQueryCached is compileNamedQuery with memoization. The returned
// names slice is shared and must not be modified.
func compileNamedQueryCached(query string, bindType int) (string, []string, error) {
	if len(query) > namedCacheMaxQueryLen {
		return compileNamedQuery(query, bindType)
	}
	shard := &namedCacheShardsArr[namedCacheHash(query, bindType)>>namedCacheShardShift]
	key := namedCacheKey{query, bindType}
	shard.RLock()
	v, ok := shard.m[key]
	shard.RUnlock()
	if ok {
		return v.bound, v.names, nil
	}
	bound, names, err := compileNamedQuery(query, bindType)
	if err != nil {
		return bound, names, err
	}
	shard.Lock()
	if _, exists := shard.m[key]; !exists {
		if len(shard.m) >= namedCacheShardCap {
			delete(shard.m, shard.order[shard.next])
		}
		shard.m[key] = namedCacheVal{bound, names}
		shard.order[shard.next] = key
		shard.next = (shard.next + 1) % namedCacheShardCap
	}
	shard.Unlock()
	return bound, names, nil
}

// mayContainNamedParam is an allocation-free pre-check: it reports whether the
// query has a ':' followed by a letter or underscore.
func mayContainNamedParam(q string) bool {
	for i := 0; i+1 < len(q); i++ {
		if q[i] != ':' {
			continue
		}
		c := q[i+1]
		if c == '_' || (c|0x20 >= 'a' && c|0x20 <= 'z') {
			return true
		}
		if c >= utf8.RuneSelf {
			if r, _ := utf8.DecodeRuneInString(q[i+1:]); unicode.IsLetter(r) {
				return true
			}
		}
	}
	return false
}

// inMatches reports whether query matches InReg, guarded by the cheap
// mayContainIN prefilter so the regexp engine only runs when a standalone
// "in" token is actually present. It is a heuristic pre-check only;
// prepareNamedInQuery does the lexical scan that decides actual expansion.
func inMatches(query string) bool {
	return mayContainIN(query) && InReg.MatchString(query)
}

// isWordByte reports whether b can be part of an identifier, for the purposes
// of the word-boundary check in mayContainIN.
func isWordByte(b byte) bool {
	return b == '_' || (b|0x20 >= 'a' && b|0x20 <= 'z') || (b >= '0' && b <= '9')
}

// mayContainIN is an allocation-free pre-check: it reports whether the query
// contains a standalone "in" token (case-insensitive), which is a necessary
// condition for InReg to match.
func mayContainIN(q string) bool {
	for i := 0; i+1 < len(q); i++ {
		if q[i]|0x20 != 'i' || q[i+1]|0x20 != 'n' {
			continue
		}
		if i > 0 && isWordByte(q[i-1]) {
			continue
		}
		if i+2 < len(q) && isWordByte(q[i+2]) {
			continue
		}
		return true
	}
	return false
}
