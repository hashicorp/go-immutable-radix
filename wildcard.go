// SPDX-License-Identifier: MPL-2.0

package iradix

import "bytes"

// WildcardSemanticsVersion identifies the MatchWithWildcards semantics. Version 2
// (module v2.3.0) is segment-aligned: a '*' matches only as a whole final segment, and
// "a.*" never matches "a". v2.2.0 had no such constant, so code that depends on the
// fixed semantics can reference it and fail to compile against the defective version.
const WildcardSemanticsVersion = 2

// MatchWithWildcards checks if a key matches any pattern in the tree, considering wildcard
// patterns at dot-separated segment boundaries. This performs a single tree traversal,
// checking for wildcard matches during the descent through the tree.
//
// For example, given key "tenant.abc123.project.xyz789.member.add", it checks for:
//   - "*" (universal wildcard)
//   - "tenant.*"
//   - "tenant.abc123.*"
//   - "tenant.abc123.project.*"
//   - "tenant.abc123.project.xyz789.*"
//   - "tenant.abc123.project.xyz789.member.*"
//   - "tenant.abc123.project.xyz789.member.add" (exact match)
//
// The function returns true if any match is found.
//
// Semantics (version 2, see WildcardSemanticsVersion). Matching is segment-aligned:
//   - a stored "*" alone matches every non-empty key;
//   - a stored key without '*' matches exactly that key;
//   - a stored "p.*" matches a key iff the key starts with "p." and at least one more
//     byte follows the '.'; "p.*" never matches "p" or "p.", whatever the tree shape;
//   - a '*' inside a segment ("a.b*") or in a middle segment ("a.*.b") is not a
//     wildcard: such keys match only byte-exactly, and they never widen what their
//     siblings match.
//
// v2.2.0 differed in three tree-shape-dependent ways (fixed in v2.3.0): any leaf edge
// whose prefix merely started with '*' matched (so "t.X.*.list" next to "t.X.read"
// granted every "t.X.<anything>"); "a.*" matched "a" when it shared a compressed node
// with it; and an edge '*' was accepted at any byte, so "t.a*" acted as a byte-prefix
// glob matching "t.axyz". Callers should still refuse malformed keys at insert.
func (n *Node[T]) MatchWithWildcards(key []byte) bool {
	if len(key) == 0 {
		_, ok := n.Get(key)
		return ok
	}

	// Check for universal wildcard "*"
	if _, ok := n.Get([]byte("*")); ok {
		return true
	}

	// Perform tree traversal while checking for wildcards at dot boundaries
	return n.matchWithWildcardsFrom(key, key)
}

// matchWithWildcardsFrom performs the traversal.
// - originalKey: the full original key (never changes)
// - search: the remaining part to search
func (n *Node[T]) matchWithWildcardsFrom(originalKey, search []byte) bool {
	// Base case: search exhausted - check for exact match
	if len(search) == 0 {
		return n.isLeaf()
	}

	// Before looking for the specific edge, check if there's a wildcard '*' edge
	// This handles patterns like "tenant.*" where '*' is a direct child.
	//
	// The '*' must be a whole final segment of a stored key: the input consumed so far
	// has to end at a '.' boundary, and the child must be a leaf whose prefix is exactly
	// "*" (not "*.list" or "*x"). search is non-empty here, so at least one byte follows
	// the '.'. Without these checks v2.2.0 over-granted (defects D1 and D3).
	if consumed := len(originalKey) - len(search); consumed > 0 && originalKey[consumed-1] == '.' {
		_, wildcardNode := n.getEdge('*')
		if wildcardNode != nil && wildcardNode.isLeaf() && len(wildcardNode.prefix) == 1 {
			// Found a "<consumed>*" pattern at this level
			return true
		}
	}

	// Look for the next edge matching our search
	_, next := n.getEdge(search[0])
	if next == nil {
		return false
	}

	// Check if this node's prefix represents a wildcard pattern (ends with ".*")
	if len(next.prefix) >= 2 &&
		next.prefix[len(next.prefix)-2] == '.' &&
		next.prefix[len(next.prefix)-1] == '*' &&
		next.isLeaf() {
		// This is a wildcard pattern. Check if search matches the prefix before ".*"
		wildcardPrefix := next.prefix[:len(next.prefix)-2] // Remove ".*"
		if bytes.HasPrefix(search, wildcardPrefix) {
			// The search key matches this wildcard pattern only if a '.' follows the
			// prefix and at least one more byte follows that '.'. v2.2.0 also returned
			// true when search ended right after the prefix, so "a.*" matched "a" in
			// this compressed shape but not once a sibling split the node (defect D2).
			if len(search) > len(wildcardPrefix)+1 && search[len(wildcardPrefix)] == '.' {
				return true
			}
		}
	}

	// Check if the node's prefix matches our search for normal traversal
	if bytes.HasPrefix(search, next.prefix) {
		// Prefix matches - consume it and recurse
		return next.matchWithWildcardsFrom(originalKey, search[len(next.prefix):])
	} else if bytes.HasPrefix(next.prefix, search) {
		// Search is shorter than prefix but matches what we have
		// Check if this is an exact match (we've consumed all of search)
		return next.isLeaf() && len(search) == len(next.prefix)
	}

	// Prefix mismatch
	return false
}
