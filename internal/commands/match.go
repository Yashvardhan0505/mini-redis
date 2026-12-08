package commands

// globMatch reports whether s matches a KEYS pattern. It is a direct port of
// Redis's stringmatchlen (util.c), quirks included, so KEYS returns exactly
// what Redis would. Syntax: '*' any run of bytes, '?' any one byte, [abc] one
// of a set, [^a] anything but a, [a-z] a range, \x a literal x.
//
// Go's path.Match differs: it treats '/' specially and rejects bad patterns.
func globMatch(pattern, s string) bool {
	skipLonger := false
	return globMatchAt(pattern, 0, s, 0, &skipLonger, 0)
}

// skipLonger is Redis's guard against exponential backtracking: once a '*'
// has failed against every suffix, longer attempts cannot succeed either.
func globMatchAt(p string, pi int, s string, si int, skipLonger *bool, nesting int) bool {
	if nesting > 1000 { // Redis's recursion limit
		return false
	}
	// at mimics reading a C string: past the end is the NUL terminator.
	at := func(i int) byte {
		if i < len(p) {
			return p[i]
		}
		return 0
	}
	for pi < len(p) && si < len(s) {
		switch p[pi] {
		case '*':
			for at(pi+1) == '*' {
				pi++
			}
			if pi == len(p)-1 {
				return true
			}
			for si < len(s) {
				if globMatchAt(p, pi+1, s, si, skipLonger, nesting+1) {
					return true
				}
				if *skipLonger {
					return false
				}
				si++
			}
			*skipLonger = true
			return false
		case '?':
			si++
		case '[':
			pi++
			not := at(pi) == '^'
			if not {
				pi++
			}
			matched := false
			for {
				if at(pi) == '\\' && len(p)-pi >= 2 {
					pi++
					if p[pi] == s[si] {
						matched = true
					}
				} else if at(pi) == ']' {
					break
				} else if pi >= len(p) { // unclosed '[': Redis steps back one
					pi--
					break
				} else if len(p)-pi >= 3 && p[pi+1] == '-' {
					lo, hi := p[pi], p[pi+2]
					if lo > hi {
						lo, hi = hi, lo
					}
					pi += 2
					if s[si] >= lo && s[si] <= hi {
						matched = true
					}
				} else if p[pi] == s[si] {
					matched = true
				}
				pi++
			}
			if not {
				matched = !matched
			}
			if !matched {
				return false
			}
			si++
		case '\\':
			if len(p)-pi >= 2 {
				pi++
			}
			fallthrough
		default:
			if p[pi] != s[si] {
				return false
			}
			si++
		}
		pi++
		if si == len(s) {
			for at(pi) == '*' {
				pi++
			}
			break
		}
	}
	return pi == len(p) && si == len(s)
}
