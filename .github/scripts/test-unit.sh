#!/usr/bin/env bash
# Unit tests across every module in the go.work workspace, run from the repo root (make test.unit).
# Directory patterns ({{.Dir}}/...), not module-path patterns: in a go.work workspace a path pattern
# like <module>/... prefix-matches into sibling modules.
# Writes a merged cover profile (coverage.out) spanning every workspace module. The per-package
# "coverage: x%" lines are filtered out of the log and replaced by one per-package table printed
# at the end, even when tests fail. The go test exit status is kept so failures still fail the run.
set -uo pipefail

# cover profile (stdin) -> markdown table, one row per package group + Overall, counting lines as Codecov does:
# a partly run line counts as uncovered, and blank, comment and lone-brace lines are left out.
cover_markdown() {
    awk '
# kind of one line from its distinct "start,end,hit" pieces (empty = open end), combined like combine_partials
# in Codecov (github.com/codecov/umbrella apps/worker/services/report/languages/go.py)
function kind(list,    n, T, p, i, s, h, best, maxs, maxc, lc, col, c, haseol, eolh, nr, rs, re, rv, first, cnt, hits) {
	n = split(list, T, ";")
	if (n == 1) { split(T[1], p, ","); return p[3] ? "hit" : "miss" }
	maxc = -1
	for (i = 1; i <= n; i++) {
		split(T[i], p, ","); s = p[1] + 0; h = p[3] + 0
		if (h > best) best = h
		if (s > maxs) maxs = s
		if (p[2] != "") for (c = s; c < p[2] + 0; c++) { if (!(c in col) || h > col[c]) col[c] = h; if (c > maxc) maxc = c }
	}
	lc = (maxc >= 0 ? maxc : maxs) + 1
	for (i = 1; i <= n; i++) {
		split(T[i], p, ","); if (p[2] != "") continue
		h = p[3] + 0; haseol = 1; if (h > eolh) eolh = h
		for (c = p[1] + 0; c < lc; c++) if (!(c in col) || h > col[c]) col[c] = h
	}
	for (c = 0; c < lc; c++) {
		if (!(c in col)) continue
		if (nr == 0 || col[c] != rv[nr]) { nr++; rs[nr] = c; rv[nr] = col[c] }
		re[nr] = c + 1
	}
	if (nr == 0) return best ? "hit" : "miss"
	first = 1
	if (rs[1] == 0 && re[1] == 1) { if (nr == 1) return rv[1] ? "hit" : "miss"; first = 2 }
	if (haseol && !(re[nr] == lc && rv[nr] == eolh)) { nr++; rv[nr] = eolh }
	cnt = nr - first + 1
	for (i = first; i <= nr; i++) if (rv[i]) hits++
	if (cnt == 1) return hits ? "hit" : "miss"
	return hits == cnt ? "hit" : hits ? "partial" : "miss"
}
# if/else, not a ternary: mawk creates piece[k] before evaluating the right-hand side
function add(k, t) {
	if ((k, t) in seen) return
	seen[k, t] = 1
	if (k in piece) piece[k] = piece[k] ";" t
	else piece[k] = t
}
# git-ignored files never reach Codecov; a local run can still compile one
BEGIN { while (("git ls-files -oi --exclude-standard \"*.go\"" | getline f) > 0) ignored[f] = 1 }
/^mode:/ || NF < 3 { next }
{
	i = index($1, ":"); f = substr($1, 1, i - 1)
	sub("^github.com/datazip-inc/olake/", "", f)
	# generated protobuf is left out here, as codecov.yml ignores it
	if (f ~ /\.pb\.go$/ || f in ignored) next
	split(substr($1, i + 1), r, /[.,]/)
	sl = r[1] + 0; el = r[3] + 0; h = ($3 > 0); file[f] = 1
	if (sl == el) { add(f SUBSEP sl, r[2] "," r[4] "," h); next }
	add(f SUBSEP sl, r[2] ",," h)
	for (l = sl + 1; l < el; l++) add(f SUBSEP l, "0,," h)
	if (r[4] + 0 > 2) add(f SUBSEP el, "," r[4] "," h)
}
END {
	# exactly the lines Codecov leaves out of Go reports (codecov/codecov-cli services/upload/upload_collector.py):
	# blank, comment, a lone brace, "func {", a bare /* or */
	for (f in file) {
		n = 0
		while ((getline s < f) > 0) {
			n++
			if (s ~ /^[[:space:]]*(\/\/.*)?$/ || s ~ /^[[:space:]]*([{}]|func[[:space:]]*[{])[[:space:]]*(\/\/.*)?$/ || s ~ /^[[:space:]]*(\/\*|\*\/)[[:space:]]*$/) skip[f, n] = 1
		}
		close(f)
		if (n == 0) print "cannot read " f ", so the table also counts its blank, comment and brace lines" > "/dev/stderr"
	}
	for (k in piece) {
		if (k in skip) continue
		split(k, a, SUBSEP)
		n = split(a[1], p, "/")
		if (n == 1) g = "(root)"
		else if ((p[1] == "drivers" || p[1] == "destination") && n >= 3) g = p[1] "/" p[2]
		else g = p[1]
		tot[g]++; all++
		if (kind(piece[k]) == "hit") { cov[g]++; allcov++ }
	}
	print "| Package | Coverage | Lines |"
	print "|---|---|---|"
	# int(), because Codecov rounds down
	for (g in tot) printf "| `%s` | %.2f%% | %d/%d |\n", g, int(10000 * cov[g] / tot[g]) / 100, cov[g], tot[g] | "sort"
	close("sort")
	if (all > 0) printf "| **Overall** | **%.2f%%** | **%d/%d** |\n", int(10000 * allcov / all) / 100, allcov, all
}'
}

# markdown table (stdin) -> aligned boxed table for terminals / job logs.
cover_box() {
    awk -F'|' '
NR == 2 { next }
{
	rows = NR
	for (i = 2; i < NF; i++) { gsub(/^ +| +$/, "", $i); c[NR, i] = $i; if (length($i) > w[i]) w[i] = length($i) }
}
END {
	sep = "+"
	for (i = 2; i <= 4; i++) { s = sprintf("%*s", w[i] + 2, ""); gsub(/ /, "-", s); sep = sep s "+" }
	for (r = 1; r <= rows; r++) {
		if (r == 2) continue
		if (r == 1 || r == 3 || r == rows) print sep
		out = "|"
		for (i = 2; i <= 4; i++) out = out sprintf(" %-*s |", w[i], c[r, i])
		print out
	}
	print sep
}'
}

# table.md is what Codecov's own code makes of cover.txt, so a change that counts lines differently fails here.
if ! cover_markdown <.github/scripts/testdata/cover.txt | diff .github/scripts/testdata/table.md -; then
    echo "cover_markdown no longer counts lines as Codecov does" >&2
    exit 1
fi

# Left unquoted on purpose: the newline-separated patterns word-split into separate arguments.
packages=$(go list -m -f '{{.Dir}}' | sed "s#^$(pwd)#.#"'; s#$#/...#')
coverpkg=$(echo $packages | tr ' ' ',')

tab=$(printf '\t')
rcfile=$(mktemp)

# Run the tests and stream the log through sed; the go test exit status goes to $rcfile because
# the pipeline's own status is sed's.
{
    go test -v -count=1 \
        -coverpkg="$coverpkg" \
        -coverprofile=coverage.out \
        $packages 2>&1
    echo $? >"$rcfile"
} |
    sed -E \
        -e '/^[[:space:]]*coverage: /d' \
        -e 's#^[[:space:]]+(github\.com/[^[:space:]]+)[[:space:]]+coverage: 0\.0% of statements.*$#?   '"$tab"'\1'"$tab"'[no test files]#' \
        -e 's#[[:space:]]+coverage: [0-9.]+% of statements.*$##'

rc=$(cat "$rcfile")
rm -f "$rcfile"

if [[ -s coverage.out ]]; then
    cover_markdown <coverage.out | tr -d '`*' | cover_box
fi

exit "$rc"
