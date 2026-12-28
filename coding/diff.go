package coding

import (
	"bytes"
	"fmt"
	"path/filepath"
	"strings"
)

const (
	diffContextLines = 3
	maxLCSCells      = 250000
)

type diffOpKind uint8

const (
	opEqual diffOpKind = iota
	opDelete
	opInsert
)

type diffOp struct {
	kind  diffOpKind
	text  string
	aLine int
	bLine int
}

// UnifiedDiff formats a unified diff between two UTF-8 file images.
// Identical images produce an empty string.
func UnifiedDiff(rel string, before, after FileImage) string {
	if before.Exists == after.Exists && bytes.Equal(before.Data, after.Data) {
		return ""
	}
	slashPath := filepath.ToSlash(rel)
	var b strings.Builder
	if !before.Exists {
		b.WriteString("--- /dev/null\n")
	} else {
		fmt.Fprintf(&b, "--- a/%s\n", slashPath)
	}
	if !after.Exists {
		b.WriteString("+++ /dev/null\n")
	} else {
		fmt.Fprintf(&b, "+++ b/%s\n", slashPath)
	}
	aLines := splitDiffLines(string(before.Data))
	bLines := splitDiffLines(string(after.Data))
	ops := diffLines(aLines, bLines)
	writeUnifiedHunks(&b, ops, diffContextLines)
	return b.String()
}

func splitDiffLines(s string) []string {
	if s == "" {
		return nil
	}
	lines := strings.SplitAfter(s, "\n")
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}

func diffLines(a, b []string) []diffOp {
	prefix := 0
	for prefix < len(a) && prefix < len(b) && a[prefix] == b[prefix] {
		prefix++
	}
	aEnd := len(a)
	bEnd := len(b)
	for aEnd > prefix && bEnd > prefix && a[aEnd-1] == b[bEnd-1] {
		aEnd--
		bEnd--
	}

	var ops []diffOp
	for i := 0; i < prefix; i++ {
		ops = append(ops, diffOp{kind: opEqual, text: a[i], aLine: i, bLine: i})
	}
	aMid := a[prefix:aEnd]
	bMid := b[prefix:bEnd]
	if len(aMid) > 0 && len(bMid) > 0 && len(aMid)*len(bMid) <= maxLCSCells {
		ops = append(ops, lcsOps(aMid, bMid, prefix, prefix)...)
	} else {
		for i, line := range aMid {
			ops = append(ops, diffOp{kind: opDelete, text: line, aLine: prefix + i, bLine: prefix})
		}
		for j, line := range bMid {
			ops = append(ops, diffOp{kind: opInsert, text: line, aLine: aEnd, bLine: prefix + j})
		}
	}
	for i := 0; i < len(a)-aEnd; i++ {
		ops = append(ops, diffOp{kind: opEqual, text: a[aEnd+i], aLine: aEnd + i, bLine: bEnd + i})
	}
	return ops
}

func lcsOps(a, b []string, aOff, bOff int) []diffOp {
	n, m := len(a), len(b)
	stride := m + 1
	dp := make([]int, (n+1)*stride)
	for i := n - 1; i >= 0; i-- {
		row := i * stride
		next := (i + 1) * stride
		for j := m - 1; j >= 0; j-- {
			if a[i] == b[j] {
				dp[row+j] = dp[next+j+1] + 1
			} else if dp[next+j] >= dp[row+j+1] {
				dp[row+j] = dp[next+j]
			} else {
				dp[row+j] = dp[row+j+1]
			}
		}
	}
	ops := make([]diffOp, 0, n+m)
	i, j := 0, 0
	for i < n && j < m {
		if a[i] == b[j] {
			ops = append(ops, diffOp{kind: opEqual, text: a[i], aLine: aOff + i, bLine: bOff + j})
			i++
			j++
		} else if dp[(i+1)*stride+j] >= dp[i*stride+j+1] {
			ops = append(ops, diffOp{kind: opDelete, text: a[i], aLine: aOff + i, bLine: bOff + j})
			i++
		} else {
			ops = append(ops, diffOp{kind: opInsert, text: b[j], aLine: aOff + i, bLine: bOff + j})
			j++
		}
	}
	for i < n {
		ops = append(ops, diffOp{kind: opDelete, text: a[i], aLine: aOff + i, bLine: bOff + j})
		i++
	}
	for j < m {
		ops = append(ops, diffOp{kind: opInsert, text: b[j], aLine: aOff + i, bLine: bOff + j})
		j++
	}
	return ops
}

func writeUnifiedHunks(b *strings.Builder, ops []diffOp, ctx int) {
	type span struct{ lo, hi int }
	var spans []span
	for i := 0; i < len(ops); {
		if ops[i].kind == opEqual {
			i++
			continue
		}
		start := i
		for i < len(ops) && ops[i].kind != opEqual {
			i++
		}
		lo := max(0, start-ctx)
		hi := min(len(ops), i+ctx)
		if len(spans) > 0 && lo <= spans[len(spans)-1].hi {
			spans[len(spans)-1].hi = hi
		} else {
			spans = append(spans, span{lo: lo, hi: hi})
		}
	}
	for _, s := range spans {
		aCount, bCount := 0, 0
		for _, op := range ops[s.lo:s.hi] {
			switch op.kind {
			case opEqual:
				aCount++
				bCount++
			case opDelete:
				aCount++
			case opInsert:
				bCount++
			}
		}
		aStart := ops[s.lo].aLine + 1
		if aCount == 0 {
			aStart = ops[s.lo].aLine
		}
		bStart := ops[s.lo].bLine + 1
		if bCount == 0 {
			bStart = ops[s.lo].bLine
		}
		fmt.Fprintf(b, "@@ -%d,%d +%d,%d @@\n", aStart, aCount, bStart, bCount)
		for _, op := range ops[s.lo:s.hi] {
			switch op.kind {
			case opEqual:
				writeDiffLine(b, ' ', op.text)
			case opDelete:
				writeDiffLine(b, '-', op.text)
			case opInsert:
				writeDiffLine(b, '+', op.text)
			}
		}
	}
}

func writeDiffLine(b *strings.Builder, prefix byte, line string) {
	b.WriteByte(prefix)
	b.WriteString(line)
	if !strings.HasSuffix(line, "\n") {
		b.WriteString("\n\\ No newline at end of file\n")
	}
}
