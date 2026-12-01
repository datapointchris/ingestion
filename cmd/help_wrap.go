package cmd

import "strings"

// helpWrapWidth is the column that help text wraps within, so it reads whole
// on an 80-column terminal.
const helpWrapWidth = 80

// wrapHelp joins words with single spaces into lines of at most helpWrapWidth
// columns. The first line starts with first and each later one with indent. It
// wraps a list spliced into help, whose printed width the source cannot show.
func wrapHelp(first, indent string, words []string) string {
	var b strings.Builder
	line, empty := first, true
	for _, word := range words {
		if !empty && len(line)+1+len(word) > helpWrapWidth {
			b.WriteString(line + "\n")
			line, empty = indent, true
		}
		if !empty {
			line += " "
		}
		line += word
		empty = false
	}
	return b.String() + line
}
