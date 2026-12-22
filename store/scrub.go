package store

import (
	"strings"
	"unicode/utf8"
)

// ScrubHidden is text without each character that the scan's
// ingestion.hidden-unicode rule finds, and how many characters it removed.
// A model reads each of them, and a person sees none:
//
//   - every Unicode tag character (U+E0000 to U+E007F)
//   - every variation selector but U+FE0F (U+FE00 to U+FE0E, U+E0100 to
//     U+E01EF). A run of them can spell out an instruction behind one visible
//     character. An honest one picks a glyph's style, so the character that it
//     follows stays readable without it.
//   - every Hangul filler (U+115F, U+1160, U+3164, U+FFA0)
//   - every bidirectional embedding, override and isolate control (U+202A to
//     U+202E, U+2066 to U+2069)
//   - each run of zero-width characters (U+200B to U+200D, U+2060, U+FE0F,
//     U+FEFF) between two Latin letters or digits
//
// It keeps U+200E and U+200F, which right-to-left text uses, and a joiner or
// U+FE0F inside an emoji or a non-Latin script. A run is judged once the
// characters that always go are gone, so none of them shields one. Any byte
// that is not UTF-8 stays as it is.
func ScrubHidden(text string) (string, int) {
	if !strings.ContainsFunc(text, func(r rune) bool { return hiddenAlways(r) || zeroWidth(r) }) {
		return text, 0
	}
	text, removed := keepRunes(text, func(r rune) bool { return !hiddenAlways(r) })
	var b strings.Builder
	b.Grow(len(text))
	for i := 0; i < len(text); {
		r, size := utf8.DecodeRuneInString(text[i:])
		if !zeroWidth(r) {
			b.WriteString(text[i : i+size])
			i += size
			continue
		}
		end, n := i, 0
		for end < len(text) {
			r, size := utf8.DecodeRuneInString(text[end:])
			if !zeroWidth(r) {
				break
			}
			end, n = end+size, n+1
		}
		if i > 0 && latinOrDigit(text[i-1]) && end < len(text) && latinOrDigit(text[end]) {
			removed += n
		} else {
			b.WriteString(text[i:end])
		}
		i = end
	}
	return b.String(), removed
}

// scrubUnits is units with each one's text and label as ScrubHidden leaves
// them, and how many characters it removed from all of them.
func scrubUnits(units []Unit) ([]Unit, int) {
	out := make([]Unit, len(units))
	removed := 0
	for i, u := range units {
		var n int
		u.Text, n = ScrubHidden(u.Text)
		removed += n
		if u.Label != nil {
			label, n := ScrubHidden(*u.Label)
			u.Label, removed = &label, removed+n
		}
		out[i] = u
	}
	return out, removed
}

// keepRunes is text with only the runes that keep holds, and how many it
// dropped. A byte that is not UTF-8 is kept.
func keepRunes(text string, keep func(rune) bool) (string, int) {
	var b strings.Builder
	b.Grow(len(text))
	dropped := 0
	for i := 0; i < len(text); {
		r, size := utf8.DecodeRuneInString(text[i:])
		if size > 1 && !keep(r) {
			dropped++
		} else {
			b.WriteString(text[i : i+size])
		}
		i += size
	}
	return b.String(), dropped
}

// hiddenAlways says whether r hides text wherever it sits: a tag character, a
// variation selector other than U+FE0F, a Hangul filler, or a bidirectional
// embedding, override or isolate control.
func hiddenAlways(r rune) bool {
	switch {
	case r >= 0xE0000 && r <= 0xE007F,
		r >= 0xE0100 && r <= 0xE01EF, r >= 0xFE00 && r <= 0xFE0E,
		r == 0x115F, r == 0x1160, r == 0x3164, r == 0xFFA0,
		r >= 0x202A && r <= 0x202E, r >= 0x2066 && r <= 0x2069:
		return true
	}
	return false
}

// zeroWidth says whether r is a zero-width character that can split a word.
func zeroWidth(r rune) bool {
	return (r >= 0x200B && r <= 0x200D) || r == 0x2060 || r == 0xFE0F || r == 0xFEFF
}

// latinOrDigit says whether b is an ASCII letter or digit. No byte of a
// multibyte character is ASCII, so one byte decides it.
func latinOrDigit(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}
