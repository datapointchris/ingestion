package cmd

import (
	"fmt"
	"io"
	"reflect"
	"strings"

	"github.com/datapointchris/gotermboard/terminalcontrol"
)

// printStripped is fmt.Fprintf for text built from the service's answers, which carry titles and
// errors that an outsider wrote. It strips the terminal control sequences from each string among
// args, so none reaches the person's terminal. It folds their tabs and line breaks to spaces, so
// each stays in its own table cell and on its own line. The format's own tabs and breaks stand.
func printStripped(w io.Writer, format string, args ...any) (int, error) {
	for i, arg := range args {
		switch v := arg.(type) {
		case error:
			args[i] = strippedToOneLine(v.Error())
		case fmt.Stringer:
			args[i] = strippedToOneLine(v.String())
		default:
			if s := reflect.ValueOf(arg); s.Kind() == reflect.String {
				args[i] = strippedToOneLine(s.String())
			}
		}
	}
	return fmt.Fprintf(w, format, args...)
}

var tabsAndBreaks = strings.NewReplacer("\t", " ", "\n", " ")

func strippedToOneLine(text string) string {
	return tabsAndBreaks.Replace(terminalcontrol.Strip(text))
}
