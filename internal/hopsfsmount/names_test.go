// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestHopsFSHoldsName(t *testing.T) {
	held := map[string]string{
		"ASCII":                   "report-2026_v1 (final).txt",
		"Latin-1 letters":         "caf\u00e9 \u00fc\u00ff.txt",
		"last Latin-1 character":  "\u00ff",
		"no-break space":          "a\u00a0b",
		"cp1252's five C1 holes":  "\u0081\u008d\u008f\u0090\u009d",
		"ASCII control character": "a\tb",
		"question mark":           "a?.txt",
	}
	for what, name := range held {
		assert.True(t, hopsFSHoldsName(name), what)
	}

	refused := map[string]string{
		"first character past Latin-1": "\u0100",
		"Greek":                        "\u03b1.txt",
		"Chinese":                      "\u62a5\u544a.txt",
		"emoji":                        "e\U0001F600.txt",
		"umlaut in two parts":          "u\u0308.txt",
		"narrow no-break space":        "Screenshot 9.41\u202fAM.png",
		"en dash":                      "notes \u2013 draft.md",
		"euro sign":                    "5\u20ac.txt",
		"C1 control character":         "a\u0085.txt",
		"first C1 control character":   "\u0080",
		"last C1 control character":    "\u009f",
		"not UTF-8":                    "caf\xe9.txt",
		"colon":                        "a:b.txt",
	}
	for what, name := range refused {
		assert.False(t, hopsFSHoldsName(name), what)
	}
}
