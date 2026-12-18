// Copyright © 2025 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dropbox

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
)

type captureTransport struct{ arg string }

func (c *captureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.arg = r.Header.Get("Dropbox-API-Arg")

	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewBufferString(`{}`)), Header: http.Header{}}, nil
}

// TestUploadFile_PathIsEncodedAsJSON is the regression test for the upload
// argument being built with fmt.Sprintf: a path with a quote produced invalid
// JSON (or extra JSON fields), so the request failed or did something else.
// The header must be valid, ASCII-only JSON that decodes to the exact path.
func TestUploadFile_PathIsEncodedAsJSON(t *testing.T) {
	paths := []string{
		`/plain.txt`,
		`/a "quoted" name.txt`,
		`/back\slash\n.txt`,
		`/x", "mode": "add`,
		"/unicode-\u00fc-\u6f22\u5b57-\U0001F600.txt",
	}

	for _, p := range paths {
		tr := &captureTransport{}
		c := &HTTPClient{accessToken: "t", httpClient: &http.Client{Transport: tr}}

		if _, err := c.UploadFile(context.Background(), p, []byte("x")); err != nil {
			t.Fatalf("%q: %v", p, err)
		}

		for i := 0; i < len(tr.arg); i++ {
			if tr.arg[i] >= 0x7f {
				t.Fatalf("%q: header %q has a non-ASCII byte", p, tr.arg)
			}
		}

		var got struct {
			Path string `json:"path"`
			Mode string `json:"mode"`
			Mute bool   `json:"mute"`
		}

		if err := json.Unmarshal([]byte(tr.arg), &got); err != nil {
			t.Fatalf("%q: header %q is not valid JSON: %v", p, tr.arg, err)
		}

		if got.Path != p || got.Mode != "overwrite" || got.Mute {
			t.Fatalf("%q: header decodes to %+v", p, got)
		}
	}
}
