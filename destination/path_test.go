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

package destination

import (
	"errors"
	"strings"
	"testing"

	"github.com/conduitio-labs/conduit-connector-dropbox/pkg/dropbox"
	"github.com/conduitio/conduit-commons/opencdc"
)

// A record whose collection or file name is not valid UTF-8 is refused
// before any request, naming the metadata key and not the value.
func TestGetFilepath_InvalidUTF8Refused(t *testing.T) {
	d := &Destination{}

	for _, key := range []string{opencdc.MetadataCollection, opencdc.MetadataFileName} {
		md := opencdc.Metadata{opencdc.MetadataCollection: "dir", opencdc.MetadataFileName: "f.txt"}
		md[key] = "bad-\xff"

		_, err := d.getFilepath(opencdc.Record{Metadata: md})
		if !errors.Is(err, dropbox.ErrPathNotUTF8) || !strings.Contains(err.Error(), key) || strings.Contains(err.Error(), "bad-") {
			t.Errorf("%s: got %v, want %v naming %s and not the value", key, err, dropbox.ErrPathNotUTF8, key)
		}
	}

	if _, err := d.getFilepath(opencdc.Record{Metadata: opencdc.Metadata{opencdc.MetadataFileName: "ok.txt"}}); err != nil {
		t.Fatalf("valid path refused: %v", err)
	}
}
