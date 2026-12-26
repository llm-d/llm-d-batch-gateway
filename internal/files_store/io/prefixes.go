/*
Copyright 2026 The llm-d Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package io

import (
	"context"
	"errors"
	"io"
	"os"
	"path"
	"strings"
)

// WalkPrefixes implements the delimiter listing for filesystem-backed stores.
// Do not recurse through tenant files or follow a symlink in place of a
// results directory.
func WalkPrefixes(ctx context.Context, root *os.Root, prefix string, visit func(string) error) error {
	dir, match := path.Split(prefix)
	name := path.Clean(dir)
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return nil
	}
	f, err := root.Open(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries, err := f.ReadDir(100)
		for _, e := range entries {
			if e.IsDir() && strings.HasPrefix(e.Name(), match) {
				if err := visit(dir + e.Name() + "/"); err != nil {
					return err
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
