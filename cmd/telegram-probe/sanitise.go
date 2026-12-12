package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// fixtures are the raw records copied into backend/telegram/testdata:
// the step name of the record and the name of the fixture.
var fixtures = []struct{ step, name string }{
	{"q01-appconfig", "app-config.json"},
	{"q06-text-first", "send-message.json"},
	{"q06-text-same", "send-message-duplicate-random-id.json"},
	{"q06-text-after-delete", "send-message-duplicate-random-id-deleted.json"},
	{"q06-media-first", "send-media.json"},
	{"q06-media-same", "send-media-duplicate-random-id.json"},
	{"q05-send-1part", "send-media-empty-file.json"},
	{"q08-copy", "send-media-copy.json"},
	{"q09-delete-100", "delete-messages.json"},
	{"q09-get-deleted", "get-messages-deleted.json"},
	{"q10-page-l7-0", "history-page.json"},
	{"q04-corrupt", "get-file-bad-reference.json"},
	{"q12-hashes-0", "file-hashes.json"},
	{"q15-crossing-1-MiB-precisetrue", "get-file-limit-invalid.json"},
	{"q14-account-ttl", "account-ttl.json"},
}

// Placeholders of the sanitised fixtures.
const (
	placeholderUserID    = 1000001
	placeholderChannelID = 2000002
	placeholderRef       = "XFILEREFERENCE"
	placeholderName      = "Probe"
)

// sanitiseRun writes the sanitised fixtures of a run directory to out.
func sanitiseRun(run, out string) error {
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	for _, f := range fixtures {
		matches, err := filepath.Glob(filepath.Join(run, "*-"+f.step+".json"))
		if err != nil {
			return err
		}
		if len(matches) == 0 {
			fmt.Printf("%-40s missing in %s\n", f.step, run)
			continue
		}
		raw, err := os.ReadFile(matches[0])
		if err != nil {
			return err
		}
		var v any
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(&v); err != nil {
			return fmt.Errorf("%s: %w", matches[0], err)
		}
		ids := map[string]any{}
		collectIDs(v, ids)
		v = sanitise(v, ids)
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(out, f.name), append(b, '\n'), 0o644); err != nil {
			return err
		}
		fmt.Printf("%-40s -> %s\n", filepath.Base(matches[0]), f.name)
	}
	return nil
}

// collectIDs finds the ids of the users and channels in v, mapped to
// their placeholders.
func collectIDs(v any, ids map[string]any) {
	switch v := v.(type) {
	case map[string]any:
		if id, ok := v["id"].(json.Number); ok {
			switch v["_"] {
			case "user":
				ids[id.String()] = json.Number(fmt.Sprint(placeholderUserID))
			case "channel", "channelForbidden":
				ids[id.String()] = json.Number(fmt.Sprint(placeholderChannelID))
			}
		}
		for _, x := range v {
			collectIDs(x, ids)
		}
	case []any:
		for _, x := range v {
			collectIDs(x, ids)
		}
	}
}

// sanitise drops the account's secrets and names from v: access hashes,
// file references, phone numbers, names and the ids of users and
// channels are replaced by placeholders.
func sanitise(v any, ids map[string]any) any {
	switch v := v.(type) {
	case map[string]any:
		if v["_"] == "user" {
			return map[string]any{"_": "user", "self": v["self"], "id": json.Number(fmt.Sprint(placeholderUserID)), "first_name": placeholderName}
		}
		out := map[string]any{}
		for k, x := range v {
			switch {
			case strings.Contains(strings.ToLower(k), "phone"):
				continue
			case k == "access_hash":
				out[k] = json.Number("0")
			case k == "file_reference":
				out[k] = placeholderRef
			case k == "first_name" || k == "last_name" || k == "username" || k == "usernames":
				out[k] = placeholderName
			case k == "user_id":
				out[k] = json.Number(fmt.Sprint(placeholderUserID))
			default:
				out[k] = sanitise(x, ids)
			}
		}
		return out
	case []any:
		out := make([]any, 0, len(v))
		for _, x := range v {
			// App config entries about phone numbers are dropped.
			if m, ok := x.(map[string]any); ok {
				if k, ok := m["key"].(string); ok && strings.Contains(strings.ToLower(k), "phone") {
					continue
				}
			}
			out = append(out, sanitise(x, ids))
		}
		return out
	case json.Number:
		if r, ok := ids[v.String()]; ok {
			return r
		}
		return v
	case string:
		if strings.Contains(strings.ToLower(v), "phone") {
			return "X"
		}
		return v
	}
	return v
}
