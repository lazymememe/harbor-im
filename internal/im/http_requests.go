package im

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
)

const maxJSONBody = 64 << 10

// decodeJSONBody only accepts fields declared by this endpoint's request type.
// Empty bodies retain zero values; the business service validates required data.
func decodeJSONBody(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBody+1))
	if err != nil {
		return &Fault{Status: 400, Code: "invalid_json", Message: "cannot read JSON request"}
	}
	if len(raw) > maxJSONBody {
		return &Fault{Status: 413, Code: "too_large", Message: "request too large"}
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil
	}
	if raw[0] != '{' {
		return &Fault{Status: 400, Code: "invalid_json", Message: "JSON object required"}
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return &Fault{Status: 400, Code: "invalid_json", Message: "invalid JSON request"}
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return &Fault{Status: 400, Code: "invalid_json", Message: "only one JSON object is allowed"}
	}
	return nil
}

func validateQuery(r *http.Request, allowed ...string) error {
	for key := range r.URL.Query() {
		found := false
		for _, name := range allowed {
			if key == name {
				found = true
				break
			}
		}
		if !found {
			return &Fault{Status: 400, Code: "invalid_input", Message: "unsupported query parameter: " + key}
		}
	}
	return nil
}

func queryInt(r *http.Request, name string) (int64, error) {
	value := r.URL.Query().Get(name)
	if value == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 0 {
		return 0, &Fault{Status: 400, Code: "invalid_input", Message: "invalid pagination value"}
	}
	return n, nil
}

func pathID(r *http.Request, name string) (int64, error) {
	n, err := strconv.ParseInt(r.PathValue(name), 10, 64)
	if err != nil || n <= 0 {
		return 0, &Fault{Status: 400, Code: "invalid_input", Message: "invalid resource identifier"}
	}
	return n, nil
}
