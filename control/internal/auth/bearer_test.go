package auth

import (
	"net/http/httptest"
	"testing"
)

func TestRequire(t *testing.T) {
	for _, tc := range []struct {
		values []string
		want   bool
	}{
		{nil, false},
		{[]string{"Bearer "}, false},
		{[]string{"Basic data"}, false},
		{[]string{"Bearer data", "Bearer admin"}, false},
		{[]string{"Bearer unknown"}, false},
		{[]string{"Bearer data"}, true},
		{[]string{"bearer admin"}, true},
	} {
		r := httptest.NewRequest("GET", "/traces?access_token=data", nil)
		for _, v := range tc.values {
			r.Header.Add("Authorization", v)
		}
		w := httptest.NewRecorder()
		if got := Require(w, r, "", "data", "admin"); got != tc.want {
			t.Errorf("headers %q: accepted %v", tc.values, got)
		}
		if !tc.want && (w.Code != 401 || w.Header().Get("WWW-Authenticate") == "") {
			t.Errorf("missing challenge for %q", tc.values)
		}
	}
}
