package im

import (
	"context"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

type Actor struct {
	UserID    int64
	SessionID string
	Expires   time.Time
}

var usernameRE = regexp.MustCompile(`^[a-z0-9_]{3,32}$`)
var clientIDRE = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,64}$`)

func bounded(s string, minN, maxN int) bool {
	return utf8.ValidString(s) && utf8.RuneCountInString(s) >= minN && utf8.RuneCountInString(s) <= maxN
}

func (t *Tx) authenticate(access string) Actor {
	require(len(access) == 64, 401, "unauthorized", "valid bearer token required")
	lock := " FOR SHARE"
	if t.readOnly {
		lock = ""
	}
	r := t.one("SELECT id,user_id,access_expires FROM sessions WHERE access_hash=? AND revoked=0 AND access_expires>UTC_TIMESTAMP(6)"+lock, digest(access))
	require(r != nil, 401, "unauthorized", "session expired or revoked")
	return Actor{UserID: number(r["user_id"]), SessionID: str(r["id"]), Expires: r["access_expires"].(time.Time)}
}

func (s *Service) Authenticate(ctx context.Context, access string) (Actor, error) {
	if len(access) != 64 {
		return Actor{}, &Fault{Status: 401, Code: "unauthorized", Message: "valid bearer token required"}
	}
	var actor Actor
	err := s.DB.QueryRowContext(ctx, "SELECT id,user_id,access_expires FROM sessions WHERE access_hash=? AND revoked=0 AND access_expires>UTC_TIMESTAMP(6)", digest(access)).Scan(&actor.SessionID, &actor.UserID, &actor.Expires)
	if isMissing(err) {
		return Actor{}, &Fault{Status: 401, Code: "unauthorized", Message: "session expired or revoked"}
	}
	if err != nil {
		return Actor{}, err
	}
	return actor, nil
}

func escapeLike(s string) string {
	return strings.NewReplacer("\\", "\\\\", "%", "\\%", "_", "\\_").Replace(s)
}
