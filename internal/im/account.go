package im

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
)

// Register handles account registration.
func (s *Service) Register(ctx context.Context, in RegisterCommand) (any, error) {
	return s.transact(ctx, sql.LevelReadCommitted, func(t *Tx) any {
		require(usernameRE.MatchString(in.Username) && len(in.Password) >= 12 && len(in.Password) <= 72, 400, "invalid_input", "username must be 3-32 lowercase letters/digits/underscore; password 12-72 bytes")
		require(bounded(in.DeviceID, 1, 64) && bounded(in.DeviceName, 1, 80), 400, "invalid_input", "device_id and device_name are required")
		var uid int64
		require(bounded(in.DisplayName, 1, 80), 400, "invalid_input", "display_name required (max 80)")
		hash, e := bcrypt.GenerateFromPassword([]byte(in.Password), bcrypt.DefaultCost)
		must(e)
		r := t.exec("INSERT INTO users(username,password_hash,display_name) VALUES(?,?,?)", in.Username, hash, in.DisplayName)
		uid, e = r.LastInsertId()
		must(e)

		return s.issueSession(t, uid, in.DeviceID, in.DeviceName)
	})
}

// Login executes auth.login.
func (s *Service) Login(ctx context.Context, in LoginCommand) (any, error) {
	return s.transact(ctx, sql.LevelReadCommitted, func(t *Tx) any {
		require(usernameRE.MatchString(in.Username) && len(in.Password) >= 12 && len(in.Password) <= 72, 400, "invalid_input", "username must be 3-32 lowercase letters/digits/underscore; password 12-72 bytes")
		require(bounded(in.DeviceID, 1, 64) && bounded(in.DeviceName, 1, 80), 400, "invalid_input", "device_id and device_name are required")
		var uid int64

		r := t.one("SELECT id,password_hash FROM users WHERE username=?", in.Username)

		// Keep nonexistent-account attempts on the bcrypt path.
		hash := "$2a$10$7EqJtq98hPqEX7fNZaFWoO5B7gyjACh9ASd/PXFZlYUFZjdMJ2U5i"
		if r != nil {
			hash = str(r["password_hash"])
		}
		err := bcrypt.CompareHashAndPassword([]byte(hash), []byte(in.Password))
		require(r != nil && err == nil, 401, "unauthorized", "invalid credentials")
		uid = number(r["id"])

		return s.issueSession(t, uid, in.DeviceID, in.DeviceName)
	})
}

// RefreshToken executes auth.refresh.
func (s *Service) RefreshToken(ctx context.Context, in RefreshTokenCommand) (any, error) {
	return s.transact(ctx, sql.LevelReadCommitted, func(t *Tx) any {
		require(len(in.RefreshToken) == 64, 401, "unauthorized", "invalid refresh token")
		r := t.one("SELECT * FROM sessions WHERE refresh_hash=? AND revoked=0 AND refresh_expires>UTC_TIMESTAMP(6) FOR UPDATE", digest(in.RefreshToken))
		require(r != nil, 401, "unauthorized", "refresh token expired or already rotated")
		access, refresh := token(), token()
		exp := time.Now().UTC().Add(s.Config.AccessTTL)
		t.exec("UPDATE sessions SET access_hash=?,refresh_hash=?,access_expires=? WHERE id=?", digest(access), digest(refresh), exp, r["id"])
		return M{"access_token": access, "refresh_token": refresh, "expires_at": exp, "session_id": r["id"], "user_id": r["user_id"]}
	})
}

// Logout executes auth.logout.
func (s *Service) Logout(ctx context.Context, access string, in LogoutCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		t.exec("UPDATE sessions SET revoked=1 WHERE id=?", a.SessionID)
		t.audit(a.UserID, "device.logout", a.SessionID)
		t.emit([]int64{a.UserID}, "device.changed", M{"session_id": a.SessionID})
		return M{"revoked": true}
	})
}

// GetProfile executes user.me.
func (s *Service) GetProfile(ctx context.Context, access string, in GetProfileCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		return t.one("SELECT id,username,display_name,bio,avatar_id FROM users WHERE id=?", a.UserID)
	})
}

// UpdateProfile executes user.update.
func (s *Service) UpdateProfile(ctx context.Context, access string, in UpdateProfileCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		require(bounded(in.DisplayName, 1, 80) && bounded(in.Bio, 0, 500), 400, "invalid_input", "invalid profile length")
		if in.AvatarID != "" {
			r := t.one("SELECT * FROM files WHERE id=? AND owner_id=? AND status='ready' FOR UPDATE", in.AvatarID, a.UserID)
			require(r != nil && strings.HasPrefix(str(r["mime"]), "image/"), 400, "invalid_file", "avatar must be your uploaded image")
		}
		t.exec("UPDATE users SET display_name=?,bio=?,avatar_id=? WHERE id=?", in.DisplayName, in.Bio, in.AvatarID, a.UserID)
		audience := []int64{a.UserID}
		for _, r := range t.rows("SELECT peer_id AS id FROM friendships WHERE user_id=? UNION SELECT peer.user_id AS id FROM members own JOIN members peer ON peer.conversation_id=own.conversation_id WHERE own.user_id=? AND own.active=1 AND peer.active=1", a.UserID, a.UserID) {
			audience = append(audience, number(r["id"]))
		}
		t.emit(audience, "profile.changed", M{"user_id": a.UserID})
		return M{"updated": true}
	})
}

// SearchUsers executes user.search.
func (s *Service) SearchUsers(ctx context.Context, access string, in SearchUsersCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		require(bounded(in.Query, 2, 32), 400, "invalid_input", "query length must be 2-32")
		return t.rows("SELECT id,username,display_name,avatar_id FROM users WHERE id>? AND (username LIKE ? OR display_name LIKE ?) ORDER BY id LIMIT ?", in.After, escapeLike(in.Query)+"%", escapeLike(in.Query)+"%", limit(in.Limit))
	})
}

// ListDevices executes device.list.
func (s *Service) ListDevices(ctx context.Context, access string, in ListDevicesCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		return t.rows("SELECT id,device_id,device_name,access_expires,refresh_expires,revoked,push_disabled,created_at FROM sessions WHERE user_id=? AND id>? ORDER BY id LIMIT ?", a.UserID, in.SessionID, limit(in.Limit))
	})
}

// RevokeDevice executes device.revoke.
func (s *Service) RevokeDevice(ctx context.Context, access string, in RevokeDeviceCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		r := t.exec("UPDATE sessions SET revoked=1 WHERE id=? AND user_id=?", in.SessionID, a.UserID)
		n, e := r.RowsAffected()
		must(e)
		require(n > 0, 404, "not_found", "session not found or already revoked")
		t.audit(a.UserID, "device.revoke", in.SessionID)
		t.emit([]int64{a.UserID}, "device.changed", M{"session_id": in.SessionID})
		return M{"revoked": true}
	})
}

// UpdatePushToken executes device.push.
func (s *Service) UpdatePushToken(ctx context.Context, access string, in UpdatePushTokenCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		require(bounded(in.PushToken, 0, 256), 400, "invalid_input", "push token too long")
		disabled := in.PushToken == ""
		t.exec("UPDATE sessions SET push_token=?,push_disabled=?,push_version=push_version+1 WHERE id=?", in.PushToken, disabled, a.SessionID)
		if disabled {
			t.exec("UPDATE push_jobs SET status='cancelled',lease_token='',lease_until=NULL WHERE session_id=? AND status IN ('pending','processing')", a.SessionID)
		}
		t.emit([]int64{a.UserID}, "device.changed", M{"session_id": a.SessionID})
		return M{"updated": true}
	})
}

// issueSession serializes device replacement and the per-account session limit.
func (s *Service) issueSession(t *Tx, userID int64, deviceID, deviceName string) M {
	t.one("SELECT id FROM users WHERE id=? FOR UPDATE", userID)
	t.exec("UPDATE sessions SET revoked=1 WHERE user_id=? AND device_id=? AND revoked=0", userID, deviceID)
	require(t.count("SELECT COUNT(*) FROM sessions WHERE user_id=? AND revoked=0 AND refresh_expires>UTC_TIMESTAMP(6)", userID) < 16, 409, "device_limit", "revoke an old session before adding another device")
	sid, access, refresh := id(), token(), token()
	exp := time.Now().UTC().Add(s.Config.AccessTTL)
	t.exec("INSERT INTO sessions(id,user_id,device_id,device_name,access_hash,refresh_hash,access_expires,refresh_expires) VALUES(?,?,?,?,?,?,?,?)", sid, userID, deviceID, deviceName, digest(access), digest(refresh), exp, time.Now().UTC().Add(s.Config.RefreshTTL))
	t.emit([]int64{userID}, "device.changed", M{"session_id": sid})
	return M{"user_id": userID, "session_id": sid, "access_token": access, "refresh_token": refresh, "expires_at": exp}
}
