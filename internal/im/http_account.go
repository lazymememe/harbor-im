package im

import "net/http"

type RegisterRequest struct {
	Username    string `json:"username"`
	Password    string `json:"password"`
	DisplayName string `json:"display_name"`
	DeviceID    string `json:"device_id"`
	DeviceName  string `json:"device_name"`
}

func (g *Gateway) handleRegister(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req RegisterRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	if err := g.limitAuthAccount(r, req.Username); err != nil {
		return nil, err
	}
	return g.Register(r.Context(), RegisterCommand(req))
}

type LoginRequest struct {
	Username   string `json:"username"`
	Password   string `json:"password"`
	DeviceID   string `json:"device_id"`
	DeviceName string `json:"device_name"`
}

func (g *Gateway) handleLogin(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req LoginRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	if err := g.limitAuthAccount(r, req.Username); err != nil {
		return nil, err
	}
	return g.Login(r.Context(), LoginCommand(req))
}

type RefreshTokenRequest struct {
	RefreshToken string `json:"refresh_token"`
}

func (g *Gateway) handleRefreshToken(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req RefreshTokenRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	return g.RefreshToken(r.Context(), RefreshTokenCommand(req))
}

func (g *Gateway) handleLogout(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	if err := decodeJSONBody(r, &struct{}{}); err != nil {
		return nil, err
	}
	return g.Logout(r.Context(), bearer(r), LogoutCommand{})
}

func (g *Gateway) handleGetProfile(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	return g.GetProfile(r.Context(), bearer(r), GetProfileCommand{})
}

type UpdateProfileRequest struct {
	DisplayName string `json:"display_name"`
	Bio         string `json:"bio"`
	AvatarID    string `json:"avatar_id"`
}

func (g *Gateway) handleUpdateProfile(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req UpdateProfileRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	return g.UpdateProfile(r.Context(), bearer(r), UpdateProfileCommand(req))
}

func (g *Gateway) handleSearchUsers(r *http.Request) (any, error) {
	if err := validateQuery(r, "query", "after", "limit"); err != nil {
		return nil, err
	}
	query := r.URL.Query().Get("query")
	after, err := queryInt(r, "after")
	if err != nil {
		return nil, err
	}
	limit, err := queryInt(r, "limit")
	if err != nil {
		return nil, err
	}
	return g.SearchUsers(r.Context(), bearer(r), SearchUsersCommand{
		Query: query,
		After: after,
		Limit: limit,
	})
}

func (g *Gateway) handleListDevices(r *http.Request) (any, error) {
	if err := validateQuery(r, "session_id", "limit"); err != nil {
		return nil, err
	}
	sessionID := r.URL.Query().Get("session_id")
	limit, err := queryInt(r, "limit")
	if err != nil {
		return nil, err
	}
	return g.ListDevices(r.Context(), bearer(r), ListDevicesCommand{SessionID: sessionID, Limit: limit})
}

func (g *Gateway) handleRevokeDevice(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	sessionID := r.PathValue("session_id")
	return g.RevokeDevice(r.Context(), bearer(r), RevokeDeviceCommand{SessionID: sessionID})
}

type UpdatePushTokenRequest struct {
	PushToken string `json:"push_token"`
}

func (g *Gateway) handleUpdatePushToken(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req UpdatePushTokenRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	return g.UpdatePushToken(r.Context(), bearer(r), UpdatePushTokenCommand(req))
}
