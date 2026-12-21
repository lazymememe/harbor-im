package im

// RegisterCommand contains only the parameters for auth.register.
type RegisterCommand struct {
	Username    string `json:"username,omitempty"`
	Password    string `json:"password,omitempty"`
	DisplayName string `json:"display_name,omitempty"`
	DeviceID    string `json:"device_id,omitempty"`
	DeviceName  string `json:"device_name,omitempty"`
}

// LoginCommand contains only the parameters for auth.login.
type LoginCommand struct {
	Username   string `json:"username,omitempty"`
	Password   string `json:"password,omitempty"`
	DeviceID   string `json:"device_id,omitempty"`
	DeviceName string `json:"device_name,omitempty"`
}

// RefreshTokenCommand contains only the parameters for auth.refresh.
type RefreshTokenCommand struct {
	RefreshToken string `json:"refresh_token,omitempty"`
}

// LogoutCommand contains only the parameters for auth.logout.
type LogoutCommand struct {
}

// GetProfileCommand contains only the parameters for user.me.
type GetProfileCommand struct {
}

// UpdateProfileCommand contains only the parameters for user.update.
type UpdateProfileCommand struct {
	DisplayName string `json:"display_name,omitempty"`
	Bio         string `json:"bio,omitempty"`
	AvatarID    string `json:"avatar_id,omitempty"`
}

// SearchUsersCommand contains only the parameters for user.search.
type SearchUsersCommand struct {
	Query string `json:"query,omitempty"`
	After int64  `json:"after,omitempty"`
	Limit int64  `json:"limit,omitempty"`
}

// ListDevicesCommand contains only the parameters for device.list.
type ListDevicesCommand struct {
	SessionID string `json:"session_id,omitempty"`
	Limit     int64  `json:"limit,omitempty"`
}

// RevokeDeviceCommand contains only the parameters for device.revoke.
type RevokeDeviceCommand struct {
	SessionID string `json:"session_id,omitempty"`
}

// UpdatePushTokenCommand contains only the parameters for device.push.
type UpdatePushTokenCommand struct {
	PushToken string `json:"push_token,omitempty"`
}
