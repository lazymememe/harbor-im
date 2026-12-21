package im

// InitiateFileCommand contains only the parameters for file.initiate.
type InitiateFileCommand struct {
	Name string `json:"name,omitempty"`
	MIME string `json:"mime,omitempty"`
	Size int64  `json:"size,omitempty"`
}

// GetFileMetadataCommand contains only the parameters for file.metadata.
type GetFileMetadataCommand struct {
	FileID string `json:"file_id,omitempty"`
}

// ClaimFileUploadCommand contains only the parameters for file.claim.
type ClaimFileUploadCommand struct {
	FileID string `json:"file_id,omitempty"`
}

// ResetFileUploadCommand contains only the parameters for file.reset.
type ResetFileUploadCommand struct {
	FileID string `json:"file_id,omitempty"`
}

// CompleteFileUploadCommand contains only the parameters for file.complete.
type CompleteFileUploadCommand struct {
	FileID string `json:"file_id,omitempty"`
}

// AuthorizeFileDownloadCommand contains only the parameters for file.download.
type AuthorizeFileDownloadCommand struct {
	FileID string `json:"file_id,omitempty"`
}
